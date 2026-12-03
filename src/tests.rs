//! All filesystem tests use fresh disposable directories. Network peers use
//! test-owned loopback listeners on OS-assigned ports; never a real daemon.
use super::*;
use std::net::{TcpListener, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

struct Tree {
    _scratch: tempfile::TempDir,
    base: PathBuf,
    local: PathBuf,
    remote: PathBuf,
    cache: PathBuf,
}

impl Tree {
    fn new() -> Self {
        let scratch = tempfile::Builder::new().prefix("bbrsync-test-").tempdir().unwrap();
        let base = scratch.path().canonicalize().unwrap();
        let local = base.join("local");
        let remote = base.join("remote");
        let cache = base.join("cache");
        fs::create_dir(&local).unwrap();
        fs::create_dir(&remote).unwrap();
        Self { _scratch: scratch, base, local, remote, cache }
    }

    fn ends(&self, pull: bool) -> (&Path, &Path) {
        if pull {
            (&self.remote, &self.local)
        } else {
            (&self.local, &self.remote)
        }
    }

    fn run(&self, pull: bool, opts: &Opts) -> Result<()> {
        self.with_peer(|host| {
            sync(
                &transport::tcp::TCP,
                &self.local,
                self.remote.to_str().unwrap(),
                host,
                "",
                &self.cache,
                pull,
                opts,
                true,
            )
        })
    }

    fn with_peer(&self, client: impl FnOnce(&str) -> Result<()>) -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let host = listener.local_addr()?.to_string();
        let base = self.base.clone();
        let cache = self.cache.clone();
        let daemon = std::thread::spawn(move || {
            let (stream, _) = listener.accept()?;
            stream.set_read_timeout(Some(Duration::from_secs(5)))?;
            stream.set_write_timeout(Some(Duration::from_secs(5)))?;
            let connection = Connection {
                reader: Box::new(stream.try_clone()?),
                writer: Box::new(stream),
            };
            session(connection, Some(&base), "", &cache, None)
        });
        let result = client(&host);
        let server = daemon.join().expect("test daemon panicked");
        result.and(server)
    }
}

fn options() -> Opts {
    Opts { patterns: DEFAULT_PATTERNS.into_iter().map(str::to_owned).collect(), ..Opts::default() }
}

fn put(root: &Path, name: &str, data: impl AsRef<[u8]>) {
    let path = root.join(name);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, data).unwrap();
}

fn snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for e in fs::read_dir(dir).unwrap() {
            let e = e.unwrap();
            let path = e.path();
            assert!(!e.file_type().unwrap().is_symlink());
            let key = path.strip_prefix(root).unwrap().to_path_buf();
            if e.file_type().unwrap().is_dir() {
                out.insert(key, Vec::new());
                stack.push(path);
            } else {
                out.insert(key, fs::read(path).unwrap());
            }
        }
    }
    out
}

fn public_snapshot(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    snapshot(root)
        .into_iter()
        .filter(|(path, _)| !path.components().next().is_some_and(|part| is_internal(&part.as_os_str().to_string_lossy())))
        .collect()
}

fn one_file(path: &str, data: &[u8]) -> FileRef {
    let chunk = ChunkRef { hash: hash_of(data), start: 0, len: data.len() as u64 };
    FileRef { path: path.into(), content: hash_of(data), chunks: vec![chunk] }
}

fn wire(messages: Vec<Msg>) -> std::io::Cursor<Vec<u8>> {
    let mut bytes = Vec::new();
    for msg in messages {
        send(&mut bytes, &msg).unwrap();
    }
    std::io::Cursor::new(bytes)
}

#[test]
fn deletion_is_opt_in_in_both_directions() {
    for pull in [false, true] {
        for delete in [false, true] {
            let tree = Tree::new();
            let (src, dst) = tree.ends(pull);
            put(src, "keep", b"new");
            put(dst, "keep", b"old");
            put(dst, "local-only", b"irreplaceable");
            let opts = Opts { delete, ..options() };
            tree.run(pull, &opts).unwrap();
            assert_eq!(fs::read(dst.join("keep")).unwrap(), b"new");
            assert_eq!(dst.join("local-only").exists(), !delete);
        }
    }
}

#[test]
fn dry_run_does_not_modify_either_tree() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        put(src, "keep", b"new");
        put(src, "new-directory/new-file", b"new");
        put(dst, "keep", b"old");
        put(dst, "local-only", b"precious");
        put(dst, "old.bbrsync-tmp", b"not ours to remove");
        let src_cache = cache_path(&tree.cache, src);
        let dst_cache = cache_path(&tree.cache, dst);
        for path in [&src_cache, &dst_cache] {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, b"a cache must not be rewritten by dry-run").unwrap();
        }
        let before_src = snapshot(src);
        let before_dst = snapshot(dst);
        tree.run(pull, &Opts { dry: true, delete: true, ..options() }).unwrap();
        assert_eq!(snapshot(src), before_src);
        assert_eq!(snapshot(dst), before_dst);
        assert_eq!(fs::read(src_cache).unwrap(), b"a cache must not be rewritten by dry-run");
        assert_eq!(fs::read(dst_cache).unwrap(), b"a cache must not be rewritten by dry-run");
    }
}

#[test]
fn caches_are_keyed_by_root_and_stay_outside_synced_trees() {
    let tree = Tree::new();
    put(&tree.local, "file", b"data");
    tree.run(false, &options()).unwrap();
    let local_cache = cache_path(&tree.cache, &tree.local);
    let remote_cache = cache_path(&tree.cache, &tree.remote);
    assert_ne!(local_cache, remote_cache);
    assert!(local_cache.is_file());
    let files = fs::read_dir(tree.cache.join("trees"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect::<Vec<_>>();
    assert!(remote_cache.is_file(), "wanted {}; found {files:?}", remote_cache.display());
    assert!(!tree.local.join(".bbrsync-cache").exists());
    assert!(!tree.remote.join(".bbrsync-cache").exists());
}

#[test]
fn default_cache_directory_is_absolute_and_owned_by_bbrsync() {
    let cache = default_cache_dir().unwrap();
    assert!(cache.is_absolute());
    assert_eq!(cache.file_name().unwrap(), "bbrsync");
}

#[test]
fn missing_destinations_are_not_created_by_dry_run() {
    for pull in [false, true] {
        let mut tree = Tree::new();
        if pull {
            tree.local = tree.base.join("new-local");
        } else {
            tree.remote = tree.base.join("new-remote");
        }
        let (src, dst) = tree.ends(pull);
        put(src, "file", b"data");
        tree.run(pull, &Opts { dry: true, ..options() }).unwrap();
        assert!(!dst.exists());
        tree.run(pull, &options()).unwrap();
        assert_eq!(fs::read(dst.join("file")).unwrap(), b"data");
    }
}

#[test]
fn empty_source_is_refused_before_any_mutation() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (_, dst) = tree.ends(pull);
        put(dst, "keep", b"precious");
        let before = snapshot(dst);
        let err = tree.run(pull, &Opts { delete: true, ..options() }).unwrap_err();
        assert!(format!("{err:#}").contains("refusing to delete"));
        assert_eq!(snapshot(dst), before);
    }
}

#[test]
fn mass_delete_guard_runs_before_overwrites_in_both_directions() {
    for pull in [false, true] {
        for held in [2, 6] {
            let tree = Tree::new();
            let (src, dst) = tree.ends(pull);
            put(src, "keep", b"would overwrite");
            put(src, "new-file", b"must not appear");
            put(dst, "keep", b"precious original");
            for i in 0..held {
                put(dst, &format!("extra-{i}"), b"precious");
            }
            let before = snapshot(dst);
            let err = tree.run(pull, &Opts { delete: true, ..options() }).unwrap_err();
            assert!(format!("{err:#}").contains("refusing to delete"));
            assert_eq!(snapshot(dst), before);
        }
    }
}

#[test]
fn ignored_paths_are_untouched_in_both_directions() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        put(src, "keep", b"new");
        put(dst, "keep", b"old");
        put(dst, "extra", b"delete this");
        put(src, "ignored/data", b"must not overwrite");
        put(dst, "ignored/data", b"private");
        put(src, "ignored/new", b"must not create");
        put(dst, "ignored/local", b"must not delete");
        let mut opts = Opts { delete: true, ..options() };
        opts.patterns.push("ignored/".into());
        tree.run(pull, &opts).unwrap();
        assert_eq!(fs::read(dst.join("keep")).unwrap(), b"new");
        assert!(!dst.join("extra").exists());
        assert_eq!(fs::read(dst.join("ignored/data")).unwrap(), b"private");
        assert_eq!(fs::read(dst.join("ignored/local")).unwrap(), b"must not delete");
        assert!(!dst.join("ignored/new").exists());
    }
}

#[test]
fn no_global_temp_or_empty_directory_sweep() {
    let tree = Tree::new();
    put(&tree.local, "keep", b"new");
    put(&tree.remote, "keep", b"old");
    put(&tree.remote, "extra", b"delete this");
    put(&tree.remote, "old.bbrsync-tmp", b"not ours");
    put(&tree.remote, ".bbrsync-abandoned.bbrsync-tmp", b"ours");
    fs::create_dir_all(tree.remote.join("empty/valuable-structure")).unwrap();
    fs::create_dir_all(tree.remote.join(".git/empty")).unwrap();
    tree.run(false, &Opts { delete: true, ..options() }).unwrap();
    assert_eq!(fs::read(tree.remote.join("old.bbrsync-tmp")).unwrap(), b"not ours");
    assert!(!tree.remote.join(".bbrsync-abandoned.bbrsync-tmp").exists());
    assert!(tree.remote.join("empty/valuable-structure").is_dir());
    assert!(tree.remote.join(".git/empty").is_dir());
}

#[test]
fn files_composed_only_of_reused_chunks_are_still_rebuilt() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        let old = vec![b'x'; MAX_CHUNK * 3];
        put(dst, "file", &old);
        let (_, chunks) = describe(&dst.join("file")).unwrap();
        let new = &old[..chunks[0].len as usize];
        put(src, "file", new);
        let source = Local::scan(src, &tree.cache, &options(), false).unwrap();
        let target = Local::scan(dst, &tree.cache, &options(), true).unwrap();
        let entry = &source.entries["file"];
        let held = chunk_index(target.entries.get("file"));
        assert_ne!(entry.content, target.entries["file"].content);
        assert!(entry.chunks.iter().all(|c| held.contains_key(&c.hash)));
        tree.run(pull, &options()).unwrap();
        assert_eq!(fs::read(dst.join("file")).unwrap(), new);
    }
}

#[test]
fn empty_files_are_written() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        put(src, "new-empty", b"");
        put(src, "truncate", b"");
        put(dst, "truncate", b"old");
        tree.run(pull, &options()).unwrap();
        assert_eq!(fs::read(dst.join("new-empty")).unwrap(), b"");
        assert_eq!(fs::read(dst.join("truncate")).unwrap(), b"");
    }
}

#[test]
fn unchanged_source_does_not_hide_destination_changes() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        put(src, "file", b"source");
        tree.run(pull, &options()).unwrap();
        put(dst, "file", b"destination changed independently");
        tree.run(pull, &options()).unwrap();
        assert_eq!(fs::read(dst.join("file")).unwrap(), b"source");
        // A no-op still completes the protocol, rather than deadlocking.
        tree.run(pull, &options()).unwrap();
    }
}

#[test]
fn full_rehashes_both_peers() {
    for pull in [false, true] {
        for poison_source in [false, true] {
            let tree = Tree::new();
            let (src, dst) = tree.ends(pull);
            put(src, "file", b"source");
            put(dst, "file", b"target");
            let (bad, other) = if poison_source { (src, dst) } else { (dst, src) };
            let mut cache = Local::scan(bad, &tree.cache, &options(), false).unwrap().entries;
            let (content, chunks) = describe(&other.join("file")).unwrap();
            let entry = cache.get_mut("file").unwrap();
            entry.content = content;
            entry.chunks = chunks;
            save_cache(&cache_path(&tree.cache, bad), &cache).unwrap();
            tree.run(pull, &Opts { full: true, ..options() }).unwrap();
            assert_eq!(fs::read(dst.join("file")).unwrap(), b"source");
        }
    }
}

#[test]
fn receiver_rejects_unrequested_deletion_before_writing() {
    let tree = Tree::new();
    put(&tree.local, "keep", b"old");
    put(&tree.local, "extra", b"precious");
    let before = snapshot(&tree.local);
    let mut input = wire(vec![Msg::Diffs(Plan {
        refs: vec![one_file("keep", b"new")],
        deletes: vec!["extra".into()],
        total: 1,
    })]);
    let mut sink = std::io::sink();
    let mut progress = Progress::new(false, &mut sink);
    let err = transfer(
        &mut Vec::new(),
        &mut input,
        &tree.local,
        &tree.cache,
        false,
        &options(),
        &mut progress,
    )
    .unwrap_err();
    assert!(format!("{err:#}").contains("without --delete"));
    assert_eq!(snapshot(&tree.local), before);
}

#[test]
fn receiver_rejects_unscanned_or_duplicate_delete_paths() {
    let tree = Tree::new();
    for i in 0..6 {
        put(&tree.local, &format!("file-{i}"), b"keep");
    }
    let local = Local::scan(&tree.local, &tree.cache, &options(), true).unwrap();
    for paths in
        [vec![".git/config"], vec!["file-0", "file-0"], vec!["../outside"], vec![".bbrsync-cache"]]
    {
        let plan = Plan {
            refs: vec![],
            deletes: paths.into_iter().map(str::to_owned).collect(),
            total: 6,
        };
        assert!(plan.check(&local, true).is_err());
    }
    let plan =
        Plan { refs: vec![one_file("file-0", b"new")], deletes: vec!["file-0".into()], total: 6 };
    assert!(plan.check(&local, true).is_err());
}

#[test]
fn failed_transfer_does_not_publish_or_delete() {
    for fail_hash in [false, true] {
        let tree = Tree::new();
        put(&tree.local, "a", b"old a");
        put(&tree.local, "b", b"old b");
        put(&tree.local, "extra", b"precious");
        let before = snapshot(&tree.local);
        let mut refs = vec![one_file("a", b"new a"), one_file("b", b"new b")];
        if fail_hash {
            refs[1].content = [0; 32];
        }
        let mut messages = vec![
            Msg::Diffs(Plan { refs, deletes: vec!["extra".into()], total: 2 }),
            Msg::Chunk { compressed: false, data: b"new a".to_vec() },
        ];
        if fail_hash {
            messages.push(Msg::Chunk { compressed: false, data: b"new b".to_vec() });
            messages.push(Msg::Done);
        } // Otherwise the stream ends halfway through the transfer.
        let mut input = wire(messages);
        let mut sink = std::io::sink();
        let mut progress = Progress::new(false, &mut sink);
        assert!(transfer(
            &mut Vec::new(),
            &mut input,
            &tree.local,
            &tree.cache,
            false,
            &Opts { delete: true, ..options() },
            &mut progress,
        )
        .is_err());
        assert_eq!(public_snapshot(&tree.local), before);
        assert!(tree.local.join(PARTIAL_DIR).is_dir());
    }
}

#[test]
fn source_scan_error_cannot_turn_into_deletion() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        put(src, "file", b"source");
        put(dst, "keep", b"precious");
        // A non-directory source is an error, never an empty manifest.
        let before = snapshot(dst);
        assert!(Local::scan(&src.join("file"), &tree.cache, &options(), false).is_err());
        assert!(Local::scan(&src.join("missing"), &tree.cache, &options(), false).is_err());
        assert_eq!(snapshot(dst), before);
    }
}

#[test]
fn endpoint_roles_do_not_confuse_windows_drive_paths_with_remote_hosts() {
    let remote = "100.81.137.14:7777/opt/website";
    for local in ["website", r"C:\Users\Patrick\repo\website", "C:/Sites/site", r"\\nas\share\site", r"\\?\C:\Sites\site"] {
        assert_eq!(parse_endpoints(local, remote).unwrap(), (local, "/opt/website", "100.81.137.14:7777", false));
        assert_eq!(parse_endpoints(remote, local).unwrap(), (local, "/opt/website", "100.81.137.14:7777", true));
    }
}

#[test]
fn remote_endpoint_paths_preserve_unix_windows_and_ipv6_forms() {
    for (input, host, path) in [
        ("server:7777/opt/site with spaces", "server:7777", "/opt/site with spaces"),
        ("server:7777/C:/Sites/website", "server:7777", "C:/Sites/website"),
        (r"server:7777/C:\Sites\website", "server:7777", r"C:\Sites\website"),
        (r"server:7777/\\?\C:\Sites\website", "server:7777", r"\\?\C:\Sites\website"),
        (r"server:7777/\\nas\share\website", "server:7777", r"\\nas\share\website"),
        ("server:7777//nas/share/website", "server:7777", "//nas/share/website"),
        ("[::1]:7777/opt/website", "[::1]:7777", "/opt/website"),
    ] {
        assert_eq!(remote_endpoint(input).unwrap(), Some((host, path)), "{input}");
    }
}

#[test]
fn malformed_remote_addresses_are_not_reinterpreted_as_local_paths() {
    for input in ["", ":/opt/site", ":7777/site", "server:7777", "server:/site", "server:abc/site",
        "server:0/site", "server:65536/site", "server:+7777/site", "server:-1/site",
        "two hosts:7777/site", "user@server:7777/site", "::1:7777/site", "[bad]:7777/site", "C:relative"] {
        assert!(remote_endpoint(input).is_err(), "accepted {input:?}");
    }
    assert!(parse_endpoints("local", "other-local").is_err());
    assert!(parse_endpoints("host:7777/source", "host:7777/dest").is_err());
}

#[test]
fn missing_duplicate_and_unnamed_arguments_are_rejected_before_endpoint_resolution() {
    // The malformed port is intentional: even a parser regression cannot
    // reach a real peer while these argument-validation cases are checked.
    for (args, expected) in [
        (vec![], "missing --source"),
        (vec!["--dest=host:bad/dest"], "missing --source"),
        (vec!["--source=local"], "missing --dest"),
        (vec!["--source=", "--dest=host:bad/dest"], "--source needs a value"),
        (vec!["--source", "--dest=host:bad/dest"], "--source needs a value"),
        (vec!["--source=local", "--dest="], "--dest needs a value"),
        (vec!["--source=local", "--source=other", "--dest=host:bad/dest"], "--source was specified more than once"),
        (vec!["--dest=host:bad/dest", "--source=local", "--dest=host:bad/other"], "--dest was specified more than once"),
        (vec!["--source=local", "--dest=host:7777/dest", "--kcp=false"], "unexpected argument"),
        (vec!["serve", "--kcp"], "unexpected argument"),
        (vec!["local", ":/remote", "--host=host:bad"], "unexpected argument"),
        (vec!["--source=local", "--dest=host:bad/dest", "--delete=false"], "unexpected argument"),
        (vec!["--source=local", "--dest=host:bad/dest", "--hide-progress=false"], "unexpected argument"),
        (vec!["serve"], "missing --listen"),
        (vec!["serve", "--listen=host:bad", "--listen=other:bad"], "--listen was specified more than once"),
    ] {
        let error = super::run(args.into_iter().map(str::to_owned)).unwrap_err();
        assert!(format!("{error:#}").contains(expected), "{error:#}; wanted {expected}");
    }
}

#[test]
fn progress_can_be_hidden_and_keeps_one_completed_row_per_file() {
    let mut redirected = Vec::new();
    {
        let mut progress = Progress::new(false, &mut redirected);
        progress.status("scanning local files...");
        progress.begin_file(1, 2, "large file.bin", 100);
        progress.started = std::time::Instant::now() - Duration::from_secs(1);
        progress.advance(50);
        progress.finish_file();
    }
    assert!(redirected.is_empty());

    let mut interactive = Vec::new();
    {
        let mut progress = Progress::new(true, &mut interactive);
        progress.begin_file(1, 2, "large file.bin", 100);
        progress.started = std::time::Instant::now() - Duration::from_secs(1);
        progress.advance(50);
        progress.finish_file();
        progress.begin_file(2, 2, "fast file.bin", 10);
        progress.advance(10);
        progress.finish_file();
    }
    let interactive = String::from_utf8(interactive).unwrap();
    assert!(interactive.contains("[1/2] large file.bin   50%"));
    assert!(interactive.contains("[1/2] large file.bin  100%"));
    assert!(interactive.contains("[2/2] fast file.bin  100%"));
    assert_eq!(interactive.matches('\n').count(), 2);
    assert!(interactive.contains('\r'));
}

#[test]
fn named_flags_transfer_in_both_directions_regardless_of_order_or_equals_style() {
    for pull in [false, true] {
        for reversed in [false, true] {
            for (equals, delete) in [(false, false), (true, false), (false, true), (true, true)] {
                let mut tree = Tree::new();
                tree.local = tree.base.join("local space=tree");
                tree.remote = tree.base.join("remote space=tree");
                fs::create_dir(&tree.local).unwrap();
                fs::create_dir(&tree.remote).unwrap();
                let (src, dst) = tree.ends(pull);
                put(src, "file", b"fresh");
                put(dst, "file", b"old");
                put(dst, "extra", b"precious");
                put(src, "ignored", b"do not send");
                put(dst, "ignored", b"do not overwrite");
                tree.with_peer(|host| {
                    let local = tree.local.to_str().unwrap().to_owned();
                    let path = tree.remote.to_str().unwrap();
                    let remote = format!("{host}/{}", path.strip_prefix('/').unwrap_or(path));
                    let (source, dest) = if pull { (remote, local) } else { (local, remote) };
                    let mut endpoints = [("--source", source), ("--dest", dest)];
                    if reversed { endpoints.reverse(); }
                    let mut args = vec![
                        "--token=".to_owned(),
                        "--hide-progress".to_owned(),
                        "--ignore=ignored".to_owned(),
                        format!("--cache-dir={}", tree.cache.display()),
                    ];
                    if delete { args.push("--delete".into()); }
                    for (key, value) in endpoints {
                        if equals { args.push(format!("{key}={value}")); }
                        else { args.extend([key.to_owned(), value]); }
                    }
                    super::run(args.into_iter())
                }).unwrap();
                assert_eq!(fs::read(src.join("file")).unwrap(), b"fresh");
                assert_eq!(fs::read(dst.join("file")).unwrap(), b"fresh");
                assert_eq!(dst.join("extra").exists(), !delete);
                assert_eq!(fs::read(dst.join("ignored")).unwrap(), b"do not overwrite");
            }
        }
    }
}

#[test]
fn kcp_named_flag_transfers_in_both_directions() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        put(src, "file", b"fresh over KCP");
        put(dst, "file", b"old");
        let probe = UdpSocket::bind("127.0.0.1:0").unwrap();
        let host = probe.local_addr().unwrap().to_string();
        drop(probe);
        let mut incoming = transport::kcp::KCP.incoming(&host).unwrap();
        let base = tree.base.clone();
        let cache = tree.cache.clone();
        let daemon = std::thread::spawn(move || {
            let connection = incoming.next().context("KCP listener ended")??;
            session(connection, Some(&base), "", &cache, None)
        });
        let local = tree.local.to_str().unwrap().to_owned();
        let path = tree.remote.to_str().unwrap();
        let remote = format!("{host}/{}", path.strip_prefix('/').unwrap_or(path));
        let (source, dest) = if pull { (remote, local) } else { (local, remote) };
        let result = run([
            format!("--source={source}"),
            format!("--dest={dest}"),
            format!("--cache-dir={}", tree.cache.display()),
            "--hide-progress".into(),
            "--kcp".into(),
        ].into_iter());
        let server = daemon.join().expect("KCP test daemon panicked");
        result.and(server).unwrap();
        assert_eq!(fs::read(dst.join("file")).unwrap(), b"fresh over KCP");
    }
}

#[test]
fn kcp_stream_survives_loss_reordering_and_duplicates() {
    let probe = UdpSocket::bind("127.0.0.1:0").unwrap();
    let server_address = probe.local_addr().unwrap().to_string();
    drop(probe);
    let mut incoming = transport::kcp::KCP.incoming(&server_address).unwrap();

    let client_side = UdpSocket::bind("127.0.0.1:0").unwrap();
    client_side.set_read_timeout(Some(Duration::from_millis(2))).unwrap();
    let proxy_address = client_side.local_addr().unwrap().to_string();
    let server_side = UdpSocket::bind("127.0.0.1:0").unwrap();
    server_side.connect(&server_address).unwrap();
    server_side.set_read_timeout(Some(Duration::from_millis(2))).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let proxy_stop = stop.clone();
    let proxy = std::thread::spawn(move || {
        let mut client = None;
        let mut to_server = vec![0u8; 65536];
        let mut to_client = vec![0u8; 65536];
        let mut held_server = None;
        let mut held_client = None;
        let mut sent_server = 0usize;
        let mut sent_client = 0usize;
        let relay = |socket: &std::net::UdpSocket, packet: &[u8]| match socket.send(packet) {
            Ok(_) => {}
            Err(error) if matches!(error.kind(), std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionRefused) => {}
            Err(error) => panic!("proxy send failed: {error}"),
        };
        while !proxy_stop.load(Ordering::Acquire) {
            match client_side.recv_from(&mut to_server) {
                Ok((count, address)) => {
                    client = Some(address);
                    sent_server += 1;
                    let packet = to_server[..count].to_vec();
                    if sent_server % 6 != 0 {
                        if sent_server % 5 == 0 {
                            held_server = Some(packet);
                        } else {
                            relay(&server_side, &packet);
                            if sent_server % 11 == 0 {
                                relay(&server_side, &packet);
                            }
                            if let Some(held) = held_server.take() {
                                relay(&server_side, &held);
                            }
                        }
                    }
                }
                Err(error) if matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut | std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionRefused) => {}
                Err(error) => panic!("client-side proxy receive failed: {error}"),
            }
            match server_side.recv(&mut to_client) {
                Ok(count) => {
                    sent_client += 1;
                    let packet = to_client[..count].to_vec();
                    if sent_client % 6 != 0 {
                        if sent_client % 5 == 0 {
                            held_client = Some(packet);
                        } else if let Some(address) = client {
                            client_side.send_to(&packet, address).unwrap();
                            if sent_client % 11 == 0 {
                                client_side.send_to(&packet, address).unwrap();
                            }
                            if let Some(held) = held_client.take() {
                                client_side.send_to(&held, address).unwrap();
                            }
                        }
                    }
                }
                Err(error) if matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut | std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionRefused) => {}
                Err(error) => panic!("server-side proxy receive failed: {error}"),
            }
        }
    });

    let mut state = 0x9e3779b97f4a7c15u64;
    let payload: Vec<_> = (0..128 * 1024).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as u8
    }).collect();
    let Connection { mut reader, mut writer } = transport::kcp::KCP.connect(&proxy_address).unwrap();
    writer.write_all(&(payload.len() as u64).to_le_bytes()).unwrap();
    writer.write_all(&payload).unwrap();
    writer.flush().unwrap();
    let server_connection = incoming.next().context("KCP listener ended").unwrap().unwrap();
    let server = std::thread::spawn(move || -> Result<()> {
        let Connection { mut reader, mut writer } = server_connection;
        let mut length = [0u8; 8];
        reader.read_exact(&mut length)?;
        let mut bytes = vec![0u8; u64::from_le_bytes(length) as usize];
        reader.read_exact(&mut bytes)?;
        writer.write_all(&bytes)?;
        writer.flush()?;
        let mut acknowledged = [0u8; 1];
        reader.read_exact(&mut acknowledged)?;
        if acknowledged != [1] {
            bail!("KCP echo was not acknowledged");
        }
        drop(reader);
        drop(writer);
        Ok(())
    });
    let mut echoed = vec![0u8; payload.len()];
    reader.read_exact(&mut echoed).unwrap();
    assert_eq!(echoed, payload);
    writer.write_all(&[1]).unwrap();
    writer.flush().unwrap();
    drop(reader);
    drop(writer);
    server.join().expect("KCP stream server panicked").unwrap();
    drop(incoming);
    stop.store(true, Ordering::Release);
    proxy.join().expect("lossy proxy panicked");
}

#[test]
fn named_cli_dry_run_with_delete_does_not_modify_either_tree() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        put(src, "file", b"fresh");
        put(dst, "file", b"old");
        put(dst, "extra", b"precious");
        let before_local = snapshot(&tree.local);
        let before_remote = snapshot(&tree.remote);
        tree.with_peer(|host| {
            let local = tree.local.to_str().unwrap().to_owned();
            let path = tree.remote.to_str().unwrap();
            let remote = format!("{host}/{}", path.strip_prefix('/').unwrap_or(path));
            let (source, dest) = if pull { (remote, local) } else { (local, remote) };
            super::run([
                format!("--dest={dest}"),
                format!("--source={source}"),
                format!("--cache-dir={}", tree.cache.display()),
                "--dry-run".into(),
                "--delete".into(),
                "--full".into(),
                "--token=".into(),
            ].into_iter())
        }).unwrap();
        assert_eq!(snapshot(&tree.local), before_local);
        assert_eq!(snapshot(&tree.remote), before_remote);
    }
}

#[cfg(unix)]
#[test]
fn destination_symlinks_do_not_overwrite_outside_the_tree() {
    use std::os::unix::fs::symlink;
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        let outside = tree.base.join("outside");
        put(&outside, "file", b"precious");
        symlink(&outside, dst.join("link")).unwrap();
        put(src, "link/file", b"must not overwrite");
        assert!(tree.run(pull, &options()).is_err());
        assert_eq!(fs::read(outside.join("file")).unwrap(), b"precious");
        assert!(!cache_path(&tree.cache, dst).exists());
    }
}

#[cfg(unix)]
#[test]
fn confinement_checks_resolved_roots_and_relative_destinations() {
    use std::os::unix::fs::symlink;
    let tree = Tree::new();
    symlink(&tree.remote, tree.local.join("escape")).unwrap();
    assert!(resolve_target(Some(&tree.local), "escape").is_err());
    assert!(resolve_target(Some(&tree.local), "escape/not-created").is_err());
    // Pure validation only: no system directory is scanned or modified.
    assert!(resolve_target(Some(Path::new("/")), ".").is_err());
    assert!(resolve_target(Some(Path::new("/")), "etc").is_err());
    assert!(resolve_target(None, "/").is_err());
    assert_eq!(
        resolve_target(None, "/root/bbrsync-root-allowed").unwrap(),
        Path::new("/root/bbrsync-root-allowed")
    );
}

#[cfg(unix)]
#[test]
fn existing_permissions_survive_content_updates() {
    use std::os::unix::fs::PermissionsExt;
    for mode in [0o600, 0o755] {
        let tree = Tree::new();
        put(&tree.local, "file", b"new");
        put(&tree.remote, "file", b"old");
        fs::set_permissions(tree.remote.join("file"), fs::Permissions::from_mode(mode)).unwrap();
        tree.run(false, &options()).unwrap();
        assert_eq!(
            fs::metadata(tree.remote.join("file")).unwrap().permissions().mode() & 0o777,
            mode
        );
    }
}

#[cfg(unix)]
#[test]
fn cache_path_symlink_is_not_followed() {
    use std::os::unix::fs::symlink;
    let tree = Tree::new();
    put(&tree.base, "outside", b"precious");
    let cache = cache_path(&tree.cache, &tree.local);
    fs::create_dir_all(cache.parent().unwrap()).unwrap();
    symlink(tree.base.join("outside"), &cache).unwrap();
    put(&tree.local, "file", b"data");
    tree.run(false, &options()).unwrap();
    assert_eq!(fs::read(tree.base.join("outside")).unwrap(), b"precious");
}

#[test]
fn mixed_reused_and_received_chunks_follow_manifest_order() {
    for pull in [false, true] {
        let tree = Tree::new();
        let (src, dst) = tree.ends(pull);
        let old: Vec<u8> = (0..MAX_CHUNK * 4).map(|i| (i % 251) as u8).collect();
        let mut new = old.clone();
        new[MAX_CHUNK + 123] ^= 0xff;
        put(src, "file", &new);
        put(dst, "file", &old);
        let source = Local::scan(src, &tree.cache, &options(), false).unwrap();
        let target = Local::scan(dst, &tree.cache, &options(), true).unwrap();
        let held = chunk_index(target.entries.get("file"));
        let chunks = &source.entries["file"].chunks;
        assert!(chunks.iter().any(|c| held.contains_key(&c.hash)));
        assert!(chunks.iter().any(|c| !held.contains_key(&c.hash)));
        tree.run(pull, &options()).unwrap();
        assert_eq!(fs::read(dst.join("file")).unwrap(), new);
    }
}

#[test]
fn wrong_chunk_order_or_extra_chunks_cannot_publish_or_delete() {
    for data in [vec![b"new b", b"new a"], vec![b"new a", b"new b", b"extra"]] {
        let tree = Tree::new();
        put(&tree.local, "a", b"old a");
        put(&tree.local, "b", b"old b");
        put(&tree.local, "extra", b"precious");
        let before = snapshot(&tree.local);
        let mut messages = vec![Msg::Diffs(Plan {
            refs: vec![one_file("a", b"new a"), one_file("b", b"new b")],
            deletes: vec!["extra".into()],
            total: 2,
        })];
        messages.extend(data.into_iter().map(|data| Msg::Chunk { compressed: false, data: data.to_vec() }));
        messages.push(Msg::Done);
        let mut input = wire(messages);
        let mut sink = std::io::sink();
        let mut progress = Progress::new(false, &mut sink);
        assert!(transfer(
            &mut Vec::new(),
            &mut input,
            &tree.local,
            &tree.cache,
            false,
            &Opts { delete: true, ..options() },
            &mut progress,
        )
        .is_err());
        assert_eq!(public_snapshot(&tree.local), before);
    }
}

#[test]
fn compressible_chunks_use_less_wire_data_and_roundtrip() {
    let tree = Tree::new();
    let data = vec![0u8; MAX_CHUNK * 3];
    put(&tree.local, "file", &data);
    let source = Local::scan(&tree.local, &tree.cache, &options(), false).unwrap();
    let entry = &source.entries["file"];
    let needs = [FileNeed { path: "file".into(), send: vec![true; entry.chunks.len()] }];
    let mut output = Vec::new();
    let mut sink = std::io::sink();
    let mut progress = Progress::new(false, &mut sink);
    send_chunks(&mut output, &source.root, &source.entries, &needs, &mut progress).unwrap();
    let mut messages = std::io::Cursor::new(output);
    let mut wire_bytes = 0;
    for chunk in &entry.chunks {
        let Msg::Chunk { compressed, data: packed } = recv(&mut messages).unwrap() else { panic!() };
        assert!(compressed);
        wire_bytes += packed.len();
        let mut unpacked = Vec::new();
        DeflateDecoder::new(packed.as_slice()).read_to_end(&mut unpacked).unwrap();
        assert_eq!(hash_of(&unpacked), chunk.hash);
    }
    assert!(matches!(recv(&mut messages).unwrap(), Msg::Done));
    assert!(wire_bytes < data.len() / 10);
}

#[test]
fn incompressible_chunks_stay_raw() {
    let tree = Tree::new();
    let mut state = 0x9e3779b97f4a7c15u64;
    let data: Vec<_> = (0..MAX_CHUNK * 3).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as u8
    }).collect();
    put(&tree.local, "file", &data);
    let source = Local::scan(&tree.local, &tree.cache, &options(), false).unwrap();
    let entry = &source.entries["file"];
    let needs = [FileNeed { path: "file".into(), send: vec![true; entry.chunks.len()] }];
    let mut output = Vec::new();
    let mut sink = std::io::sink();
    let mut progress = Progress::new(false, &mut sink);
    send_chunks(&mut output, &source.root, &source.entries, &needs, &mut progress).unwrap();
    let mut messages = std::io::Cursor::new(output);
    for chunk in &entry.chunks {
        let Msg::Chunk { compressed, data } = recv(&mut messages).unwrap() else { panic!() };
        assert!(!compressed);
        assert_eq!(hash_of(&data), chunk.hash);
    }
    assert!(matches!(recv(&mut messages).unwrap(), Msg::Done));
}

#[test]
fn interrupted_partials_are_reused_and_obsolete_temps_are_cleaned() {
    let tree = Tree::new();
    let data: Vec<_> = (0..MAX_CHUNK * 6).map(|i| (i % 251) as u8).collect();
    put(&tree.remote, "file", &data);
    let (content, chunks) = describe(&tree.remote.join("file")).unwrap();
    assert!(chunks.len() >= 4);
    let cutoff = chunks.len() / 2;
    let slots = partial_paths(&tree.local, "file", &content);
    fs::create_dir_all(slots[0].parent().unwrap()).unwrap();
    let first = (chunks[0].start + chunks[0].len) as usize;
    let longer = (chunks[cutoff - 1].start + chunks[cutoff - 1].len) as usize;
    fs::write(&slots[0], &data[..first]).unwrap();
    fs::write(&slots[1], &data[..longer]).unwrap();
    put(&tree.local, ".bbrsync-abandoned.bbrsync-tmp", b"old random temp");
    fs::write(tree.local.join(PARTIAL_DIR).join("obsolete"), b"old partial").unwrap();
    let mut messages = vec![Msg::Diffs(Plan {
        refs: vec![FileRef { path: "file".into(), content, chunks: chunks.clone() }],
        deletes: vec![],
        total: 1,
    })];
    for chunk in &chunks[cutoff..] {
        let start = chunk.start as usize;
        let finish = start + chunk.len as usize;
        messages.push(Msg::Chunk { compressed: false, data: data[start..finish].to_vec() });
    }
    messages.push(Msg::Done);
    let mut input = wire(messages);
    let mut output = Vec::new();
    let mut sink = std::io::sink();
    let mut progress = Progress::new(false, &mut sink);
    transfer(
        &mut output,
        &mut input,
        &tree.local,
        &tree.cache,
        false,
        &options(),
        &mut progress,
    ).unwrap();
    assert_eq!(fs::read(tree.local.join("file")).unwrap(), data);
    assert!(!tree.local.join(PARTIAL_DIR).exists());
    assert!(!tree.local.join(".bbrsync-abandoned.bbrsync-tmp").exists());
    let mut output = std::io::Cursor::new(output);
    assert!(matches!(recv(&mut output).unwrap(), Msg::Files(_)));
    let Msg::Needs(needs) = recv(&mut output).unwrap() else { panic!() };
    assert_eq!(needs.len(), 1);
    assert_eq!(needs[0].send, (0..chunks.len()).map(|index| index >= cutoff).collect::<Vec<_>>());
    let Msg::Ok(stats) = recv(&mut output).unwrap() else { panic!() };
    assert_eq!(stats.received, chunks[cutoff..].iter().map(|chunk| chunk.len).sum::<u64>());
}

#[test]
fn file_hashes_are_plain_blake3_and_empty_files_need_no_chunks() {
    let tree = Tree::new();
    for data in [vec![], b"small file".to_vec(), vec![42; MAX_CHUNK * 3]] {
        put(&tree.local, "file", &data);
        let (content, chunks) = describe(&tree.local.join("file")).unwrap();
        assert_eq!(content, hash_of(&data));
        assert_eq!(chunks.is_empty(), data.is_empty());
        assert_eq!(chunks.iter().map(|c| c.len).sum::<u64>(), data.len() as u64);
    }
}

#[test]
fn ignore_rules_preserve_anchoring_directory_only_and_last_match() {
    let lines =
        ["# comment", "", "*.log", "!keep.log", "/build", "node_modules/", "assets/**/secret"]
            .map(str::to_owned);
    let pats = Patterns::parse(&lines);
    for (path, is_dir, ignored) in [
        ("logs/error.log", false, true),
        ("logs/keep.log", false, false),
        ("build", true, true),
        ("sub/build", true, false),
        ("project/node_modules", true, true),
        ("node_modules", false, false),
        ("assets/secret", false, true),
        ("assets/a/b/secret", false, true),
        ("assets/ordinary", false, false),
    ] {
        assert_eq!(pats.ignored(path, is_dir), ignored, "{path}");
    }
}

#[test]
fn renamed_or_moved_files_and_stale_partials_reuse_chunks_across_folders() {
    let tree = Tree::new();
    let mut state = 0x1234_5678_9abc_def0u64;
    let mut base_data: Vec<u8> = (0..MAX_CHUNK * 6).map(|_| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state as u8
    }).collect();
    put(&tree.local, "old-dir/game.exe", &base_data);
    put(&tree.remote, "new-dir/game.exe", &base_data);
    let (content, chunks) = describe(&tree.remote.join("new-dir/game.exe")).unwrap();
    let mut input = wire(vec![
        Msg::Diffs(Plan {
            refs: vec![FileRef { path: "new-dir/game.exe".into(), content, chunks }],
            deletes: vec![],
            total: 1,
        }),
        Msg::Done,
    ]);
    let mut output = Vec::new();
    let mut sink = std::io::sink();
    let mut progress = Progress::new(false, &mut sink);
    let stats = transfer(&mut output, &mut input, &tree.local, &tree.cache, false, &options(), &mut progress).unwrap();
    assert_eq!(stats.received, 0);
    assert_eq!(fs::read(tree.local.join("new-dir/game.exe")).unwrap(), base_data);

    // Also verify a stale partial from an older build donates matching chunks to a newer build.
    let tree2 = Tree::new();
    let partial_dir = tree2.local.join(PARTIAL_DIR);
    fs::create_dir_all(&partial_dir).unwrap();
    fs::write(partial_dir.join("old-build.0"), &base_data).unwrap();
    for b in &mut base_data[..16] {
        *b ^= 0xff;
    }
    put(&tree2.remote, "game.exe", &base_data);
    let (new_content, new_chunks) = describe(&tree2.remote.join("game.exe")).unwrap();
    let mut msgs = vec![Msg::Diffs(Plan {
        refs: vec![FileRef { path: "game.exe".into(), content: new_content, chunks: new_chunks.clone() }],
        deletes: vec![],
        total: 1,
    })];
    let first_len = new_chunks[0].len as usize;
    msgs.push(Msg::Chunk { compressed: false, data: base_data[..first_len].to_vec() });
    msgs.push(Msg::Done);
    let mut input = wire(msgs);
    let mut output = Vec::new();
    let stats = transfer(&mut output, &mut input, &tree2.local, &tree2.cache, false, &options(), &mut progress).unwrap();
    assert_eq!(stats.received, first_len as u64);
    assert_eq!(fs::read(tree2.local.join("game.exe")).unwrap(), base_data);
    assert!(!tree2.local.join(PARTIAL_DIR).exists());
}

#[test]
fn stalled_client_does_not_block_concurrent_sync_in_serve() {
    let tree = Tree::new();
    put(&tree.remote, "hello.txt", b"concurrent world");
    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = probe.local_addr().unwrap().to_string();
    drop(probe);
    let base = tree.remote.clone();
    let cache = tree.cache.clone();
    let listen = address.clone();
    std::thread::spawn(move || {
        let _ = serve(
            &[&transport::tcp::TCP, &transport::kcp::KCP],
            Some(&base),
            &listen,
            "",
            &cache,
        );
    });
    let mut stalled = None;
    for _ in 0..50 {
        if let Ok(stream) = std::net::TcpStream::connect(&address) {
            stalled = Some(stream);
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let _stalled = stalled.expect("daemon did not start");
    sync(
        &transport::kcp::KCP,
        &tree.local,
        ".",
        &address,
        "",
        &tree.cache,
        true,
        &options(),
        true,
    ).unwrap();
    assert_eq!(fs::read(tree.local.join("hello.txt")).unwrap(), b"concurrent world");
}
