//! `EnvironmentFlags::PREV_SNAPSHOT` (LMDB 1.0's `MDB_PREVSNAPSHOT`), in
//! environments of both formats.
//!
//! The tests cover:
//!
//! * the previous snapshot until the first commit,
//! * the exclusive lock until then,
//! * `MDB_ENV_BUSY` for a writer that is not alone,
//! * read-only handles, alone and next to other processes,
//! * `NO_LOCK` handles,
//! * copies,
//! * two-phase commit. The commit of a prepared transaction ends the flag
//!   as a plain commit does, and so does a rollback.
//!
//! The other process is this test binary run again ([`Peer`]).
//!
//! C 0.9 reads and audits the 0.9 files that the tests leave. C 1.0 does
//! the same for 1.0 files in `rlmdb-capi/tests` and `interop`. C 1.0
//! behaves differently in five places, which the tests name
//! (`KNOWN_C_BUGS.md` rows 67 to 71).

mod common;

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

use rlmdb::consts::MDB_ENV_BUSY;
use rlmdb::{Dbi, Environment, EnvironmentFlags, Format, Transaction, WriteFlags};

const FORMATS: [Format; 2] = [Format::V09, Format::V10];

fn open(dir: &Path, format: Format, flags: EnvironmentFlags) -> rlmdb::Result<Environment> {
    Environment::builder()
        .format(format)
        .map_size(64 << 20)
        .flags(flags | EnvironmentFlags::NO_SYNC)
        .open(dir)
}

fn put(env: &Environment, key: &str, value: &str) {
    let mut txn = env.begin_rw_txn().unwrap();
    txn.put(
        Dbi::MAIN,
        key.as_bytes(),
        value.as_bytes(),
        WriteFlags::empty(),
    )
    .unwrap();
    txn.commit().unwrap();
}

/// `key=value ...` of the main DB, and the txnid, in a read transaction.
fn contents(env: &Environment) -> (String, u64) {
    let txn = env.begin_ro_txn().unwrap();
    let mut c = txn.cursor(Dbi::MAIN).unwrap();
    let mut items = Vec::new();
    while let Some((k, v)) = c.next().unwrap() {
        items.push(format!(
            "{}={}",
            String::from_utf8_lossy(k),
            String::from_utf8_lossy(v)
        ));
    }
    (items.join(" "), txn.id())
}

/// Makes a new environment of `format` in `dir` and commits twice: `a=1`
/// in transaction 1, `b=2` in transaction 2.
fn two_commits(dir: &Path, format: Format) {
    let env = open(dir, format, EnvironmentFlags::empty()).unwrap();
    put(&env, "a", "1");
    put(&env, "b", "2");
}

fn has_prev(env: &Environment) -> bool {
    env.flags().contains(EnvironmentFlags::PREV_SNAPSHOT)
}

/// C 0.9 reads a 0.9 environment, and its page audit passes.
///
/// For a 1.0 environment this does nothing. Those are checked in `interop`
/// and `rlmdb-capi/tests/capi_prevsnapshot.rs`.
fn c_reads(dir: &Path, format: Format, want: &str) {
    if format != Format::V09 {
        return;
    }
    let Some(c) = common::c_tools() else {
        return;
    };
    let got: Vec<String> = c
        .dump(dir, None)
        .iter()
        .map(|(k, v)| {
            format!(
                "{}={}",
                String::from_utf8_lossy(k),
                String::from_utf8_lossy(v)
            )
        })
        .collect();
    assert_eq!(got.join(" "), want, "C 0.9's mdb_dump");
    c.peer_ok(&["check-freelist", dir.to_str().unwrap()]);
}

#[test]
fn previous_snapshot_until_the_first_commit() {
    for format in FORMATS {
        let dir = tempfile::tempdir().unwrap();
        two_commits(dir.path(), format);
        let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
        assert!(has_prev(&env));
        assert_eq!(contents(&env), ("a=1".into(), 1));
        let info = env.info().unwrap();
        assert_eq!(info.last_txnid, 1, "{format:?}");
        assert_eq!(env.stat().unwrap().entries, 1);
        assert_eq!(env.freelist().unwrap(), 0);

        // Nothing ends the flag but a commit that writes.
        env.begin_rw_txn().unwrap().commit().unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        txn.put(Dbi::MAIN, b"x", b"y", WriteFlags::empty()).unwrap();
        txn.abort();
        assert!(has_prev(&env));
        assert_eq!(contents(&env), ("a=1".into(), 1));

        // The write transaction begins from the previous snapshot, so it
        // has txnid 2 again. Its commit discards the latest snapshot.
        let txn = env.begin_rw_txn().unwrap();
        assert_eq!(txn.id(), 2);
        drop(txn);
        put(&env, "c", "3");
        assert!(!has_prev(&env));
        assert_eq!(contents(&env), ("a=1 c=3".into(), 2));
        assert_eq!(env.info().unwrap().last_txnid, 2);
        // The next commit keeps it. C 1.0 overwrites it (row 67).
        put(&env, "d", "4");
        assert_eq!(contents(&env), ("a=1 c=3 d=4".into(), 3));
        drop(env);

        let env = open(dir.path(), format, EnvironmentFlags::empty()).unwrap();
        assert_eq!(contents(&env), ("a=1 c=3 d=4".into(), 3));
        drop(env);
        c_reads(dir.path(), format, "a=1 c=3 d=4");

        // A read-only handle that is alone has the previous snapshot until
        // it is closed.
        let ro = EnvironmentFlags::READ_ONLY | EnvironmentFlags::PREV_SNAPSHOT;
        let env = open(dir.path(), format, ro).unwrap();
        assert!(has_prev(&env));
        assert_eq!(contents(&env), ("a=1 c=3".into(), 2));
        assert_eq!(env.info().unwrap().last_txnid, 2);
        let inactive = env.begin_ro_txn().unwrap().reset();
        assert_eq!(inactive.renew().unwrap().id(), 2);
        assert!(has_prev(&env));
    }
}

/// A new environment opened with the flag: both meta pages hold txnid 0.
#[test]
fn new_environment() {
    for format in FORMATS {
        let dir = tempfile::tempdir().unwrap();
        let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
        assert_eq!(env.format(), format);
        assert_eq!(contents(&env), (String::new(), 0));
        put(&env, "a", "1");
        assert!(!has_prev(&env));
        put(&env, "b", "2");
        assert_eq!(contents(&env), ("a=1 b=2".into(), 2));
        drop(env);
        c_reads(dir.path(), format, "a=1 b=2");
    }
}

/// The previous snapshot is the older of the two meta pages, also after a
/// commit that grew the data file. The write transaction allocates from
/// the end of the file as that snapshot has it. Its commit leaves a file
/// that the C peers audit.
#[test]
fn commit_on_a_previous_snapshot_with_more_pages() {
    for format in FORMATS {
        let dir = tempfile::tempdir().unwrap();
        let env = open(dir.path(), format, EnvironmentFlags::empty()).unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        for i in 0..100u32 {
            let k = format!("k{i:04}");
            txn.put(Dbi::MAIN, k.as_bytes(), &[1u8; 600], WriteFlags::empty())
                .unwrap();
        }
        txn.commit().unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        for i in 100..400u32 {
            let k = format!("k{i:04}");
            txn.put(Dbi::MAIN, k.as_bytes(), &[2u8; 600], WriteFlags::empty())
                .unwrap();
        }
        txn.commit().unwrap();
        let grown = env.info().unwrap().last_pgno;
        drop(env);

        let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
        let before = env.info().unwrap().last_pgno;
        assert!(before < grown, "{before} {grown}");
        assert_eq!(env.stat().unwrap().entries, 100);
        let mut txn = env.begin_rw_txn().unwrap();
        for i in 50..60u32 {
            txn.del(Dbi::MAIN, format!("k{i:04}").as_bytes(), None)
                .unwrap();
        }
        txn.put(Dbi::MAIN, b"z", b"z", WriteFlags::empty()).unwrap();
        txn.commit().unwrap();
        assert_eq!(env.stat().unwrap().entries, 91);
        assert!(env.info().unwrap().last_pgno < grown);
        drop(env);
        if format == Format::V09 {
            if let Some(c) = common::c_tools() {
                assert_eq!(c.dump(dir.path(), None).len(), 91);
                c.peer_ok(&["check-freelist", dir.path().to_str().unwrap()]);
            }
        }
    }
}

/// A plain copy of an environment opened with the flag is a copy of the
/// previous snapshot, as a compacting copy is. Both meta pages of the copy
/// name it. The plain copy of C 1.0 names the latest commit (row 69).
#[test]
fn copies_hold_the_previous_snapshot() {
    for format in FORMATS {
        let dir = tempfile::tempdir().unwrap();
        let env = open(dir.path(), format, EnvironmentFlags::empty()).unwrap();
        put(&env, "a", "1");
        let mut txn = env.begin_rw_txn().unwrap();
        for i in 0..300u32 {
            let k = format!("k{i:04}");
            txn.put(Dbi::MAIN, k.as_bytes(), &[3u8; 700], WriteFlags::empty())
                .unwrap();
        }
        txn.commit().unwrap();
        drop(env);
        for flags in [
            EnvironmentFlags::PREV_SNAPSHOT,
            EnvironmentFlags::PREV_SNAPSHOT | EnvironmentFlags::READ_ONLY,
            EnvironmentFlags::PREV_SNAPSHOT | EnvironmentFlags::NO_LOCK,
        ] {
            let env = open(dir.path(), format, flags).unwrap();
            for compact in [false, true] {
                let copy = tempfile::tempdir().unwrap();
                env.copy_to_path(copy.path(), compact).unwrap();
                let c = open(copy.path(), format, EnvironmentFlags::empty()).unwrap();
                assert_eq!(contents(&c).0, "a=1", "{format:?} {flags:?} {compact}");
                if !compact {
                    assert_eq!(c.info().unwrap().last_txnid, 1);
                    // Both meta pages name it. So the previous snapshot of
                    // the copy is the same one.
                    drop(c);
                    let c = open(copy.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
                    assert_eq!(contents(&c), ("a=1".into(), 1));
                }
            }
        }
    }
}

/// `NO_LOCK`: the handle has the data file to itself in this process until
/// its first commit.
#[test]
fn no_lock_handle_holds_the_file_until_its_first_commit() {
    let ebusy = libc::EBUSY;
    for format in FORMATS {
        let dir = tempfile::tempdir().unwrap();
        two_commits(dir.path(), format);
        let nolock = EnvironmentFlags::NO_LOCK;
        let prev = nolock | EnvironmentFlags::PREV_SNAPSHOT;
        let env = open(dir.path(), format, prev).unwrap();
        assert_eq!(contents(&env), ("a=1".into(), 1));
        for flags in [nolock, nolock | EnvironmentFlags::READ_ONLY, prev] {
            let e = open(dir.path(), format, flags).unwrap_err();
            assert_eq!(e.to_err_code(), ebusy, "{flags:?}");
        }
        assert_eq!(
            open(dir.path(), format, EnvironmentFlags::empty())
                .unwrap_err()
                .to_err_code(),
            ebusy
        );
        put(&env, "c", "3");
        assert!(!has_prev(&env));
        // Now it is an ordinary NO_LOCK handle, and others share the file.
        let other = open(dir.path(), format, nolock).unwrap();
        assert_eq!(contents(&other), ("a=1 c=3".into(), 2));
        put(&other, "d", "4");
        assert_eq!(contents(&env), ("a=1 c=3 d=4".into(), 3));
        put(&env, "e", "5");
        assert_eq!(contents(&other), ("a=1 c=3 d=4 e=5".into(), 4));
        // While another NO_LOCK handle has the file, a PREV_SNAPSHOT handle
        // cannot open it.
        let e = open(dir.path(), format, prev).unwrap_err();
        assert_eq!(e.to_err_code(), ebusy);
        drop((env, other));

        // A read-only handle has the file to itself until it is closed.
        let ro = prev | EnvironmentFlags::READ_ONLY;
        let env = open(dir.path(), format, ro).unwrap();
        assert_eq!(contents(&env), ("a=1 c=3 d=4".into(), 3));
        let e = open(dir.path(), format, nolock).unwrap_err();
        assert_eq!(e.to_err_code(), ebusy);
        drop(env);
        let env = open(dir.path(), format, nolock).unwrap();
        assert_eq!(contents(&env), ("a=1 c=3 d=4 e=5".into(), 4));
        drop(env);
        c_reads(dir.path(), format, "a=1 c=3 d=4 e=5");
    }
}

#[test]
fn flag_cannot_be_set_on_an_open_environment() {
    let dir = tempfile::tempdir().unwrap();
    let env = open(dir.path(), Format::V09, EnvironmentFlags::empty()).unwrap();
    let e = env
        .set_flags(EnvironmentFlags::PREV_SNAPSHOT, true)
        .unwrap_err();
    assert_eq!(e.to_err_code(), libc::EINVAL);
}

// ---------------------------------------------------------------------------
// Another process
// ---------------------------------------------------------------------------

/// The variable that makes [`peer_process`] act: `<format> <dir>`.
const PEER_VAR: &str = "RLMDB_PREV_SNAPSHOT_PEER";

/// Not a test: the body of the other process of the tests below, which is
/// this binary run again with [`PEER_VAR`] set.
///
/// It reads commands from stdin and answers each with one line
/// `PEER <answer>`:
///
/// * `open <flags>` opens the environment with these flag bits. The answer
///   is `ok` or `err <code>`.
/// * `close` closes it.
/// * `get` answers `<contents> @<txnid>` of a read transaction.
/// * `put <key> <value>` commits the item. The answer is `ok`.
#[test]
#[ignore = "helper process of the tests in this file"]
fn peer_process() {
    let Ok(arg) = std::env::var(PEER_VAR) else {
        return;
    };
    let (format, dir) = arg.split_once(' ').unwrap();
    let format = Format::from_name(format.as_bytes()).unwrap();
    let mut env = None;
    for line in std::io::stdin().lock().lines() {
        let line = line.unwrap();
        let words: Vec<&str> = line.split(' ').collect();
        let answer = match words[..] {
            ["open", flags] => {
                let flags = EnvironmentFlags::from_bits_retain(flags.parse().unwrap());
                match Environment::builder()
                    .format(format)
                    .flags(flags | EnvironmentFlags::NO_SYNC)
                    .open(dir)
                {
                    Ok(e) => {
                        env = Some(e);
                        "ok".to_owned()
                    }
                    Err(e) => format!("err {}", e.to_err_code()),
                }
            }
            ["close"] => {
                env = None;
                "ok".to_owned()
            }
            ["get"] => {
                let (items, txnid) = contents(env.as_ref().unwrap());
                format!("{items} @{txnid}")
            }
            ["put", k, v] => {
                put(env.as_ref().unwrap(), k, v);
                "ok".to_owned()
            }
            _ => panic!("bad command {line}"),
        };
        println!("PEER {answer}");
    }
}

/// The other process, run by [`peer_process`].
struct Peer {
    child: Child,
    stdin: ChildStdin,
    answers: Receiver<String>,
}

impl Peer {
    fn start(dir: &Path, format: Format) -> Peer {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "peer_process",
                "--exact",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(PEER_VAR, format!("{} {}", format.name(), dir.display()))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, answers) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                // libtest prints "test peer_process ... " before it.
                if let Some(at) = line.find("PEER ") {
                    let _ = tx.send(line[at + 5..].to_owned());
                }
            }
        });
        Peer {
            child,
            stdin,
            answers,
        }
    }

    fn send(&mut self, command: &str) {
        writeln!(self.stdin, "{command}").unwrap();
        self.stdin.flush().unwrap();
    }

    fn wait(&self) -> String {
        match self.answers.recv_timeout(Duration::from_secs(60)) {
            Ok(a) => a,
            Err(e) => panic!("peer: {e}"),
        }
    }

    fn ask(&mut self, command: &str) -> String {
        self.send(command);
        self.wait()
    }

    /// `true` if no answer comes within a while. The peer then waits for a
    /// lock.
    fn waits(&self) -> bool {
        matches!(
            self.answers.recv_timeout(Duration::from_millis(500)),
            Err(RecvTimeoutError::Timeout)
        )
    }

    fn open(&mut self, flags: EnvironmentFlags) -> String {
        self.ask(&format!("open {}", flags.bits()))
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A writer on the previous snapshot must be alone. It gets `MDB_ENV_BUSY`
/// while another process has the environment open.
///
/// A read-only handle may share the environment. It reads the previous
/// snapshot and leaves the lock file as it is. So the next commit of the
/// other process builds on the latest snapshot.
///
/// C 1.0 publishes the previous snapshot in the lock file instead, and
/// that commit overwrites the latest one (row 68).
#[test]
fn writer_must_be_alone_reader_need_not() {
    for format in FORMATS {
        let dir = tempfile::tempdir().unwrap();
        two_commits(dir.path(), format);
        let mut peer = Peer::start(dir.path(), format);
        assert_eq!(peer.open(EnvironmentFlags::empty()), "ok");

        let e = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap_err();
        assert_eq!(e.to_err_code(), MDB_ENV_BUSY, "{format:?}");
        let ro = EnvironmentFlags::READ_ONLY | EnvironmentFlags::PREV_SNAPSHOT;
        let env = open(dir.path(), format, ro).unwrap();
        assert!(has_prev(&env));
        let txn = env.begin_ro_txn().unwrap();
        assert_eq!(txn.id(), 1);
        assert_eq!(txn.get(Dbi::MAIN, b"b").unwrap(), None);
        // The slot pins the snapshot read.
        let pinned: Vec<_> = env
            .reader_list()
            .unwrap()
            .into_iter()
            .filter_map(|r| r.txnid)
            .collect();
        assert_eq!(pinned, [1]);
        assert_eq!(env.info().unwrap().last_txnid, 1);

        assert_eq!(peer.ask("get"), "a=1 b=2 @2");
        assert_eq!(peer.ask("put c 3"), "ok");
        assert_eq!(peer.ask("get"), "a=1 b=2 c=3 @3");
        // Still pinned: snapshot 1 is intact.
        assert_eq!(txn.get(Dbi::MAIN, b"a").unwrap(), Some(&b"1"[..]));
        drop(txn);
        // Each read transaction takes the previous snapshot of the moment.
        assert_eq!(contents(&env), ("a=1 b=2".into(), 2));
        let copy = tempfile::tempdir().unwrap();
        env.copy_to_path(copy.path(), false).unwrap();
        drop(env);
        let c = open(copy.path(), format, EnvironmentFlags::empty()).unwrap();
        assert_eq!(contents(&c), ("a=1 b=2".into(), 2));
        drop(c);
        assert_eq!(peer.ask("put d 4"), "ok");
        assert_eq!(peer.ask("close"), "ok");
        drop(peer);
        let env = open(dir.path(), format, EnvironmentFlags::empty()).unwrap();
        assert_eq!(contents(&env), ("a=1 b=2 c=3 d=4".into(), 4));
        drop(env);
        c_reads(dir.path(), format, "a=1 b=2 c=3 d=4");
    }
}

/// A writer on the previous snapshot keeps the exclusive lock until its
/// first commit. Another process that opens the environment waits until
/// then, and then sees that commit.
///
/// C 1.0 publishes the txnid of the previous snapshot at that point. So
/// the other process sees the snapshot before the commit, and its next
/// commit overwrites the commit (row 67).
///
/// A handle that closes while it holds the lock leaves the latest snapshot
/// to the process that waited (row 70).
///
/// On FreeBSD only the first part runs. In the other parts, the handle
/// that closes is the last user of the lock file. The kernel then destroys
/// the mutexes, and the process that waited fails its first lock with
/// `EINVAL`. C behaves the same (`KNOWN_C_BUGS.md` row 81).
#[test]
fn others_wait_for_the_first_commit() {
    for format in FORMATS {
        let dir = tempfile::tempdir().unwrap();
        two_commits(dir.path(), format);
        let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
        let mut peer = Peer::start(dir.path(), format);
        peer.send(&format!("open {}", EnvironmentFlags::empty().bits()));
        assert!(
            peer.waits(),
            "{format:?}: the peer opened before the commit"
        );
        // Neither an empty commit nor an abort lets it in.
        env.begin_rw_txn().unwrap().commit().unwrap();
        env.begin_rw_txn().unwrap().abort();
        assert!(peer.waits());
        put(&env, "c", "3");
        assert_eq!(peer.wait(), "ok");
        assert_eq!(peer.ask("get"), "a=1 c=3 @2");
        assert_eq!(peer.ask("put d 4"), "ok");
        assert_eq!(contents(&env), ("a=1 c=3 d=4".into(), 3));
        put(&env, "e", "5");
        assert_eq!(peer.ask("get"), "a=1 c=3 d=4 e=5 @4");
        assert_eq!(peer.ask("close"), "ok");
        drop(peer);
        drop(env);
        c_reads(dir.path(), format, "a=1 c=3 d=4 e=5");
        if cfg!(target_os = "freebsd") {
            eprintln!(
                "NOTE: {format:?}: skipped the handles that close while another process \
                 waits: the kernel destroys the mutexes with the last mapping \
                 (KNOWN_C_BUGS.md row 81)"
            );
            continue;
        }

        // A read-only handle that is alone keeps the lock until it is
        // closed, and so does a writer that never commits. The process
        // that waited for it then reads the latest snapshot and builds on
        // it. The handle published that snapshot when it closed.
        //
        // C 1.0 leaves the previous one in the lock file. The waiting
        // process attaches to that lock file where the closing process
        // does not remove the shared locks, as on Linux. Its next commit
        // then overwrites the latest snapshot (row 70).
        let ro = EnvironmentFlags::READ_ONLY | EnvironmentFlags::PREV_SNAPSHOT;
        let env = open(dir.path(), format, ro).unwrap();
        let mut peer = Peer::start(dir.path(), format);
        peer.send(&format!("open {}", EnvironmentFlags::empty().bits()));
        assert!(peer.waits());
        assert_eq!(contents(&env), ("a=1 c=3 d=4".into(), 3));
        drop(env);
        assert_eq!(peer.wait(), "ok");
        assert_eq!(peer.ask("get"), "a=1 c=3 d=4 e=5 @4");
        assert_eq!(peer.ask("put f 6"), "ok");
        assert_eq!(peer.ask("close"), "ok");

        let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
        assert_eq!(contents(&env), ("a=1 c=3 d=4 e=5".into(), 4));
        peer.send(&format!("open {}", EnvironmentFlags::empty().bits()));
        assert!(peer.waits());
        env.begin_rw_txn().unwrap().abort();
        drop(env);
        assert_eq!(peer.wait(), "ok");
        assert_eq!(peer.ask("get"), "a=1 c=3 d=4 e=5 f=6 @5");
        assert_eq!(peer.ask("put g 7"), "ok");
        assert_eq!(peer.ask("get"), "a=1 c=3 d=4 e=5 f=6 g=7 @6");
        assert_eq!(peer.ask("close"), "ok");
        drop(peer);
        c_reads(dir.path(), format, "a=1 c=3 d=4 e=5 f=6 g=7");
    }
}

/// Two-phase commit (`RwTxn::prepare`, `PreparedTxn::commit`).
///
/// * The prepared commit is the first commit. It ends the flag and shares
///   the lock as a plain commit does. C reaches the same code from
///   `mdb_txn_commit` of a prepared transaction.
/// * The prepare alone ends nothing.
/// * A prepared transaction that is aborted keeps the flag.
/// * The prepared commit can then be rolled back, to the snapshot that the
///   flag stepped back to.
#[test]
fn prepared_commit_ends_the_flag() {
    for format in FORMATS {
        let dir = tempfile::tempdir().unwrap();
        two_commits(dir.path(), format);
        let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
        let mut peer = Peer::start(dir.path(), format);
        peer.send(&format!("open {}", EnvironmentFlags::empty().bits()));
        assert!(peer.waits());

        let mut txn = env.begin_rw_txn().unwrap();
        txn.put(Dbi::MAIN, b"x", b"y", WriteFlags::empty()).unwrap();
        txn.prepare().unwrap().abort();
        assert!(has_prev(&env));
        assert!(peer.waits());

        let mut txn = env.begin_rw_txn().unwrap();
        txn.put(Dbi::MAIN, b"c", b"3", WriteFlags::empty()).unwrap();
        let prepared = txn.prepare().unwrap();
        assert_eq!(prepared.id(), 2);
        assert!(has_prev(&env));
        assert!(
            peer.waits(),
            "{format:?}: the peer opened after the prepare"
        );
        prepared.commit().unwrap();
        assert!(!has_prev(&env));
        assert_eq!(peer.wait(), "ok");
        assert_eq!(peer.ask("get"), "a=1 c=3 @2");
        assert_eq!(contents(&env), ("a=1 c=3".into(), 2));
        assert_eq!(peer.ask("close"), "ok");
        drop(peer);

        env.rollback(2).unwrap();
        assert_eq!(contents(&env), ("a=1".into(), 1));
        put(&env, "d", "4");
        assert_eq!(contents(&env), ("a=1 d=4".into(), 2));
        drop(env);
        c_reads(dir.path(), format, "a=1 d=4");
    }
}

/// A rollback while the environment has the flag, which is before its
/// first commit. The rollback makes C's checks and writes C's page. Then
/// the flag ends as after the first commit.
///
/// The environment reports the txnid of the previous snapshot. So the
/// txnid to roll back is that plus one. The reported one is not the newest
/// commit and cannot be rolled back.
///
/// The data file is what a rollback without the flag leaves. That these
/// are the bytes of C 1.0 is checked in `rlmdb-capi/tests/capi_2pc.rs` and
/// `capi_prevsnapshot.rs`.
///
/// Afterwards:
///
/// * the handle reads and reports the snapshot that is now the newest,
/// * the lock is shared, so another process opens at once,
/// * a second rollback fails as in C,
/// * a commit works and is published.
///
/// C keeps the flag, which then picks the page that the rollback wrote
/// (row 71).
///
/// A read-only handle cannot roll back and keeps the flag. It gets
/// `EACCES`. In C it gets `EBADF`, and the environment is unusable.
#[test]
fn rollback_with_the_flag_ends_it() {
    let cant = rlmdb::consts::MDB_CANT_ROLLBACK;
    for format in FORMATS {
        for nolock in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            two_commits(dir.path(), format);
            // The same rollback without the flag, on a copy.
            let plain = tempfile::tempdir().unwrap();
            std::fs::copy(dir.path().join("data.mdb"), plain.path().join("data.mdb")).unwrap();
            let mut flags = EnvironmentFlags::PREV_SNAPSHOT;
            if nolock {
                flags |= EnvironmentFlags::NO_LOCK;
            }
            let env = open(dir.path(), format, flags).unwrap();
            let reported = env.info().unwrap().last_txnid as u64;
            assert_eq!(reported, 1);
            let e = env.rollback(reported).unwrap_err();
            assert_eq!(e.to_err_code(), cant, "{format:?}");
            assert!(has_prev(&env));
            env.rollback(reported + 1).unwrap();
            assert!(!has_prev(&env), "{format:?} nolock {nolock}");
            assert_eq!(contents(&env), ("a=1".into(), 1));
            assert_eq!(env.info().unwrap().last_txnid, 1);
            assert_eq!(env.stat().unwrap().entries, 1);
            let rolled_back = std::fs::read(dir.path().join("data.mdb")).unwrap();
            {
                let p = open(
                    plain.path(),
                    format,
                    flags - EnvironmentFlags::PREV_SNAPSHOT,
                )
                .unwrap();
                p.rollback(2).unwrap();
            }
            assert!(
                rolled_back == std::fs::read(plain.path().join("data.mdb")).unwrap(),
                "{format:?}: not the file a rollback without the flag leaves"
            );
            // A second rollback fails, as in C: the previous page holds no
            // snapshot. A rollback of the old newest txnid fails too.
            for txnid in [1, 2] {
                let e = env.rollback(txnid).unwrap_err();
                assert_eq!(e.to_err_code(), cant, "{format:?} {txnid}");
            }

            let mut peer = (!nolock).then(|| Peer::start(dir.path(), format));
            let other = if nolock {
                // The file is shared with the other handles of the process
                // now.
                Some(open(dir.path(), format, flags - EnvironmentFlags::PREV_SNAPSHOT).unwrap())
            } else {
                let p = peer.as_mut().unwrap();
                assert_eq!(p.open(EnvironmentFlags::empty()), "ok");
                assert_eq!(p.ask("get"), "a=1 @1");
                None
            };
            put(&env, "c", "3");
            assert_eq!(contents(&env), ("a=1 c=3".into(), 2));
            if let Some(p) = peer.as_mut() {
                assert_eq!(p.ask("get"), "a=1 c=3 @2");
                assert_eq!(p.ask("close"), "ok");
            }
            if let Some(o) = &other {
                assert_eq!(contents(o), ("a=1 c=3".into(), 2));
            }
            drop((peer, other, env));
            let env = open(dir.path(), format, EnvironmentFlags::empty()).unwrap();
            assert_eq!(contents(&env), ("a=1 c=3".into(), 2));
            drop(env);
            c_reads(dir.path(), format, "a=1 c=3");
        }

        // Read-only: no rollback, the flag stays, nothing changes.
        let dir = tempfile::tempdir().unwrap();
        two_commits(dir.path(), format);
        let ro = EnvironmentFlags::READ_ONLY | EnvironmentFlags::PREV_SNAPSHOT;
        let env = open(dir.path(), format, ro).unwrap();
        let e = env.rollback(2).unwrap_err();
        assert_eq!(e.to_err_code(), libc::EACCES);
        assert!(has_prev(&env));
        assert_eq!(contents(&env), ("a=1".into(), 1));
        drop(env);
        let env = open(dir.path(), format, EnvironmentFlags::empty()).unwrap();
        assert_eq!(contents(&env), ("a=1 b=2".into(), 2));
    }
}

/// A process with `PREV_SNAPSHOT` is killed while another one waits to open
/// the environment. The other one gets the latest snapshot (row 70).
///
/// A write transaction that has not committed does not change that, once it
/// has ended.
#[test]
#[cfg(not(target_os = "freebsd"))]
fn a_killed_process_leaves_the_latest_snapshot() {
    let ro = EnvironmentFlags::READ_ONLY | EnvironmentFlags::PREV_SNAPSHOT;
    for format in FORMATS {
        for flags in [EnvironmentFlags::PREV_SNAPSHOT, ro] {
            let dir = tempfile::tempdir().unwrap();
            two_commits(dir.path(), format);
            let mut holder = Peer::start(dir.path(), format);
            assert_eq!(holder.open(flags), "ok");
            assert_eq!(holder.ask("get"), "a=1 @1");
            let mut peer = Peer::start(dir.path(), format);
            peer.send(&format!("open {}", EnvironmentFlags::empty().bits()));
            assert!(peer.waits());
            drop(holder);
            assert_eq!(peer.wait(), "ok");
            assert_eq!(peer.ask("get"), "a=1 b=2 @2");
            assert_eq!(peer.ask("put c 3"), "ok");
            assert_eq!(peer.ask("get"), "a=1 b=2 c=3 @3");
            assert_eq!(peer.ask("close"), "ok");
        }
    }
}

const RECORDS: u32 = 600;

fn fill(txn: &mut rlmdb::RwTxn<'_>, n: u32, value: u8) {
    for i in 0..n {
        let value = [value; 1000];
        txn.put(Dbi::MAIN, &i.to_be_bytes(), &value, WriteFlags::empty())
            .unwrap();
    }
}

/// Opens the environment normally. It must hold `RECORDS` records, which all
/// have the value of the transaction that wrote the newest snapshot. Returns
/// that value.
fn whole_snapshot(dir: &Path, format: Format) -> u8 {
    let env = open(dir, format, EnvironmentFlags::empty()).unwrap();
    let txn = env.begin_ro_txn().unwrap();
    let want = txn.id() as u8;
    assert_eq!(
        txn.stat(Dbi::MAIN).unwrap().entries as u32,
        RECORDS,
        "{format:?}"
    );
    for i in 0..RECORDS {
        let v = txn.get(Dbi::MAIN, &i.to_be_bytes()).unwrap().unwrap();
        assert!(v.iter().all(|&b| b == want), "{format:?}: record {i}");
    }
    want
}

/// The first write transaction of a handle with `PREV_SNAPSHOT` does not
/// commit. It may have written over pages of the newest snapshot by then. The
/// file must hold a whole snapshot afterwards (`KNOWN_C_BUGS.md` row 102).
///
/// * A transaction that wrote no pages leaves the newest snapshot.
/// * One that did write leaves the older one.
/// * A commit whose meta page cannot be written leaves one of the two.
#[test]
fn a_transaction_that_does_not_commit_leaves_a_whole_snapshot() {
    let none = EnvironmentFlags::empty();
    for format in FORMATS {
        for how in ["small", "spill", "write map", "prepare", "failed commit"] {
            let dir = common::tempdir();
            {
                let env = open(dir.path(), format, none).unwrap();
                for v in 1..=5 {
                    let mut txn = env.begin_rw_txn().unwrap();
                    fill(&mut txn, RECORDS, v);
                    txn.commit().unwrap();
                }
            }
            let map = if how == "write map" {
                EnvironmentFlags::WRITE_MAP
            } else {
                none
            };
            let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT | map).unwrap();
            if how == "spill" {
                env.set_dirty_limit(16);
            }
            let mut txn = env.begin_rw_txn().unwrap();
            fill(&mut txn, if how == "small" { 20 } else { RECORDS }, 99);
            match how {
                "prepare" => txn.prepare().unwrap().abort(),
                "failed commit" => {
                    env.fail_next_meta_sync(5);
                    assert!(txn.commit().is_err());
                }
                _ => txn.abort(),
            }
            if how != "failed commit" {
                // The handle goes on from the older snapshot.
                let txn = env.begin_ro_txn().unwrap();
                assert_eq!(txn.id(), 4, "{format:?} {how}");
                let v = txn.get(Dbi::MAIN, &1u32.to_be_bytes()).unwrap().unwrap();
                assert_eq!(v[0], 4, "{format:?} {how}");
            }
            drop(env);
            let left = whole_snapshot(dir.path(), format);
            match how {
                "small" => assert_eq!(left, 5, "{format:?}"),
                "failed commit" => assert!(left == 4 || left == 5, "{format:?}"),
                _ => assert_eq!(left, 4, "{format:?} {how}"),
            }
        }
    }
}

/// As above, with a single commit before. The older snapshot is the empty
/// one of a new environment, with txnid 0.
#[test]
fn giving_up_the_first_commit_of_all() {
    for format in FORMATS {
        let dir = common::tempdir();
        put(
            &open(dir.path(), format, EnvironmentFlags::empty()).unwrap(),
            "a",
            "1",
        );
        let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        fill(&mut txn, 10, 9);
        txn.prepare().unwrap().abort();
        drop(env);
        c_reads(dir.path(), format, "");
        let env = open(dir.path(), format, EnvironmentFlags::empty()).unwrap();
        assert_eq!(contents(&env), (String::new(), 0), "{format:?}");
        put(&env, "b", "2");
        drop(env);
        c_reads(dir.path(), format, "b=2");
        let env = open(dir.path(), format, EnvironmentFlags::empty()).unwrap();
        assert_eq!(contents(&env), ("b=2".into(), 1), "{format:?}");
    }
}

/// A write transaction with `PREV_SNAPSHOT` gave the newest snapshot up and
/// aborted. The handle goes on from the older snapshot in everything it
/// does, and a new handle with the flag opens that snapshot too.
#[test]
fn the_handle_works_after_the_newest_snapshot_was_given_up() {
    let none = EnvironmentFlags::empty();
    for format in FORMATS {
        for lock in [none, EnvironmentFlags::NO_LOCK] {
            for how in ["prepare", "write map"] {
                let what = format!("{format:?} {lock:?} {how}");
                let dir = common::tempdir();
                {
                    let env = open(dir.path(), format, lock).unwrap();
                    for v in 1..=5 {
                        let mut txn = env.begin_rw_txn().unwrap();
                        fill(&mut txn, RECORDS, v);
                        txn.commit().unwrap();
                    }
                }
                let map = if how == "write map" {
                    EnvironmentFlags::WRITE_MAP
                } else {
                    none
                };
                let flags = EnvironmentFlags::PREV_SNAPSHOT | map | lock;
                let env = open(dir.path(), format, flags).unwrap();
                let check = |env: &Environment| {
                    let info = env.info().unwrap();
                    assert_eq!(info.last_txnid as u64, 4, "{what}");
                    assert!(info.last_pgno < 1 << 20, "{what}");
                    let entries = env.stat().unwrap().entries;
                    assert_eq!(entries as u32, RECORDS, "{what}");
                    let txn = env.begin_ro_txn().unwrap();
                    assert_eq!(txn.id(), 4, "{what}");
                };
                let give_up = || {
                    let mut txn = env.begin_rw_txn().unwrap();
                    fill(&mut txn, RECORDS, 99);
                    match how {
                        "prepare" => txn.prepare().unwrap().abort(),
                        _ => txn.abort(),
                    }
                };
                check(&env);
                give_up();
                check(&env);
                let size = env.info().unwrap().map_size;
                env.set_map_size(size * 2).unwrap();
                let copy = common::disk_tempdir();
                env.copy_to_path(copy.path(), false).unwrap();
                assert_eq!(whole_snapshot(copy.path(), format), 4, "{what}");
                give_up();
                check(&env);
                drop(env);

                let env = open(dir.path(), format, flags).unwrap();
                check(&env);
                let mut txn = env.begin_rw_txn().unwrap();
                fill(&mut txn, RECORDS, 5);
                txn.commit().unwrap();
                drop(env);
                assert_eq!(whole_snapshot(dir.path(), format), 5, "{what}");
            }
        }
    }
}

/// A commit with `PREV_SNAPSHOT` changes only the flags of the main DB, so it
/// writes no page. Its meta page cannot be written. The change must not
/// become visible under the txnid of the newest snapshot
/// (`KNOWN_C_BUGS.md` row 102).
#[test]
fn a_failed_commit_of_flags_leaves_a_whole_snapshot() {
    let none = EnvironmentFlags::empty();
    for format in FORMATS {
        let dir = common::tempdir();
        {
            let env = open(dir.path(), format, none).unwrap();
            for v in 1..=5 {
                let mut txn = env.begin_rw_txn().unwrap();
                fill(&mut txn, RECORDS, v);
                txn.commit().unwrap();
            }
        }
        let env = open(dir.path(), format, EnvironmentFlags::PREV_SNAPSHOT).unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        txn.create_db(None, rlmdb::DatabaseFlags::REVERSE_KEY)
            .unwrap();
        env.fail_next_meta_sync(5);
        assert!(txn.commit().is_err());
        drop(env);
        whole_snapshot(dir.path(), format);
        let env = open(dir.path(), format, none).unwrap();
        let txn = env.begin_ro_txn().unwrap();
        let flags = txn.db_flags(Dbi::MAIN).unwrap();
        assert!(
            !flags.contains(rlmdb::DatabaseFlags::REVERSE_KEY),
            "{format:?}"
        );
    }
}

/// The write of the meta page of a commit fails. The snapshot before the
/// newest is then still whole, for a rollback and for the flag
/// (`KNOWN_C_BUGS.md` row 107).
#[test]
fn a_failed_commit_keeps_the_previous_snapshot() {
    let none = EnvironmentFlags::empty();
    for format in FORMATS {
        for map in [none, EnvironmentFlags::WRITE_MAP] {
            for rollback in [false, true] {
                let what = format!("{format:?} {map:?} rollback {rollback}");
                let dir = common::tempdir();
                {
                    let env = open(dir.path(), format, map).unwrap();
                    for v in 1..=3 {
                        let mut txn = env.begin_rw_txn().unwrap();
                        fill(&mut txn, if v == 3 { RECORDS } else { 50 }, v);
                        if v == 3 {
                            env.fail_next_meta_sync(5);
                            assert!(txn.commit().is_err(), "{what}");
                        } else {
                            txn.commit().unwrap();
                        }
                    }
                }
                let env = if rollback {
                    let env = open(dir.path(), format, map).unwrap();
                    env.rollback(2).unwrap();
                    env
                } else {
                    open(dir.path(), format, map | EnvironmentFlags::PREV_SNAPSHOT).unwrap()
                };
                let txn = env.begin_ro_txn().unwrap();
                assert_eq!(txn.id(), 1, "{what}");
                let mut c = txn.cursor(Dbi::MAIN).unwrap();
                let mut n = 0;
                while let Some((_, v)) = c.next().unwrap() {
                    assert_eq!(v[0], 1, "{what}");
                    n += 1;
                }
                assert_eq!(n, 50, "{what}");
            }
        }
    }
}
