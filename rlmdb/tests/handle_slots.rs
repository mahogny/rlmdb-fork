//! Which slot of the handle table a database gets, when a nested
//! transaction drops databases and other transactions open them
//! (`KNOWN_C_BUGS.md` rows 20, 89 and 96).

mod common;

use rlmdb::{
    CursorOp, DatabaseFlags, Dbi, Environment, EnvironmentFlags, Format, MdbError, Result, RwTxn,
    Transaction, WriteFlags,
};

const CREATE: DatabaseFlags = DatabaseFlags::CREATE;
const NONE: WriteFlags = WriteFlags::empty();

fn env(dir: &std::path::Path, format: Format, max_dbs: u32) -> Environment {
    let mut b = Environment::builder();
    b.map_size(32 << 20)
        .max_dbs(max_dbs)
        .format(format)
        .flags(EnvironmentFlags::NO_LOCK | EnvironmentFlags::NO_SYNC);
    b.open(dir).unwrap()
}

fn fill(txn: &mut RwTxn<'_>, db: Dbi, tag: u8) {
    for i in 0..300u32 {
        txn.put(db, &i.to_be_bytes(), &[tag; 200], NONE).unwrap();
    }
}

/// The number of items of database `name`, which all hold `tag`.
fn count(env: &Environment, name: &str, tag: u8) -> usize {
    let txn = env.begin_ro_txn().unwrap();
    let db = txn.open_db(Some(name)).unwrap();
    let mut cursor = txn.cursor(db).unwrap();
    let mut n = 0;
    while let Some((_, v)) = cursor.next().unwrap() {
        assert!(v.iter().all(|&b| b == tag), "{name}: item {n}");
        n += 1;
    }
    n
}

/// Commits writes to another database, which reuse every free page.
fn churn(env: &Environment) {
    for tag in 0..4 {
        let mut txn = env.begin_rw_txn().unwrap();
        let db = txn.create_db(Some("churn"), CREATE).unwrap();
        fill(&mut txn, db, 100 + tag);
        txn.commit().unwrap();
    }
}

fn is<T: std::fmt::Debug>(rc: Result<T>, want: MdbError) {
    let code = rc.as_ref().err().map(|e| e.to_err_code());
    assert_eq!(code, Some(want.to_err_code()), "{rc:?}");
}

/// A nested transaction drops a database that its parent changed. A reader
/// opens it from the last snapshot, and the nested transaction aborts. The
/// reader must get the old slot, even if a lower one is free. With two slots
/// the changes of the parent were lost.
#[test]
fn a_reader_opens_a_database_dropped_in_a_child() {
    for format in [Format::V09, Format::V10] {
        let dir = common::tempdir();
        let env = env(dir.path(), format, 8);
        let mut txn = env.begin_rw_txn().unwrap();
        let low = txn.create_db(Some("low"), CREATE).unwrap();
        let a = txn.create_db(Some("a"), CREATE).unwrap();
        fill(&mut txn, a, 1);
        txn.commit().unwrap();
        // This frees a slot below that of "a".
        let mut txn = env.begin_rw_txn().unwrap();
        txn.drop_db(low).unwrap();
        txn.commit().unwrap();

        let mut txn = env.begin_rw_txn().unwrap();
        fill(&mut txn, a, 2);
        let mut child = txn.begin_nested_txn().unwrap();
        child.drop_db(a).unwrap();
        let reader = env.begin_ro_txn().unwrap();
        assert_eq!(reader.open_db(Some("a")).unwrap(), a);
        drop(reader);
        child.abort();
        assert_eq!(txn.open_db(Some("a")).unwrap(), a);
        txn.put(a, b"more", &[2; 200], NONE).unwrap();
        txn.commit().unwrap();
        churn(&env);
        assert_eq!(count(&env, "a", 2), 301, "{format:?}");
    }
}

/// A view without changes must not come back after the database was dropped
/// through a handle in another slot.
#[test]
fn a_dropped_database_stays_dropped() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 8);
    let mut txn = env.begin_rw_txn().unwrap();
    let a = txn.create_db(Some("a"), CREATE).unwrap();
    fill(&mut txn, a, 1);
    txn.commit().unwrap();

    let mut txn = env.begin_rw_txn().unwrap();
    txn.get(a, b"k").unwrap();
    env.close_db(a);
    let mut child = txn.begin_nested_txn().unwrap();
    child.create_db(Some("b"), CREATE).unwrap();
    child.open_db(Some("a")).unwrap();
    child.abort();
    let again = txn.open_db(Some("a")).unwrap();
    assert_ne!(again, a);
    txn.drop_db(again).unwrap();
    is(txn.open_db(Some("a")), MdbError::NotFound);
    let new = txn.create_db(Some("a"), CREATE).unwrap();
    assert_eq!(txn.stat(new).unwrap().entries, 0);
    txn.put(new, b"k", &[2; 200], NONE).unwrap();
    txn.commit().unwrap();
    churn(&env);
    assert_eq!(count(&env, "a", 2), 1);
}

/// With every slot in use, a nested transaction can still replace a database
/// that its parent changed. If it aborts, the parent has its database and
/// its changes back. The second database exists before in one case, and is
/// created in the other.
#[test]
fn a_child_replaces_a_database_in_a_full_table() {
    for exists in [false, true] {
        for commit in [false, true] {
            let dir = common::tempdir();
            let env = env(dir.path(), Format::V09, 1);
            if exists {
                let mut txn = env.begin_rw_txn().unwrap();
                let b = txn.create_db(Some("b"), CREATE).unwrap();
                fill(&mut txn, b, 5);
                txn.commit().unwrap();
                env.close_db(b);
            }
            let mut txn = env.begin_rw_txn().unwrap();
            let a = txn.create_db(Some("a"), CREATE).unwrap();
            fill(&mut txn, a, 1);
            let mut child = txn.begin_nested_txn().unwrap();
            child.drop_db(a).unwrap();
            let b = child.create_db(Some("b"), CREATE).unwrap();
            fill(&mut child, b, 6);
            // The slot is not free for others, because the drop is not final.
            let reader = env.begin_ro_txn().unwrap();
            if exists {
                assert_eq!(reader.open_db(Some("b")).unwrap(), b);
            }
            drop(reader);
            if commit {
                child.commit().unwrap();
                txn.commit().unwrap();
                assert_eq!(count(&env, "b", 6), 300);
            } else {
                child.abort();
                txn.put(a, b"more", &[1; 200], NONE).unwrap();
                txn.commit().unwrap();
                assert_eq!(count(&env, "a", 1), 301);
            }
        }
    }
}

/// A reader does not get the slot of a database whose drop can still be
/// undone. It is told that the table is full.
#[test]
fn a_reader_is_refused_a_held_slot() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 1);
    for (name, tag) in [("a", 1), ("b", 2)] {
        let mut txn = env.begin_rw_txn().unwrap();
        let db = txn.create_db(Some(name), CREATE).unwrap();
        fill(&mut txn, db, tag);
        txn.commit().unwrap();
        env.close_db(db);
    }
    let mut txn = env.begin_rw_txn().unwrap();
    let a = txn.open_db(Some("a")).unwrap();
    fill(&mut txn, a, 3);
    let mut child = txn.begin_nested_txn().unwrap();
    child.drop_db(a).unwrap();
    let reader = env.begin_ro_txn().unwrap();
    is(reader.open_db(Some("b")), MdbError::DbsFull);
    child.abort();
    txn.commit().unwrap();
    assert_eq!(count(&env, "a", 3), 300);
    // After the commit of a drop the slot is free.
    let mut txn = env.begin_rw_txn().unwrap();
    txn.drop_db(a).unwrap();
    txn.commit().unwrap();
    assert_eq!(count(&env, "b", 2), 300);
}

/// A writer drops a database and creates it again, and a reader has opened
/// it in between. The abort of the writer leaves the reader its handle.
#[test]
fn an_abort_leaves_the_handle_of_a_reader() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 4);
    let mut txn = env.begin_rw_txn().unwrap();
    let a = txn.create_db(Some("a"), CREATE).unwrap();
    txn.put(a, b"k", b"v", NONE).unwrap();
    txn.commit().unwrap();
    let mut txn = env.begin_rw_txn().unwrap();
    txn.drop_db(a).unwrap();
    let reader = env.begin_ro_txn().unwrap();
    let ra = reader.open_db(Some("a")).unwrap();
    txn.create_db(Some("a"), CREATE).unwrap();
    txn.abort();
    assert_eq!(reader.get(ra, b"k").unwrap(), Some(&b"v"[..]));
}

/// A cursor on a dropped database must not work on the database that gets
/// its slot. It panicked, or put items out of order.
#[test]
fn a_cursor_does_not_follow_its_slot_to_another_database() {
    let none = DatabaseFlags::empty();
    let kinds = [
        (none, none),
        (none, DatabaseFlags::DUP_SORT),
        (DatabaseFlags::DUP_SORT, none),
        (none, DatabaseFlags::REVERSE_KEY),
    ];
    for (old, new) in kinds {
        let dir = common::tempdir();
        let env = env(dir.path(), Format::V09, 4);
        let mut txn = env.begin_rw_txn().unwrap();
        let a = txn.create_db(Some("a"), CREATE | old).unwrap();
        txn.put(a, b"k", b"v", NONE).unwrap();
        let c = txn.open_cursor(a).unwrap();
        txn.drop_db(a).unwrap();
        let b = txn.create_db(Some("b"), CREATE | new).unwrap();
        assert_eq!(a, b);
        for i in 0..50u8 {
            txn.put(b, &[i], b"v", NONE).unwrap();
        }
        for op in [CursorOp::First, CursorOp::Next, CursorOp::GetCurrent] {
            is(txn.cursor_get(c, None, None, op), MdbError::BadDbi);
        }
        for flags in [NONE, WriteFlags::CURRENT] {
            is(txn.cursor_put(c, b"k", b"w", flags), MdbError::BadDbi);
        }
        is(txn.cursor_del(c, NONE), MdbError::BadDbi);
        is(txn.cursor_count(c), MdbError::BadDbi);
        is(txn.cursor_is_db(c), MdbError::BadDbi);
        txn.close_cursor(c);
        txn.commit().unwrap();
        assert_eq!(count_any(&env, "b"), 50);
    }
}

/// A database that is created again under the same name and with the same
/// flags keeps the cursors of the old one usable, as in C.
#[test]
fn a_cursor_works_on_the_same_database_created_again() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 4);
    let mut txn = env.begin_rw_txn().unwrap();
    let a = txn.create_db(Some("a"), CREATE).unwrap();
    let c = txn.open_cursor(a).unwrap();
    txn.drop_db(a).unwrap();
    let b = txn.create_db(Some("a"), CREATE).unwrap();
    assert_eq!(a, b);
    txn.cursor_put(c, b"k", b"v", NONE).unwrap();
    let first = txn.cursor_get(c, None, None, CursorOp::First).unwrap();
    assert_eq!(first, Some((&b"k"[..], &b"v"[..])));
}

fn count_any(env: &Environment, name: &str) -> usize {
    let txn = env.begin_ro_txn().unwrap();
    let db = txn.open_db(Some(name)).unwrap();
    txn.stat(db).unwrap().entries
}

fn code<T: std::fmt::Debug>(rc: &Result<T>) -> i32 {
    rc.as_ref().map_or_else(|e| e.to_err_code(), |_| 0)
}

/// A named database with [`fill`]ed contents, committed.
fn make(env: &Environment, name: &str, tag: u8) -> Dbi {
    let mut txn = env.begin_rw_txn().unwrap();
    let db = txn.create_db(Some(name), CREATE).unwrap();
    fill(&mut txn, db, tag);
    txn.commit().unwrap();
    db
}

/// A reader does not get a handle of a database that is not in its
/// snapshot, also while the writer that creates it has not committed. It got
/// one, and after the writer aborted the handle named another database.
#[test]
fn a_reader_gets_no_handle_of_an_uncommitted_database() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 8);
    let reader = env.begin_ro_txn().unwrap();
    let mut txn = env.begin_rw_txn().unwrap();
    txn.create_db(Some("a"), CREATE).unwrap();
    is(reader.open_db(Some("a")), MdbError::NotFound);
    txn.abort();
    drop(reader);

    // The writer replaces a database that the reader can still see. The
    // handle stands for the new one.
    let a = make(&env, "a", 1);
    let mut txn = env.begin_rw_txn().unwrap();
    txn.drop_db(a).unwrap();
    txn.create_db(Some("a"), CREATE).unwrap();
    let reader = env.begin_ro_txn().unwrap();
    is(reader.open_db(Some("a")), MdbError::BadDbi);
}

/// A reader of an old snapshot opens a database that was dropped since. The
/// name stays open. Creating the database must still create it.
#[test]
fn a_dropped_database_is_created_although_its_name_is_open() {
    for commit in [false, true] {
        let dir = common::tempdir();
        let env = env(dir.path(), Format::V09, 8);
        let a = make(&env, "a", 1);
        let reader = env.begin_ro_txn().unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        txn.drop_db(a).unwrap();
        txn.commit().unwrap();
        reader.open_db(Some("a")).unwrap();
        if commit {
            reader.commit().unwrap();
        } else {
            reader.abort();
        }
        is(env.open_db(Some("a")), MdbError::NotFound);
        make(&env, "a", 2);
        churn(&env);
        assert_eq!(count(&env, "a", 2), 300);

        // The same while the drop is not committed yet.
        let mut txn = env.begin_rw_txn().unwrap();
        let a = txn.open_db(Some("a")).unwrap();
        txn.drop_db(a).unwrap();
        env.open_db(Some("a")).unwrap();
        is(txn.open_db(Some("a")), MdbError::NotFound);
        let a = txn.create_db(Some("a"), CREATE).unwrap();
        fill(&mut txn, a, 3);
        txn.commit().unwrap();
        churn(&env);
        assert_eq!(count(&env, "a", 3), 300);
    }
}

/// Emptying the main DB of a 1.0 file is refused while another transaction
/// has a named database open, also in the slot of one that was dropped. The
/// pages of that database leaked.
#[test]
fn clearing_the_main_db_sees_every_open_handle() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V10, 8);
    let a = make(&env, "a", 1);
    let b = make(&env, "b", 2);
    env.close_db(b);
    let mut txn = env.begin_rw_txn().unwrap();
    txn.drop_db(a).unwrap();
    let b = env.open_db(Some("b")).unwrap();
    assert_eq!(a, b);
    is(txn.clear_db(Dbi::MAIN), MdbError::DbisBusy);
    env.close_db(b);
    txn.clear_db(Dbi::MAIN).unwrap();
    txn.commit().unwrap();
    let txn = env.begin_ro_txn().unwrap();
    assert_eq!(txn.stat(Dbi::MAIN).unwrap().entries, 0);
}

fn reverse(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    b.cmp(a)
}

/// A nested transaction drops a database, creates it again with an order of
/// its own, drops that too and aborts. The database of the parent keeps the
/// order it had.
#[test]
fn an_abort_drops_the_order_of_a_recreated_database() {
    for twice in [false, true] {
        let dir = common::tempdir();
        let env = env(dir.path(), Format::V09, 8);
        let a = make(&env, "a", 1);
        let mut txn = env.begin_rw_txn().unwrap();
        txn.put(a, &5u32.to_be_bytes(), &[1; 100], NONE).unwrap();
        let mut child = txn.begin_nested_txn().unwrap();
        child.drop_db(a).unwrap();
        let new = child.create_db(Some("a"), CREATE).unwrap();
        child.set_compare(new, Some(reverse)).unwrap();
        if twice {
            child.drop_db(new).unwrap();
        }
        child.abort();
        txn.commit().unwrap();
        let txn = env.begin_ro_txn().unwrap();
        for i in 0..300u32 {
            assert!(txn.get(a, &i.to_be_bytes()).unwrap().is_some(), "{i}");
        }
    }
}

/// A handle is closed and opened again by another transaction while a write
/// transaction has a cursor on the database. The changes that the cursor
/// makes are kept.
#[test]
fn a_cursor_write_after_a_reopen_is_kept() {
    for put in [false, true] {
        let dir = common::tempdir();
        let env = env(dir.path(), Format::V09, 8);
        let a = make(&env, "a", 1);
        let mut txn = env.begin_rw_txn().unwrap();
        let c = txn.open_cursor(a).unwrap();
        let key = 7u32.to_be_bytes();
        txn.cursor_get(c, Some(&key), None, CursorOp::SetKey)
            .unwrap();
        env.close_db(a);
        env.open_db(Some("a")).unwrap();
        assert_eq!(txn.open_db(Some("a")).unwrap(), a);
        if put {
            txn.cursor_put(c, b"new", &[1; 200], NONE).unwrap();
            assert!(txn.get(a, b"new").unwrap().is_some());
        } else {
            txn.cursor_del(c, NONE).unwrap();
            assert!(txn.get(a, &key).unwrap().is_none());
        }
        txn.commit().unwrap();
        churn(&env);
        assert_eq!(count(&env, "a", 1), if put { 301 } else { 299 });
    }
}

/// A cursor is on a page of a database that is then dropped through a handle
/// in another slot, and created again in the slot of the cursor. The cursor
/// is refused, because its page is gone.
#[test]
fn a_cursor_does_not_survive_a_drop_through_another_slot() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 8);
    let a = make(&env, "a", 1);
    let mut txn = env.begin_rw_txn().unwrap();
    let c = txn.open_cursor(a).unwrap();
    txn.cursor_get(c, None, None, CursorOp::First).unwrap();
    env.close_db(a);
    let mut child = txn.begin_nested_txn().unwrap();
    child.create_db(Some("b"), CREATE).unwrap();
    child.open_db(Some("a")).unwrap();
    child.abort();
    let other = txn.open_db(Some("a")).unwrap();
    assert_ne!(other, a);
    txn.drop_db(other).unwrap();
    let again = txn.create_db(Some("a"), CREATE).unwrap();
    if again == a {
        is(txn.cursor_del(c, NONE), MdbError::BadDbi);
        is(
            txn.cursor_get(c, None, None, CursorOp::Next),
            MdbError::BadDbi,
        );
    }
    fill(&mut txn, again, 2);
    txn.commit().unwrap();
    churn(&env);
    assert_eq!(count(&env, "a", 2), 300);
}

/// A nested transaction drops a database that its parent has not used yet,
/// and aborts. The handle stays usable.
#[test]
fn a_handle_that_the_parent_did_not_use_is_reopened() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 8);
    let a = make(&env, "a", 1);
    let mut txn = env.begin_rw_txn().unwrap();
    let mut child = txn.begin_nested_txn().unwrap();
    child.drop_db(a).unwrap();
    child.abort();
    assert!(txn.get(a, &1u32.to_be_bytes()).unwrap().is_some());
}

/// A nested transaction drops a database that its parent created again. A
/// reader of the old snapshot opens the name in another slot, and the nested
/// transaction aborts. Only one handle may name the database afterwards.
/// With two, a transaction that uses both loses changes.
#[test]
fn an_abort_leaves_one_handle_of_a_database() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 8);
    let old = make(&env, "a", 1);
    let mut txn = env.begin_rw_txn().unwrap();
    txn.drop_db(old).unwrap();
    let a = txn.create_db(Some("a"), CREATE).unwrap();
    fill(&mut txn, a, 2);
    let mut child = txn.begin_nested_txn().unwrap();
    child.drop_db(a).unwrap();
    let seen = env.open_db(Some("a"));
    child.abort();
    txn.commit().unwrap();

    let mut txn = env.begin_rw_txn().unwrap();
    txn.put(a, b"new", b"", NONE).unwrap();
    if let Ok(other) = seen {
        if other != a {
            let rc = txn.put(other, b"other", b"", NONE);
            assert!(rc.is_err(), "two handles name the database");
        }
    }
    txn.commit().unwrap();
    let txn = env.begin_ro_txn().unwrap();
    assert!(txn.get(a, b"new").unwrap().is_some());
}

/// A transaction drops a database through one handle while it has an old
/// view of it in another slot. An aborted nested transaction that opens the
/// old slot again must not bring the dropped database back.
#[test]
fn an_abort_does_not_revive_a_dropped_database() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V10, 8);
    let first = make(&env, "first", 1);
    let a = make(&env, "a", 1);
    let mut txn = env.begin_rw_txn().unwrap();
    txn.get(a, b"k").unwrap();
    env.close_db(a);
    env.close_db(first);
    // The lowest free slot is that of `first`.
    let other = txn.open_db(Some("a")).unwrap();
    assert_eq!(other, first);
    txn.drop_db(other).unwrap();
    txn.create_db(Some("b"), CREATE).unwrap();
    let child = txn.begin_nested_txn().unwrap();
    // A reader of the old snapshot opens the name in its old slot.
    let seen = env.open_db(Some("a"));
    child.abort();
    is(txn.open_db(Some("a")), MdbError::NotFound);
    if let Ok(h) = seen {
        assert!(txn.stat(h).is_err(), "the dropped database is back");
    }
    txn.commit().unwrap();
}

/// Threads open databases by name while another closes handles all the
/// time. A handle may turn out to be closed, but it never names another
/// database.
#[test]
fn a_handle_never_names_another_database() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 8);
    const NAMES: [&str; 5] = ["a", "b", "c", "d", "e"];
    for (i, name) in NAMES.iter().enumerate() {
        make(&env, name, i as u8);
    }
    let end = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let done = || std::time::Instant::now() > end;
    let fine = [
        0,
        MdbError::BadDbi.to_err_code(),
        MdbError::DbsFull.to_err_code(),
    ];
    std::thread::scope(|s| {
        for t in 0..2usize {
            let (env, done) = (&env, &done);
            s.spawn(move || {
                for i in t.. {
                    if done() {
                        return;
                    }
                    let _ = env.open_db(Some(NAMES[i % 5]));
                    for n in 2..8 {
                        env.close_db(Dbi::from_raw(n));
                    }
                }
            });
            s.spawn(move || {
                for i in t.. {
                    if done() {
                        return;
                    }
                    let tag = i % 5;
                    let txn = env.begin_ro_txn().unwrap();
                    let db = txn.open_db(Some(NAMES[tag]));
                    assert!(fine.contains(&code(&db)), "{db:?}");
                    let Ok(db) = db else { continue };
                    let got = txn.get(db, &1u32.to_be_bytes());
                    assert!(fine.contains(&code(&got)), "{got:?}");
                    if let Ok(got) = got {
                        assert_eq!(got.unwrap()[0], tag as u8);
                    }
                }
            });
        }
        s.spawn(|| {
            for i in 0.. {
                if done() {
                    return;
                }
                let tag = i % 5;
                let mut txn = env.begin_rw_txn().unwrap();
                let Ok(db) = txn.open_db(Some(NAMES[tag])) else {
                    continue;
                };
                let put = txn.put(db, &(i as u32 % 300).to_be_bytes(), &[tag as u8; 200], NONE);
                assert!(fine.contains(&code(&put)), "{put:?}");
                let rc = txn.commit();
                assert!(fine.contains(&code(&rc)), "{rc:?}");
            }
        });
    });
    for (i, name) in NAMES.iter().enumerate() {
        assert_eq!(count(&env, name, i as u8), 300);
    }
}

/// A nested transaction empties the main DB of a 1.0 file and aborts. That
/// drops every named database through handles that the program never had.
/// They must not be open afterwards.
#[test]
fn an_aborted_clear_of_the_main_db_opens_no_handles() {
    let dir = common::tempdir();
    {
        let env = env(dir.path(), Format::V10, 8);
        make(&env, "a", 1);
        make(&env, "b", 2);
    }
    let env = env(dir.path(), Format::V10, 2);
    let mut txn = env.begin_rw_txn().unwrap();
    let mut child = txn.begin_nested_txn().unwrap();
    child.clear_db(Dbi::MAIN).unwrap();
    child.abort();
    // Two slots: both must be free.
    txn.create_db(Some("y"), CREATE).unwrap();
    txn.create_db(Some("z"), CREATE).unwrap();
    txn.abort();
    assert_eq!(count(&env, "a", 1), 300);
    let mut txn = env.begin_rw_txn().unwrap();
    env.close_db(Dbi::from_raw(2));
    txn.clear_db(Dbi::MAIN).unwrap();
}

/// The drop of a database in a nested transaction is undone, while a reader
/// has opened the database again. The handle keeps its order, also if the
/// parent had not used it.
#[test]
fn an_undone_drop_keeps_the_order() {
    for parent_used_it in [false, true] {
        let dir = common::tempdir();
        let env = env(dir.path(), Format::V09, 8);
        let a = env.create_db(Some("a"), CREATE).unwrap();
        env.set_compare(a, Some(reverse)).unwrap();
        let key = |i: u32| i.to_be_bytes();
        let mut txn = env.begin_rw_txn().unwrap();
        for i in 0..20 {
            txn.put(a, &key(i), b"v", NONE).unwrap();
        }
        txn.commit().unwrap();

        let mut txn = env.begin_rw_txn().unwrap();
        if parent_used_it {
            txn.get(a, &key(0)).unwrap();
        }
        let mut child = txn.begin_nested_txn().unwrap();
        child.drop_db(a).unwrap();
        assert_eq!(env.open_db(Some("a")).unwrap(), a);
        child.abort();
        for i in 0..20 {
            assert!(txn.get(a, &key(i)).unwrap().is_some(), "key {i}");
            txn.put(a, &key(i), b"w", NONE).unwrap();
        }
        assert_eq!(txn.stat(a).unwrap().entries, 20);
        txn.commit().unwrap();
    }
}

/// The abort of a transaction that created a database leaves the handle
/// alone that a reader of an older snapshot opened for the same name.
#[test]
fn an_abort_leaves_the_reader_of_a_dropped_database() {
    for format in [Format::V09, Format::V10] {
        for nested in [false, true] {
            let dir = common::tempdir();
            let env = env(dir.path(), format, 8);
            let a = make(&env, "a", 1);
            let old = env.begin_ro_txn().unwrap();
            let mut txn = env.begin_rw_txn().unwrap();
            txn.drop_db(a).unwrap();
            let key = 1u32.to_be_bytes();
            let seen = if nested {
                let seen = old.open_db(Some("a")).unwrap();
                let mut child = txn.begin_nested_txn().unwrap();
                child.create_db(Some("a"), CREATE).unwrap();
                child.abort();
                seen
            } else {
                txn.commit().unwrap();
                let seen = old.open_db(Some("a")).unwrap();
                let mut txn = env.begin_rw_txn().unwrap();
                txn.create_db(Some("a"), CREATE).unwrap();
                txn.abort();
                seen
            };
            assert!(
                old.get(seen, &key).unwrap().is_some(),
                "{format:?} {nested}"
            );
        }
    }
}

/// A reader that begins right after a commit created a database can open it.
/// The commit publishes its snapshot before the handle.
#[test]
fn a_database_can_be_opened_right_after_its_commit() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 8);
    let stop = AtomicBool::new(false);
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                while !stop.load(Ordering::SeqCst) {
                    let txn = env.begin_ro_txn().unwrap();
                    let exists = txn.get(Dbi::MAIN, b"exists").unwrap() == Some(b"1");
                    let rc = txn.open_db(Some("x"));
                    // A newer commit dropped the database, and it may be
                    // created again just now. The open may fail then.
                    let newest = env.info().unwrap().last_txnid as u64 == txn.id();
                    if exists && newest {
                        rc.expect("the database is in the newest snapshot");
                    }
                }
            });
        }
        let end = std::time::Instant::now() + std::time::Duration::from_secs(3);
        while std::time::Instant::now() < end {
            let mut txn = env.begin_rw_txn().unwrap();
            txn.create_db(Some("x"), CREATE).unwrap();
            txn.put(Dbi::MAIN, b"exists", b"1", NONE).unwrap();
            txn.commit().unwrap();
            let mut txn = env.begin_rw_txn().unwrap();
            let x = txn.open_db(Some("x")).unwrap();
            txn.drop_db(x).unwrap();
            txn.put(Dbi::MAIN, b"exists", b"0", NONE).unwrap();
            txn.commit().unwrap();
        }
        stop.store(true, Ordering::SeqCst);
    });
}

/// A nested transaction drops a database, opens another one in its slot, and
/// drops that one too. The abort brings the first handle back.
#[test]
fn an_abort_after_two_drops_in_one_slot() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 1);
    let b = make(&env, "b", 2);
    env.close_db(b);
    let a = make(&env, "a", 1);
    let mut txn = env.begin_rw_txn().unwrap();
    let mut child = txn.begin_nested_txn().unwrap();
    child.drop_db(a).unwrap();
    let b = child.open_db(Some("b")).unwrap();
    child.drop_db(b).unwrap();
    child.abort();
    assert!(txn.get(a, &1u32.to_be_bytes()).unwrap().is_some());
}

/// The handle of an open read cursor is closed, and a database with another
/// order gets it. The cursor keeps its own order.
#[test]
fn a_read_cursor_keeps_the_order_of_its_database() {
    let dir = common::tempdir();
    let env = env(dir.path(), Format::V09, 8);
    let b = env
        .create_db(Some("b"), CREATE | DatabaseFlags::REVERSE_KEY)
        .unwrap();
    env.close_db(b);
    let a = make(&env, "a", 1);
    let txn = env.begin_ro_txn().unwrap();
    let mut cursor = txn.cursor(a).unwrap();
    env.close_db(a);
    assert_eq!(txn.open_db(Some("b")).unwrap(), a);
    for i in 0..300u32 {
        assert!(cursor.set(&i.to_be_bytes()).unwrap().is_some(), "key {i}");
    }
}

/// All keys of `db` in the order of the tree. Each of them must be found.
fn keys_in_order(env: &Environment, db: Dbi) -> String {
    let txn = env.begin_ro_txn().unwrap();
    let mut cursor = txn.cursor(db).unwrap();
    let mut keys = Vec::new();
    while let Some((k, _)) = cursor.next().unwrap() {
        assert!(txn.get(db, k).unwrap().is_some(), "{k:?} is not found");
        keys.push(String::from_utf8(k.to_vec()).unwrap());
    }
    keys.join(" ")
}

/// A nested transaction gives the main DB another order and aborts. The
/// parent goes on in the old order.
#[test]
fn an_aborted_order_of_the_main_db_is_undone() {
    for format in [Format::V09, Format::V10] {
        let dir = common::tempdir();
        let env = env(dir.path(), format, 8);
        let mut txn = env.begin_rw_txn().unwrap();
        for k in ["ab", "ba", "cz", "da"] {
            txn.put(Dbi::MAIN, k.as_bytes(), b"1", NONE).unwrap();
        }
        let mut child = txn.begin_nested_txn().unwrap();
        child.create_db(None, DatabaseFlags::REVERSE_KEY).unwrap();
        child.abort();
        for k in ["az", "bb", "zz", "ya"] {
            txn.put(Dbi::MAIN, k.as_bytes(), b"2", NONE).unwrap();
        }
        txn.commit().unwrap();
        assert_eq!(keys_in_order(&env, Dbi::MAIN), "ab az ba bb cz da ya zz");
    }
}

/// A nested transaction sets a comparison function and aborts. The function
/// stays, as in C, also if the nested transaction closed or dropped the
/// database. The parent uses it then, like every later transaction.
#[test]
fn an_order_set_in_an_aborted_child_reaches_the_parent() {
    for how in ["set", "set and drop", "close, open and set"] {
        let dir = common::tempdir();
        let env = env(dir.path(), Format::V09, 8);
        let a = env.create_db(Some("a"), CREATE).unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        txn.stat(a).unwrap();
        let mut child = txn.begin_nested_txn().unwrap();
        if how.starts_with("close") {
            env.close_db(a);
            assert_eq!(child.open_db(Some("a")).unwrap(), a);
        }
        child.set_compare(a, Some(reverse)).unwrap();
        child.put(a, b"x", b"1", NONE).unwrap();
        if how.ends_with("drop") {
            child.drop_db(a).unwrap();
        }
        child.abort();
        for k in ["b", "a", "d", "c"] {
            txn.put(a, k.as_bytes(), b"2", NONE).unwrap();
        }
        txn.commit().unwrap();
        assert_eq!(keys_in_order(&env, a), "d c b a", "{how}");
    }
}

/// A nested transaction opens a new database of its parent again, after the
/// handle was closed. The database still belongs to the top-level
/// transaction. The handle is not open for readers, and an abort closes it.
#[test]
fn a_child_reopens_a_new_database_of_an_ancestor() {
    for depth in 1..=2 {
        for commit in [false, true] {
            let dir = common::tempdir();
            let env = env(dir.path(), Format::V09, 1);
            let mut txn = env.begin_rw_txn().unwrap();
            let a = txn.create_db(Some("a"), CREATE).unwrap();
            txn.put(a, b"k", b"v", NONE).unwrap();
            env.close_db(a);
            let mut child = txn.begin_nested_txn().unwrap();
            if depth == 2 {
                let mut inner = child.begin_nested_txn().unwrap();
                assert_eq!(inner.create_db(Some("a"), CREATE).unwrap(), a);
                inner.commit().unwrap();
            } else {
                assert_eq!(child.create_db(Some("a"), CREATE).unwrap(), a);
            }
            if commit {
                child.commit().unwrap();
            } else {
                child.abort();
            }
            {
                let reader = env.begin_ro_txn().unwrap();
                assert!(reader.get(a, b"k").is_err());
            }
            txn.abort();
            // There is room for one handle, so that of "a" must be closed.
            let mut txn = env.begin_rw_txn().unwrap();
            let b = txn.create_db(Some("b"), CREATE);
            assert!(b.is_ok(), "{depth} {commit}: {b:?}");
        }
    }
}

/// A database is deleted while a reader with an older snapshot uses its
/// handle. A write transaction looks at the handle and aborts. The handle stays
/// open, and its number does not go to another database.
#[test]
fn an_abort_closes_no_handle_that_was_open_before() {
    for nested in [false, true] {
        let dir = common::tempdir();
        let env = Environment::builder().max_dbs(8).open(dir.path()).unwrap();
        let create = DatabaseFlags::CREATE;
        for name in ["x", "y"] {
            let db = env.create_db(Some(name), create).unwrap();
            let mut txn = env.begin_rw_txn().unwrap();
            txn.put(db, b"k", name.as_bytes(), WriteFlags::empty())
                .unwrap();
            txn.commit().unwrap();
            env.close_db(db);
        }
        let old = env.begin_ro_txn().unwrap();
        // The drop closes the handle of the writer. The reader opens its own,
        // as if another process had deleted the database.
        let mut txn = env.begin_rw_txn().unwrap();
        let x = txn.open_db(Some("x")).unwrap();
        txn.drop_db(x).unwrap();
        txn.commit().unwrap();
        let x = old.open_db(Some("x")).unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        if nested {
            let child = txn.begin_nested_txn().unwrap();
            assert!(child.get(x, b"k").is_err());
            child.abort();
        } else {
            assert!(txn.get(x, b"k").is_err());
        }
        txn.abort();
        assert_eq!(old.get(x, b"k").unwrap(), Some(&b"x"[..]), "{nested}");
        let txn = env.begin_ro_txn().unwrap();
        let y = txn.open_db(Some("y")).unwrap();
        assert_ne!(x, y);
        assert!(txn.get(x, b"k").is_err());
    }
}

/// A reader opens a database from a snapshot in which it has other flags than
/// now. Later transactions can still open and use the database.
#[test]
fn a_handle_of_an_old_reader_does_not_keep_its_flags() {
    for reader_ends in [false, true] {
        let dir = common::tempdir();
        let env = Environment::builder().max_dbs(8).open(dir.path()).unwrap();
        let create = DatabaseFlags::CREATE;
        let v = env.create_db(Some("v"), create).unwrap();
        let old = env.begin_ro_txn().unwrap();
        let mut txn = env.begin_rw_txn().unwrap();
        txn.drop_db(v).unwrap();
        let dup = create | DatabaseFlags::DUP_SORT;
        let v = txn.create_db(Some("v"), dup).unwrap();
        for data in [b"1", b"2"] {
            txn.put(v, b"k", data, WriteFlags::empty()).unwrap();
        }
        txn.commit().unwrap();
        env.close_db(v);
        let h = old.open_db(Some("v")).unwrap();
        assert_eq!(old.stat(h).unwrap().entries, 0);
        let old = (!reader_ends).then_some(old);

        let new = env.begin_ro_txn().unwrap();
        let v = new.open_db(Some("v")).unwrap();
        assert_eq!(new.stat(v).unwrap().entries, 2);
        assert_eq!(new.db_flags(v).unwrap(), DatabaseFlags::DUP_SORT);
        let mut txn = env.begin_rw_txn().unwrap();
        let v = txn.create_db(Some("v"), dup).unwrap();
        txn.put(v, b"k", b"3", WriteFlags::empty()).unwrap();
        assert_eq!(txn.stat(v).unwrap().entries, 3);
        txn.commit().unwrap();
        if let Some(old) = old {
            // The old reader goes on with what it has.
            assert_eq!(old.stat(h).unwrap().entries, 0);
            assert!(old.db_flags(h).unwrap().is_empty());
        }
    }
}
