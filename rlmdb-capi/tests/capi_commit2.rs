//! Runs `tests/c/capi_commit2.c`: `mdb_txn_commit2` and its flags
//! `MDB_TXN_KEEP` and `MDB_TXN_PREPARE`.
//!
//! The program runs against four libraries, with and without a lock file.
//! All must report no failures:
//!
//! * C LMDB 0.9 and 1.0, the oracles.
//! * The Rust libraries of both formats: `librlmdb` for 0.9, the LMDB 1.0
//!   stub for 1.0.
//!
//! `capi_txn_threads.rs` has the case of a commit on another thread.

mod common;

use std::process::Command;

use common::*;

fn run_capi_commit2(lib: Lib, mode: Option<&str>) {
    let b = builder();
    let exe = b.test_program("capi_commit2", lib);
    let scratch = b.scratch(&format!(
        "commit2-{}-{}",
        lib.name(),
        mode.unwrap_or("lock")
    ));
    let out = Command::new(&exe)
        .arg(&scratch)
        .args(mode)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    eprintln!("--- capi_commit2 ({lib:?}, {mode:?}) ---\n{stdout}{stderr}");
    assert!(
        out.status.success() && stderr.is_empty(),
        "capi_commit2 against the {lib:?} library ({mode:?}) failed ({})",
        out.status
    );
    assert!(stdout.trim_end().ends_with(" 0 failures"), "{stdout}");
}

const LIBS: [Lib; 4] = [Lib::C, Lib::Rust, Lib::C10, Lib::Rust10];

#[test]
fn commit_flags_work_as_in_c() {
    for lib in LIBS {
        run_capi_commit2(lib, None);
    }
}

#[test]
fn commit_flags_work_as_in_c_without_a_lock_file() {
    for lib in LIBS {
        run_capi_commit2(lib, Some("nolock"));
    }
}
