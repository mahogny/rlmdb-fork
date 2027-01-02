//! The operations of `mb.c` through the Rust API. Arguments: file reps op.
use rlmdb::*;
use std::{hint::black_box, time::Instant};
const N: u32 = 200_000;
const S: u32 = 5000;
fn run(path: &str, m: &str, perm: &[u32]) -> f64 {
    let _ = std::fs::remove_file(path);
    let fl = match m {
        "dup_put" | "next_dup" => DatabaseFlags::DUP_SORT,
        "dupfix_append" => DatabaseFlags::DUP_SORT | DatabaseFlags::DUP_FIXED,
        _ => DatabaseFlags::empty(),
    };
    let e = Environment::builder().map_size(1 << 29).flags(EnvironmentFlags::NO_SUB_DIR | EnvironmentFlags::NO_SYNC).open(path).unwrap();
    let mut t = e.begin_rw_txn().unwrap();
    let d = t.create_db(None, fl).unwrap();
    t.commit().unwrap();
    let mut t = e.begin_rw_txn().unwrap();
    let read = matches!(m, "get" | "next" | "next_dup");
    let dup = m.contains("dup");
    let wf = match m {
        "append" => WriteFlags::APPEND,
        "dupfix_append" => WriteFlags::APPEND_DUP,
        _ => WriteFlags::empty(),
    };
    let n = if read && !dup { S } else { N };
    let s = Instant::now();
    for i in 0..n {
        let mut v = [0u8; 16];
        v[..4].copy_from_slice(&i.to_be_bytes());
        let k = if dup { i / 50 } else if m == "rand_put" { perm[i as usize] } else { i };
        t.put(d, &k.to_be_bytes(), if dup { &v[..4] } else { &v }, wf).unwrap();
    }
    let w = s.elapsed().as_nanos() as f64 / f64::from(n);
    t.commit().unwrap();
    if !read {
        return w;
    }
    let t = e.begin_ro_txn().unwrap();
    let mut c = t.cursor(d).unwrap();
    let mut sum = 0u32;
    let s = Instant::now();
    for &p in perm {
        if m == "get" {
            sum += u32::from(t.get(d, &(p % S).to_be_bytes()).unwrap().unwrap()[0]);
        } else {
            let kv = match c.next().unwrap() { Some(kv) => kv, None => c.first().unwrap().unwrap() };
            sum += u32::from(kv.1[0]);
        }
    }
    let r = s.elapsed().as_nanos() as f64 / f64::from(N);
    black_box(sum);
    r
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let mut perm: Vec<u32> = (0..N).collect();
    let mut x = 7u32;
    for i in (1..N as usize).rev() {
        x = x.wrapping_mul(1103515245).wrapping_add(12345);
        perm.swap(i, (x >> 8) as usize % (i + 1));
    }
    for m in ["append", "sorted_put", "rand_put", "dup_put", "dupfix_append", "get", "next", "next_dup"] {
        if a.get(3).is_some_and(|o| o != m) { continue; }
        let best = (0..a[2].parse::<u32>().unwrap()).map(|_| run(&a[1], m, &perm)).fold(f64::MAX, f64::min);
        println!("{m} {best:.1}");
    }
    let _ = std::fs::remove_file(&a[1]);
    let _ = std::fs::remove_file(format!("{}-lock", a[1]));
}
