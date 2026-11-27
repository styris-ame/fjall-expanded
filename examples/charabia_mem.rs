//! Isolates charabia's resident-memory contribution, with no fjall in the
//! picture. charabia loads its segmentation dictionaries (lindera unidic +
//! ko-dic, jieba) lazily into process-global statics on first use of the
//! relevant script, so we sample process RSS before any tokenization and after
//! each script family to attribute the cost precisely.
//!
//!   cargo run --release --example charabia_mem --features search

use fjall_expanded::tokenize;

fn main() {
    let r0 = rss_mb();
    report("baseline (charabia linked, no tokenize yet)", r0, r0);

    // Latin only — this is all the book-metadata corpus ever triggers.
    let _ = tokenize("The quick brown fox jumps over the lazy dog", 3);
    let r_latin1 = rss_mb();
    report("after first Latin tokenize", r0, r_latin1);

    for _ in 0..50_000 {
        let _ = tokenize("Harry Potter and the Philosophers Stone J K Rowling Bloomsbury", 3);
    }
    let r_latin_heavy = rss_mb();
    report("after 50k Latin tokenizes", r0, r_latin_heavy);

    // Chinese / Japanese — triggers jieba + lindera unidic.
    let _ = tokenize("我能吞下玻璃而不伤身体 これは日本語のテキストです 東京", 1);
    for _ in 0..10_000 {
        let _ = tokenize("我能吞下玻璃而不伤身体 これは日本語のテキストです 東京", 1);
    }
    let r_cjk = rss_mb();
    report("after Chinese/Japanese tokenize", r0, r_cjk);

    // Korean — triggers lindera ko-dic.
    let _ = tokenize("나는 유리를 먹을 수 있어요 그래도 아프지 않아요 서울", 1);
    for _ in 0..10_000 {
        let _ = tokenize("나는 유리를 먹을 수 있어요 그래도 아프지 않아요 서울", 1);
    }
    let r_korean = rss_mb();
    report("after Korean tokenize", r0, r_korean);

    println!();
    println!("charabia contribution (Latin-only, as used by book search): {:.1} MB", r_latin_heavy - r0);
    println!("charabia contribution (all scripts loaded):                 {:.1} MB", r_korean - r0);
}

fn report(label: &str, base: f64, now: f64) {
    println!("{label:<46} RSS {now:7.1} MB  (+{:.1} MB)", now - base);
}

fn rss_mb() -> f64 {
    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }
    unsafe extern "system" {
        fn GetCurrentProcess() -> isize;
        fn K32GetProcessMemoryInfo(process: isize, counters: *mut ProcessMemoryCounters, cb: u32) -> i32;
    }
    unsafe {
        let mut c: ProcessMemoryCounters = std::mem::zeroed();
        c.cb = std::mem::size_of::<ProcessMemoryCounters>() as u32;
        let ok = K32GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb);
        assert!(ok != 0, "K32GetProcessMemoryInfo failed");
        c.working_set_size as f64 / (1024.0 * 1024.0)
    }
}
