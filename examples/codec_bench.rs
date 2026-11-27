use std::io::Write;
use std::path::Path;
use std::time::Instant;

use anyhow::Result;
use fjall::{Database, KeyspaceCreateOptions, PersistMode};

const WINDOW_LOG: u32 = 27;

struct CountWriter(u64);

impl Write for CountWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 += buf.len() as u64;
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn xorshift(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

const VOCAB: &[&str] = &[
    "the",
    "of",
    "and",
    "to",
    "in",
    "is",
    "was",
    "for",
    "that",
    "with",
    "on",
    "as",
    "by",
    "at",
    "from",
    "this",
    "his",
    "her",
    "which",
    "not",
    "are",
    "but",
    "have",
    "has",
    "had",
    "were",
    "been",
    "their",
    "its",
    "will",
    "would",
    "there",
    "what",
    "about",
    "when",
    "make",
    "like",
    "time",
    "just",
    "know",
    "take",
    "people",
    "year",
    "your",
    "good",
    "some",
    "could",
    "them",
    "other",
    "than",
    "then",
    "into",
    "look",
    "only",
    "come",
    "over",
    "think",
    "also",
    "back",
    "after",
    "work",
    "first",
    "well",
    "even",
    "want",
    "because",
    "these",
    "give",
    "most",
    "staff",
    "member",
    "schedule",
    "event",
    "training",
    "report",
    "meeting",
    "update",
    "policy",
    "review",
    "camp",
    "session",
    "summer",
    "team",
    "volunteer",
    "program",
    "director",
    "cabin",
    "activity",
    "waterfront",
    "medical",
    "arrival",
    "departure",
    "orientation",
    "form",
];

fn build_structured(dir: &Path) -> Result<u64> {
    let db = Database::builder(dir).open()?;
    let ks = db.keyspace("records", KeyspaceCreateOptions::default)?;
    let mut rng = 0x243f6a8885a308d3u64;
    let mut logical = 0u64;
    let mut value = Vec::with_capacity(160);
    for i in 0..1_200_000u64 {
        let mut key = Vec::with_capacity(24);
        key.extend_from_slice(b"user/");
        key.extend_from_slice(&i.to_be_bytes());

        value.clear();
        for _ in 0..2 {
            value.extend_from_slice(&xorshift(&mut rng).to_le_bytes());
        }
        value.extend_from_slice(&(1_720_000_000u64 + i * 37).to_le_bytes());
        value.extend_from_slice(&((xorshift(&mut rng) % 5) as u32).to_le_bytes());
        value.extend_from_slice(&((xorshift(&mut rng) % 1000) as u32).to_le_bytes());
        let first = VOCAB[(xorshift(&mut rng) % VOCAB.len() as u64) as usize];
        let last = VOCAB[(xorshift(&mut rng) % VOCAB.len() as u64) as usize];
        value.extend_from_slice(first.as_bytes());
        value.push(b' ');
        value.extend_from_slice(last.as_bytes());
        value.extend_from_slice(b" <");
        value.extend_from_slice(first.as_bytes());
        value.push(b'.');
        value.extend_from_slice(last.as_bytes());
        value.extend_from_slice(b"@example.org> role=");
        value.extend_from_slice(VOCAB[(xorshift(&mut rng) % 8) as usize].as_bytes());
        value.extend_from_slice(b" site=main region=us-east flags=0x0000");
        logical += (key.len() + value.len()) as u64;
        ks.insert(key, value.as_slice())?;
    }
    finalize(&db, &ks)?;
    Ok(logical)
}

fn build_text(dir: &Path) -> Result<u64> {
    let db = Database::builder(dir).open()?;
    let ks = db.keyspace("pages", KeyspaceCreateOptions::default)?;
    let mut rng = 0x13198a2e03707344u64;
    let mut logical = 0u64;
    let mut value = String::with_capacity(1300);
    for i in 0..150_000u64 {
        let mut key = Vec::with_capacity(24);
        key.extend_from_slice(b"page/");
        key.extend_from_slice(&i.to_be_bytes());

        value.clear();
        let mut sentence_len = 0;
        while value.len() < 1100 {
            let r = xorshift(&mut rng);
            let skew = ((r % 97) * ((r >> 32) % 97) / 97) as usize;
            value.push_str(VOCAB[skew % VOCAB.len()]);
            sentence_len += 1;
            if sentence_len >= 12 {
                value.push_str(". ");
                sentence_len = 0;
            } else {
                value.push(' ');
            }
        }
        logical += (key.len() + value.len()) as u64;
        ks.insert(key, value.as_bytes())?;
    }
    finalize(&db, &ks)?;
    Ok(logical)
}

fn finalize(db: &Database, ks: &fjall::Keyspace) -> Result<()> {
    db.persist(PersistMode::SyncAll)?;
    ks.rotate_memtable_and_wait()?;
    ks.major_compact()?;
    Ok(())
}

fn directory_size(dir: &Path) -> u64 {
    let mut total = 0u64;
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_dir() {
            total += directory_size(&entry.path());
        } else if file_type.is_file() {
            total += entry.metadata().map(|m| m.len()).unwrap_or(0);
        }
    }
    total
}

fn breakdown(dir: &Path, depth: usize) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let path = entry.path();
        if file_type.is_dir() {
            println!(
                "{:indent$}{}/ {:.1} MiB",
                "",
                entry.file_name().to_string_lossy(),
                directory_size(&path) as f64 / 1048576.0,
                indent = depth * 2
            );
            if depth < 3 {
                breakdown(&path, depth + 1);
            }
        } else if entry.metadata().map(|m| m.len()).unwrap_or(0) > 1048576 {
            println!(
                "{:indent$}{} {:.1} MiB",
                "",
                entry.file_name().to_string_lossy(),
                entry.metadata().map(|m| m.len()).unwrap_or(0) as f64 / 1048576.0,
                indent = depth * 2
            );
        }
    }
}

fn pack_store(dir: &Path) -> Result<(u64, f64)> {
    let start = Instant::now();
    let mut archive = tar::Builder::new(CountWriter(0));
    archive.append_dir_all(".", dir)?;
    let writer = archive.into_inner()?;
    Ok((writer.0, start.elapsed().as_secs_f64()))
}

fn pack_zstd(dir: &Path, level: i32) -> Result<(u64, f64)> {
    let start = Instant::now();
    let mut encoder = zstd::stream::write::Encoder::new(CountWriter(0), level)?;
    encoder.long_distance_matching(true)?;
    encoder.window_log(WINDOW_LOG)?;
    let mut archive = tar::Builder::new(encoder);
    archive.append_dir_all(".", dir)?;
    let writer = archive.into_inner()?.finish()?;
    Ok((writer.0, start.elapsed().as_secs_f64()))
}

fn run(label: &str, build: impl Fn(&Path) -> Result<u64>) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let logical = build(dir.path())?;
    for entry in std::fs::read_dir(dir.path())?.flatten() {
        if entry.path().extension().is_some_and(|e| e == "jnl") {
            std::fs::remove_file(entry.path())?;
        }
    }
    let staged = directory_size(dir.path());
    println!("\n== {label} ==");
    println!(
        "logical {:.1} MiB, staged (lz4) {:.1} MiB, lz4 ratio {:.2}x",
        logical as f64 / 1048576.0,
        staged as f64 / 1048576.0,
        logical as f64 / staged as f64
    );

    breakdown(dir.path(), 0);
    if std::env::var_os("PROBE").is_some() {
        return Ok(());
    }

    let (store_bytes, store_secs) = pack_store(dir.path())?;
    println!(
        "{:<10} {:>9.1} MiB  {:>7.2}s  {:>7.1} MiB/s  vs-store {:>6}",
        "tar-store",
        store_bytes as f64 / 1048576.0,
        store_secs,
        staged as f64 / 1048576.0 / store_secs,
        "-"
    );

    for level in [1, 3, 6, 10, 14, 17] {
        let (bytes, secs) = pack_zstd(dir.path(), level)?;
        println!(
            "{:<10} {:>9.1} MiB  {:>7.2}s  {:>7.1} MiB/s  vs-store {:>5.1}%",
            format!("zstd-{level}"),
            bytes as f64 / 1048576.0,
            secs,
            staged as f64 / 1048576.0 / secs,
            100.0 * (1.0 - bytes as f64 / store_bytes as f64)
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    run("structured records (~150 B values)", build_structured)?;
    run("text (~1.1 KiB values)", build_text)?;
    Ok(())
}
