//! Reproduction of the aperio "memory keeps growing during many small
//! inserts/updates" report, run against `SearchSpace`.
//!
//! Usage:
//!   cargo run --release --example search_bench --features search -- <books.csv> [passes]
//!
//! Each row becomes one document; each document is indexed in its own committed
//! transaction (i.e. many small writes). With `passes > 1` every document is
//! re-indexed each pass, exercising the update path. Sample the process RSS
//! externally while it runs to watch memory behaviour.

use std::time::Instant;

use fjall::PersistMode;
use fjall_expanded::{ManagedDatabaseConfig, SearchSpace, SpaceOptions, open_managed_database};

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let csv_path = args.next().expect("usage: search_bench <books.csv> [passes]");
    let passes: usize = args.next().map(|s| s.parse().expect("passes must be a number")).unwrap_or(20);
    let memtable_mb: u64 = args.next().map(|s| s.parse().expect("memtable_mb must be a number")).unwrap_or(8);

    println!("preparing to load documents...");
    std::thread::sleep(std::time::Duration::from_secs(5));
    let docs = load_books(&csv_path)?;
    println!("loaded documents...");
    std::thread::sleep(std::time::Duration::from_secs(5));

    println!("loaded {} documents from {csv_path}; memtable {memtable_mb}MB", docs.len());

    let dir = tempfile::tempdir()?;
    let config = ManagedDatabaseConfig::new(dir.path()).cache_size(16 * 1024 * 1024);
    let database = open_managed_database(config, |init| {
        let mut group = init.group("search");
        SearchSpace::open(&mut group, SpaceOptions::default().max_memtable_size(memtable_mb * 1024 * 1024))
    })?;
    let space = database.state();

    let mut total_commits: u64 = 0;
    let started = Instant::now();

    for pass in 1..=passes {
        let pass_started = Instant::now();
        for (id, content) in &docs {
            let mut tx = database.write_tx()?.durability(Some(PersistMode::Buffer));
            space.index_document(&mut tx, id, content)?;
            tx.commit()?.ok();
            total_commits += 1;
        }
        database.persist(PersistMode::Buffer)?;
        println!(
            "pass {pass}/{passes}: {} commits total, pass took {:.2}s, elapsed {:.2}s",
            total_commits,
            pass_started.elapsed().as_secs_f64(),
            started.elapsed().as_secs_f64(),
        );
    }

    let read = database.read_tx();
    let hits = space.search(&read, "harry potter")?;
    println!("done: {total_commits} commits; sample query 'harry potter' -> {} hits", hits.len());

    std::thread::sleep(std::time::Duration::from_secs(15));

    Ok(())
}

fn load_books(path: &str) -> anyhow::Result<Vec<([u8; 16], String)>> {
    let raw = std::fs::read_to_string(path)?;
    let mut docs = Vec::new();
    let mut row: u64 = 0;

    for line in raw.lines().skip(1) {
        let columns = parse_csv_line(line);
        if columns.len() < 12 {
            continue;
        }
        row += 1;

        let title = &columns[1];
        let authors = &columns[2];
        let publisher = &columns[11];
        let content = format!("{title} {authors} {publisher}");

        let mut id = [0u8; 16];
        id[8..].copy_from_slice(&row.to_be_bytes());
        docs.push((id, content));
    }

    Ok(docs)
}

fn parse_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;

    for ch in line.chars() {
        match ch {
            '"' => in_quotes = !in_quotes,
            ',' if !in_quotes => fields.push(std::mem::take(&mut current)),
            _ => current.push(ch),
        }
    }
    fields.push(current);
    fields
}
