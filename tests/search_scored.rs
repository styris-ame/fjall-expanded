//! Scoring/exclusion semantics of `SearchSpace::search`.
//!
//!   cargo test -p fjall_expanded --features search --test search_scored

#![cfg(feature = "search")]

use fjall::PersistMode;
use fjall_expanded::{ManagedDatabase, ManagedDatabaseConfig, SearchSpace, SpaceOptions, open_managed_database};

fn id(n: u64) -> [u8; 16] {
    let mut bytes = [0u8; 16];
    bytes[8..].copy_from_slice(&n.to_be_bytes());
    bytes
}

fn fixture() -> (tempfile::TempDir, ManagedDatabase<SearchSpace<[u8; 16]>>) {
    let dir = tempfile::tempdir().unwrap();
    let config = ManagedDatabaseConfig::new(dir.path());
    let database = open_managed_database(config, |init| {
        let mut group = init.group("search");
        SearchSpace::<[u8; 16]>::open(&mut group, SpaceOptions::default())
    })
    .unwrap();
    let space = database.state();

    let docs = [(id(1), "apple banana"), (id(2), "apple"), (id(3), "banana cherry"), (id(4), "cherry")];
    for (doc_id, content) in docs {
        let mut tx = database.write_tx().unwrap().durability(Some(PersistMode::Buffer));
        space.index_document(&mut tx, doc_id, content).unwrap();
        tx.commit().unwrap().ok();
    }

    (dir, database)
}

fn search(database: &ManagedDatabase<SearchSpace<[u8; 16]>>, query: &str) -> Vec<[u8; 16]> {
    let read = database.read_tx();
    database.state().search(&read, query).unwrap().into_iter().map(|k| k.get()).collect()
}

#[test]
fn bare_words_are_required_and_anded() {
    let (_dir, database) = fixture();
    // "apple"->{1,2}, "banana"->{1,3}: only doc 1 contains both, so AND leaves it
    // alone. Docs that have just one of the words no longer appear.
    assert_eq!(search(&database, "apple banana"), vec![id(1)]);
}

#[test]
fn quoted_phrase_requires_all_words() {
    let (_dir, database) = fixture();
    // Only doc 1 contains both words; doc 2 has just "apple".
    assert_eq!(search(&database, "\"apple banana\""), vec![id(1)]);
}

#[test]
fn optional_does_not_widen_the_required_set() {
    let (_dir, database) = fixture();
    // Required "apple"->{1,2} is the candidate set; optional "cherry"->{3,4} adds
    // nobody new, so docs 3 and 4 stay out. Order is by id (no candidate is boosted).
    assert_eq!(search(&database, "apple ?cherry"), vec![id(1), id(2)]);
}

#[test]
fn optional_match_boosts_rank() {
    let (_dir, database) = fixture();
    // Required "banana"->{1,3} is the candidate set; optional "cherry"->{3,4}
    // boosts doc 3 only, lifting it above doc 1 despite the higher id.
    assert_eq!(search(&database, "banana ?cherry"), vec![id(3), id(1)]);
}

#[test]
fn only_optionals_behave_as_or() {
    let (_dir, database) = fixture();
    // No required clause: "apple"->{1,2} OR "banana"->{1,3}. Doc 1 matches both
    // (coverage 2) and leads. Docs 2 and 3 each match one word at coverage 1, so the
    // relevance breaks the tie: "banana"(6) scores above "apple"(5), putting 3 ahead of 2.
    assert_eq!(search(&database, "?apple ?banana"), vec![id(1), id(3), id(2)]);
}

#[test]
fn only_optionals_require_a_match() {
    let (_dir, database) = fixture();
    // An optional-only query with nothing matching selects no document.
    assert!(search(&database, "?zucchini").is_empty());
}

#[test]
fn negative_clause_excludes_matches() {
    let (_dir, database) = fixture();
    // "apple"->{1,2} minus "banana"->{1,3} leaves only doc 2.
    assert_eq!(search(&database, "apple -banana"), vec![id(2)]);
}

#[test]
fn only_negatives_yields_nothing() {
    let (_dir, database) = fixture();
    assert!(search(&database, "-apple").is_empty());
}

fn tf_fixture() -> (tempfile::TempDir, ManagedDatabase<SearchSpace<[u8; 16]>>) {
    let dir = tempfile::tempdir().unwrap();
    let config = ManagedDatabaseConfig::new(dir.path());
    let database = open_managed_database(config, |init| {
        let mut group = init.group("search");
        SearchSpace::<[u8; 16]>::open(&mut group, SpaceOptions::default())
    })
    .unwrap();
    let space = database.state();

    let docs = [(id(1), "alpha alpha alpha"), (id(2), "alpha alpha"), (id(3), "alpha")];
    for (doc_id, content) in docs {
        let mut tx = database.write_tx().unwrap().durability(Some(PersistMode::Buffer));
        space.index_document(&mut tx, doc_id, content).unwrap();
        tx.commit().unwrap().ok();
    }

    (dir, database)
}

#[test]
fn term_frequency_orders_equal_score_matches() {
    let (_dir, database) = tf_fixture();
    // All three docs match "alpha" with the same clause score, so the denser page
    // (three occurrences) leads and the sparsest trails despite the lower id.
    assert_eq!(search(&database, "alpha"), vec![id(1), id(2), id(3)]);
}

#[test]
fn term_frequency_survives_reindex() {
    let (_dir, database) = tf_fixture();
    let space = database.state();
    // Shrink doc 1 to a single occurrence; it must now fall behind doc 2.
    let mut tx = database.write_tx().unwrap().durability(Some(PersistMode::Buffer));
    space.index_document(&mut tx, id(1), "alpha").unwrap();
    tx.commit().unwrap().ok();
    assert_eq!(search(&database, "alpha"), vec![id(2), id(1), id(3)]);
}

#[test]
fn coverage_outranks_raw_frequency() {
    let dir = tempfile::tempdir().unwrap();
    let config = ManagedDatabaseConfig::new(dir.path());
    let database = open_managed_database(config, |init| {
        let mut group = init.group("search");
        SearchSpace::<[u8; 16]>::open(&mut group, SpaceOptions::default())
    })
    .unwrap();
    let space = database.state();

    let dense = vec!["pickle"; 100].join(" ");
    let docs = [(id(1), "the pickle"), (id(2), dense.as_str())];
    for (doc_id, content) in docs {
        let mut tx = database.write_tx().unwrap().durability(Some(PersistMode::Buffer));
        space.index_document(&mut tx, doc_id, content).unwrap();
        tx.commit().unwrap().ok();
    }

    // Doc 1 matches the optional "the" as well as the required "pickle" (coverage
    // 1); doc 2 has "pickle" 100 times but no "the" (coverage 0). Coverage wins
    // outright, so the frequency-heavy doc 2 still ranks last.
    assert_eq!(search(&database, "pickle ?the"), vec![id(1), id(2)]);
}

#[test]
fn longer_matched_word_outranks_shorter_at_equal_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let config = ManagedDatabaseConfig::new(dir.path());
    let database = open_managed_database(config, |init| {
        let mut group = init.group("search");
        SearchSpace::<[u8; 16]>::open(&mut group, SpaceOptions::default())
    })
    .unwrap();
    let space = database.state();

    // Doc 2's matched word "elephant"(8) is longer than doc 1's "cat"(3); at equal
    // coverage the longer word's higher relevance lifts doc 2 above the lower id.
    for (doc, content) in [(id(1), "cat"), (id(2), "elephant")] {
        let mut tx = database.write_tx().unwrap().durability(Some(PersistMode::Buffer));
        space.index_document(&mut tx, doc, content).unwrap();
        tx.commit().unwrap().ok();
    }
    assert_eq!(search(&database, "?cat ?elephant"), vec![id(2), id(1)]);
}

#[test]
fn term_frequency_sums_across_query_terms() {
    let (_dir, database) = tf_fixture();
    let space = database.state();
    // Both docs satisfy the two required clauses (equal clause score) and hold
    // alpha immediately before beta (equal proximity), so the ranking falls to the
    // summed frequency of all query terms: the doc with more alpha+beta occurrences
    // wins regardless of id. Doc 3 lacks beta.
    for (doc, content) in [(id(1), "alpha beta"), (id(2), "alpha beta alpha beta")] {
        let mut tx = database.write_tx().unwrap().durability(Some(PersistMode::Buffer));
        space.index_document(&mut tx, doc, content).unwrap();
        tx.commit().unwrap().ok();
    }
    assert_eq!(search(&database, "alpha beta"), vec![id(2), id(1)]);
}

#[test]
fn in_order_proximity_outranks_reversed_and_scattered() {
    let dir = tempfile::tempdir().unwrap();
    let config = ManagedDatabaseConfig::new(dir.path());
    let database = open_managed_database(config, |init| {
        let mut group = init.group("search");
        SearchSpace::<[u8; 16]>::open(&mut group, SpaceOptions::default())
    })
    .unwrap();
    let space = database.state();

    // All three match both query words with equal coverage, length, and frequency;
    // only in-order adjacency separates them. Doc 1 has the words adjacent and in
    // order, doc 3 has one token between them, doc 2 has them reversed (no in-order
    // pair, so no bonus).
    for (doc, content) in [(id(1), "mckinley swab"), (id(2), "swab mckinley"), (id(3), "mckinley random swab")] {
        let mut tx = database.write_tx().unwrap().durability(Some(PersistMode::Buffer));
        space.index_document(&mut tx, doc, content).unwrap();
        tx.commit().unwrap().ok();
    }
    assert_eq!(search(&database, "mckinley swab"), vec![id(1), id(3), id(2)]);
}

#[test]
fn matching_another_word_outweighs_a_proximity_bonus() {
    let dir = tempfile::tempdir().unwrap();
    let config = ManagedDatabaseConfig::new(dir.path());
    let database = open_managed_database(config, |init| {
        let mut group = init.group("search");
        SearchSpace::<[u8; 16]>::open(&mut group, SpaceOptions::default())
    })
    .unwrap();
    let space = database.state();

    // Doc 1 has two query words adjacent and in order (a proximity bonus); doc 2
    // matches a third query word too, out of order and with no adjacency. Matching
    // more of the requested words outweighs the other's tight proximity, so the
    // proximity bonus refines ties rather than overriding word matches.
    for (doc, content) in [(id(1), "alpha beta"), (id(2), "gamma beta alpha")] {
        let mut tx = database.write_tx().unwrap().durability(Some(PersistMode::Buffer));
        space.index_document(&mut tx, doc, content).unwrap();
        tx.commit().unwrap().ok();
    }
    assert_eq!(search(&database, "?alpha ?beta ?gamma"), vec![id(2), id(1)]);
}
