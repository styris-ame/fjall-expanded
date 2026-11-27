use std::collections::HashSet;
use std::marker::PhantomData;
use std::mem::DropGuard;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use anyhow::{Result, anyhow};
use fjall::{Conflict, OptimisticTxDatabase, OptimisticTxKeyspace, OptimisticWriteTx, OwnedWriteBatch, Slice};
use log::{error, info, warn};
use migrateable::{MigrateDataKind, Migrateable, Type};

use crate::SchemaMapSpace;
use crate::key_slice::ToKeySlice;
use crate::managed_database::{Gate, GateEntry, SpaceGroup, SpaceOptions, Work};
use crate::schema_map_space::{SpaceSchema, ValidatedSchema};
use crate::{BlobOptions, IterExtensions, KeySource, OverseerKey, Readable};

/// Placeholder schema value for the manifests keyspace. Manifests and chunks are
/// opaque internal formats that never migrate; this exists only to register the
/// space with the schema map for type-hash and data-kind conflict detection,
/// mirroring [`VersionedSearchSpace`](crate::VersionedSearchSpace).
/// [`HeldBlobSpace`](crate::HeldBlobSpace) uses it the same way for its holder index.
#[derive(Migrateable)]
pub(crate) enum LargeBlobValue {
    V1(Type<Slice>),
}

const MANIFEST_FORMAT: u8 = 1;
const MANIFEST_LEN: usize = 29;

/// Locator for a blob's chunk run: chunks live under `blob_id ++ index` keys,
/// independent of the user key, so a blob can be staged before its key is known
/// (e.g. while a content hash is still being computed from the stream).
#[derive(Clone, Copy)]
pub(crate) struct BlobManifest {
    pub(crate) blob_id: [u8; 16],
    pub(crate) total_len: u64,
    pub(crate) chunk_size: u32,
}

impl BlobManifest {
    pub(crate) fn chunk_count(&self) -> u32 {
        if self.chunk_size == 0 {
            return 0;
        }
        #[expect(clippy::cast_possible_truncation, reason = "chunk count fits u32 for any u64 length with chunk_size >= 1KiB")]
        {
            self.total_len.div_ceil(u64::from(self.chunk_size)) as u32
        }
    }

    fn encode(&self) -> [u8; MANIFEST_LEN] {
        let mut buffer = [0u8; MANIFEST_LEN];
        buffer[0] = MANIFEST_FORMAT;
        buffer[1..17].copy_from_slice(&self.blob_id);
        buffer[17..25].copy_from_slice(&self.total_len.to_be_bytes());
        buffer[25..29].copy_from_slice(&self.chunk_size.to_be_bytes());
        buffer
    }

    pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
        if raw.len() != MANIFEST_LEN || raw[0] != MANIFEST_FORMAT {
            return Err(anyhow!(
                "Invalid large blob manifest ({} bytes, format {})",
                raw.len(),
                raw.first().copied().unwrap_or(0)
            ));
        }
        Ok(Self {
            blob_id: raw[1..17].try_into().expect("slice length checked"),
            total_len: u64::from_be_bytes(raw[17..25].try_into().expect("slice length checked")),
            chunk_size: u32::from_be_bytes(raw[25..29].try_into().expect("slice length checked")),
        })
    }
}

fn chunk_key(blob_id: &[u8; 16], index: u32) -> [u8; 20] {
    let mut key = [0u8; 20];
    key[..16].copy_from_slice(blob_id);
    key[16..].copy_from_slice(&index.to_be_bytes());
    key
}

/// The keyspace handles a staged blob needs for cleanup, shared by the writer,
/// [`StagedBlob`] and the space itself. One is created per opened space, so its
/// address identifies that space instance.
struct BlobStorage {
    chunks: OptimisticTxKeyspace,
    staging: OptimisticTxKeyspace,
    database: OptimisticTxDatabase,
    gate: Arc<Gate>,
}

impl BlobStorage {
    /// Deletes every staged chunk of `blob_id` plus its staging marker. Scans by
    /// prefix rather than trusting a count so it also covers partial writes.
    fn discard_staged(&self, blob_id: &[u8; 16]) -> Result<usize> {
        let mut batch = OwnedWriteBatch::with_capacity(self.database.inner().clone(), 8);
        let mut removed = 0;

        {
            let snapshot = self.database.read_tx();
            for guard in fjall::Readable::prefix(&snapshot, &self.chunks, blob_id) {
                batch.remove(self.chunks.inner(), guard.key()?);
                removed += 1;
            }
        }

        batch.remove(self.staging.inner(), *blob_id);
        batch.commit()?;
        Ok(removed)
    }
}

/// Chunked storage for values too large to move through fjall in one piece,
/// keyed by a migratable `K` like [`VersionedStoreSpace`](crate::VersionedStoreSpace);
/// versioning applies only to the key, values are opaque bytes.
///
/// A blob is split into fixed-size chunks living in their own kv-separated
/// keyspace, so writes stream through a bounded buffer (one journal entry and
/// one memtable insert per chunk) and reads stream back chunk by chunk. Each
/// chunk read is an independent point read: no snapshot is held across chunks,
/// so a slow reader pins neither sealed memtables nor old tree versions, and the
/// block cache can evict already-served chunks. That is safe because a staged
/// blob's chunks are immutable: they are only ever deleted, never rewritten, and
/// a delete during a read surfaces as an error from the reader.
///
/// Writes are staged out-of-band under a random blob id, tracked by a staging
/// marker, and become visible atomically when [`commit`](Self::commit) runs in a
/// caller transaction, which removes the marker. So a marker on disk means the
/// blob never committed. Dropping a [`LargeBlobWriter`], or the last clone of a
/// [`StagedBlob`] whose marker is still there, deletes its chunks immediately.
/// Markers that survive a crash or a closed database are swept on the next
/// [`stage_open`](Self::stage_open).
pub struct LargeBlobSpace<K: Migrateable>
where
    K::Current: KeySource<K::Current>,
{
    manifests: OptimisticTxKeyspace,
    storage: Arc<BlobStorage>,
    chunk_size: u32,
    _marker: PhantomData<fn() -> K>,
}

impl<K: Migrateable> Clone for LargeBlobSpace<K>
where
    K::Current: KeySource<K::Current>,
{
    fn clone(&self) -> Self {
        Self {
            manifests: self.manifests.clone(),
            storage: self.storage.clone(),
            chunk_size: self.chunk_size,
            _marker: PhantomData,
        }
    }
}

#[cfg(feature = "overseer")]
impl<K: Migrateable> crate::overseer::SpaceHandle for LargeBlobSpace<K>
where
    K::Current: KeySource<K::Current>,
{
    fn primary_keyspace(&self) -> &str {
        crate::overseer::keyspace_name(&self.manifests)
    }
}

impl<K: Migrateable + 'static> LargeBlobSpace<K>
where
    K::Current: KeySource<K::Current> + OverseerKey,
{
    /// Opens the three backing keyspaces (`{name}.manifests`, `{name}.chunks`,
    /// `{name}.staging`) and validates the manifests' stored schema against the
    /// current key type, returning the live space with its manifest migration and
    /// orphan sweep queued to run after every space has validated. Validation
    /// reads only, so a schema mismatch here leaves the store untouched.
    ///
    /// `options` applies to the chunks keyspace; kv separation is enabled there
    /// by default since chunks are the large payloads. Manifests and staging
    /// markers are small and use default options. `chunk_size` only affects new
    /// writes: each manifest records the size its blob was written with.
    pub fn stage_open(group: &mut SpaceGroup, name: impl AsRef<str>, options: SpaceOptions, chunk_size: u32) -> Result<Self> {
        let space = Self::stage_open_unregistered(group, &name, options, chunk_size)?;
        #[cfg(feature = "overseer")]
        group.register(name, crate::overseer::Registration::blob(&space))?;
        Ok(space)
    }
}

#[cfg(feature = "overseer")]
impl<K: Migrateable> LargeBlobSpace<K>
where
    K::Current: KeySource<K::Current>,
{
    /// The manifests, chunks and staging keyspaces, in that order.
    pub(crate) fn keyspaces(&self) -> [&OptimisticTxKeyspace; 3] {
        [&self.manifests, &self.storage.chunks, &self.storage.staging]
    }

    /// The keyspace holding each blob's manifest, under its version-prefixed key.
    pub(crate) fn manifests(&self) -> &OptimisticTxKeyspace {
        &self.manifests
    }
}

impl<K: Migrateable + 'static> LargeBlobSpace<K>
where
    K::Current: KeySource<K::Current>,
{
    /// [`stage_open`](Self::stage_open) without telling Overseer about it, for a variant of a
    /// [`HeldBlobSpace`](crate::HeldBlobSpace), which Overseer shows as part of that space.
    pub(crate) fn stage_open_unregistered(
        group: &mut SpaceGroup,
        name: impl AsRef<str>,
        options: SpaceOptions,
        chunk_size: u32,
    ) -> Result<Self> {
        let (space, manifests_name, validated, schema_map) = Self::open_and_validate(group, name, options, chunk_size)?;
        let migrator = space.clone();
        group.defer_migration(move || migrator.run_migration(&manifests_name, &validated, &schema_map));
        Ok(space)
    }

    fn open_and_validate(
        group: &mut SpaceGroup,
        name: impl AsRef<str>,
        mut options: SpaceOptions,
        chunk_size: u32,
    ) -> Result<(Self, String, ValidatedSchema<K, LargeBlobValue>, SchemaMapSpace)> {
        if K::CURRENT_DATA_KIND != MigrateDataKind::Key && K::CURRENT_DATA_KIND != MigrateDataKind::Bytes {
            return Err(anyhow!("Migrateable keys for `LargeBlobSpace` must use the `Type` or `KeyType` data kind"));
        }
        if chunk_size == 0 {
            return Err(anyhow!("`LargeBlobSpace` chunk size must be non-zero"));
        }

        if options.blob.is_none() {
            options = options.blob(BlobOptions::default());
        }

        let name = name.as_ref();
        let manifests_name = group.full_name(format!("{name}.manifests"));
        let manifests = group.open_keyspace(manifests_name.clone(), SpaceOptions::default())?;
        let chunks = group.open_keyspace(group.full_name(format!("{name}.chunks")), options)?;
        let staging = group.open_keyspace(group.full_name(format!("{name}.staging")), SpaceOptions::default())?;
        let space = Self {
            manifests,
            storage: Arc::new(BlobStorage {
                chunks,
                staging,
                database: group.database().clone(),
                gate: group.gate().clone(),
            }),
            chunk_size,
            _marker: PhantomData,
        };

        let validated = group.schema_map().check_space_schema_and_insert_if_empty::<K, LargeBlobValue>(&manifests_name)?;
        let schema_map = group.schema_map().clone();
        Ok((space, manifests_name, validated, schema_map))
    }

    fn run_migration(
        &self,
        manifests_name: &str,
        validated: &ValidatedSchema<K, LargeBlobValue>,
        schema_map: &SchemaMapSpace,
    ) -> Result<()> {
        self.migrate(manifests_name, validated)?;
        schema_map.write_space_schema_if_changed(
            manifests_name,
            &validated.schema,
            &SpaceSchema::from_migrateables(K::iter().collect(), LargeBlobValue::iter().collect()),
        )?;
        self.cleanup_orphans(manifests_name)
    }

    fn migrate(&self, space_name: &str, schema: &ValidatedSchema<K, LargeBlobValue>) -> Result<()> {
        let database = &self.storage.database;

        for (key_version, _) in schema.schema.key_schema.iter() {
            if key_version.to_u8() >= K::CURRENT_VERSION || key_version.to_u8() < schema.stored_key_version {
                continue;
            }

            let mut logged = false;
            loop {
                let mut results = Vec::with_capacity(1024);
                for kv in database.read_tx().iter_prefixed(database, &self.manifests, [key_version.to_u8()]) {
                    if !logged {
                        info!(
                            "Migrating large blob keys in '{space_name}' from version {} to {}",
                            key_version.to_u8(),
                            K::CURRENT_VERSION
                        );
                        logged = true;
                    }

                    results.push(kv?);

                    if results.len() >= 4096 {
                        break;
                    }
                }

                // Migrated manifests are rewritten under the current version prefix, so once
                // a scan of the old-version prefix comes back empty, this version is done.
                if results.is_empty() {
                    break;
                }

                let mut batch = OwnedWriteBatch::with_capacity(database.inner().clone(), results.len() * 2);
                let mut new_keys = HashSet::with_capacity(results.len());

                for (key, value) in results {
                    let migrated: Vec<u8> = key_version.migrate(&key[1..])?;
                    let mut new_key = Vec::with_capacity(1 + migrated.len());
                    new_key.push(K::CURRENT_VERSION);
                    new_key.extend_from_slice(&migrated);

                    // Overwriting another blob's manifest would orphan its chunks for good.
                    if !new_keys.insert(new_key.clone()) || self.manifests.contains_key(&new_key)? {
                        return Err(anyhow!(
                            "Migrating large blob keys in '{space_name}' from version {} maps two blobs onto the same key",
                            key_version.to_u8()
                        ));
                    }

                    batch.remove(self.manifests.inner(), key);
                    batch.insert(self.manifests.inner(), new_key, value);
                }

                batch.commit()?;
                crate::wait_for_write_buffer(database.inner());
            }
        }

        Ok(())
    }

    /// Deletes chunk runs whose staging marker outlived its writer: a crash
    /// between staging and commit leaves the marker behind, and this runs before
    /// any new writer exists, so every marker found here is garbage.
    fn cleanup_orphans(&self, space_name: &str) -> Result<()> {
        let orphans: Vec<[u8; 16]> = {
            let snapshot = self.storage.database.read_tx();
            fjall::Readable::iter(&snapshot, &self.storage.staging)
                .map(|guard| {
                    let key = guard.key()?;
                    key.as_ref().try_into().map_err(|_| anyhow!("Invalid staging marker key of {} bytes", key.len()))
                })
                .collect::<Result<_>>()?
        };

        for blob_id in orphans {
            let removed = self.storage.discard_staged(&blob_id)?;
            warn!("Removed {removed} orphaned large blob chunks in '{space_name}' left by an interrupted upload");
        }

        Ok(())
    }

    fn manifest_key(&self, key: impl ToKeySlice<K::Current>) -> Vec<u8> {
        let encoded = key.to_slice();
        let mut buffer = Vec::with_capacity(1 + encoded.len());
        buffer.push(K::CURRENT_VERSION);
        buffer.extend_from_slice(&encoded);
        buffer
    }

    /// The manifest stored under `manifest_key`, which includes the version prefix.
    fn read_manifest(&self, tx: &impl Readable, manifest_key: &[u8]) -> Result<Option<BlobManifest>> {
        match tx.get(&self.manifests, manifest_key)? {
            Some(raw) => Ok(Some(BlobManifest::decode(&raw)?)),
            None => Ok(None),
        }
    }

    fn get_manifest(&self, tx: &impl Readable, key: impl ToKeySlice<K::Current>) -> Result<Option<BlobManifest>> {
        self.read_manifest(tx, &self.manifest_key(key))
    }

    /// Starts staging a new blob. Chunks are written (and become durable with the
    /// journal) as they are fed in, but stay invisible until [`commit`](Self::commit).
    /// Fails once the database is closed.
    pub fn writer(&self) -> Result<LargeBlobWriter> {
        let run = StagedRun {
            storage: self.storage.clone(),
            blob_id: uuid::Uuid::now_v7().into_bytes(),
            _entry: self.storage.gate.enter(Work::BlobUpload)?,
        };
        Ok(LargeBlobWriter {
            run: DropGuard::<_, fn(StagedRun)>::new(run, |run| run.discard_uncommitted()),
            buffer: Vec::new(),
            chunk_size: self.chunk_size as usize,
            next_index: 0,
            total_len: 0,
            poisoned: false,
        })
    }

    /// Convenience for payloads already in memory (small blobs): stages `bytes`
    /// through a writer in one call.
    pub fn stage(&self, bytes: &[u8]) -> Result<StagedBlob> {
        let mut writer = self.writer()?;
        writer.write(bytes)?;
        writer.finalize()
    }

    /// Publishes a staged blob under `key` inside the caller's transaction,
    /// together with whatever other writes make the blob reachable. Returns
    /// `false` without writing if `key` already holds a blob, so a
    /// content-addressed caller can just drop the duplicate `staged`.
    ///
    /// On success, `tx` keeps a clone of `staged`, so its chunks stay until the
    /// transaction has committed or been dropped. Safe to re-run on optimistic
    /// retry, since each attempt's transaction keeps its own clone and only a
    /// landed attempt removes the staging marker. Errors if the blob was already
    /// committed or discarded, came from another space or database instance, or
    /// the database is closed.
    pub fn commit(&self, tx: &mut impl BlobTx, key: impl ToKeySlice<K::Current>, staged: &StagedBlob) -> Result<bool> {
        let run = &staged.0.run;
        // A blob staged in one space (or one database instance, e.g. before a
        // backup restore swapped it out) must not produce a manifest in another:
        // the manifest would point at chunks this space does not hold.
        if !self.staged_here(staged) {
            return Err(anyhow!("Staged blob belongs to a different space or database instance"));
        }
        self.storage.gate.ensure_open()?;

        // Reading the marker inside the transaction also puts it in the conflict
        // set, so two transactions committing the same blob can't both land.
        if !tx.contains_key(&self.storage.staging, run.blob_id)? {
            return Err(anyhow!("Staged blob was already committed or discarded"));
        }

        let manifest_key = self.manifest_key(key);
        if tx.contains_key(&self.manifests, &manifest_key)? {
            return Ok(false);
        }

        let manifest = BlobManifest {
            blob_id: run.blob_id,
            total_len: staged.0.total_len,
            chunk_size: staged.0.chunk_size,
        };
        tx.insert(&self.manifests, manifest_key, manifest.encode());
        tx.remove(&self.storage.staging, run.blob_id);
        tx.keep_staged(staged.clone());
        Ok(true)
    }

    /// Whether `staged` was written by this space instance.
    pub(crate) fn staged_here(&self, staged: &StagedBlob) -> bool {
        Arc::ptr_eq(&self.storage, &staged.0.run.storage)
    }

    /// Removes the blob under `key` inside the caller's transaction: the manifest
    /// plus a tombstone per chunk (a handful of bytes each, so even a multi-GB
    /// blob stays a small transaction).
    pub fn remove(&self, tx: &mut OptimisticWriteTx, key: impl ToKeySlice<K::Current>) -> Result<bool> {
        self.remove_at(tx, &self.manifest_key(key))
    }

    /// [`remove`](Self::remove) for a key as stored, version prefix included.
    pub(crate) fn remove_at(&self, tx: &mut OptimisticWriteTx, manifest_key: &[u8]) -> Result<bool> {
        let Some(raw) = tx.get(&self.manifests, manifest_key)? else {
            return Ok(false);
        };
        let manifest = BlobManifest::decode(&raw)?;

        for index in 0..manifest.chunk_count() {
            tx.remove(&self.storage.chunks, chunk_key(&manifest.blob_id, index));
        }
        tx.remove(&self.manifests, manifest_key);
        Ok(true)
    }

    pub fn contains_key(&self, tx: &impl Readable, key: impl ToKeySlice<K::Current>) -> Result<bool> {
        Ok(tx.contains_key(&self.manifests, self.manifest_key(key))?)
    }

    /// Total byte length of the blob under `key`, from its manifest alone.
    pub fn size_of(&self, tx: &impl Readable, key: impl ToKeySlice<K::Current>) -> Result<Option<u64>> {
        Ok(self.get_manifest(tx, key)?.map(|m| m.total_len))
    }

    /// Opens a streaming reader over the blob under `key`. The manifest is read
    /// through `tx`, but the reader itself holds no transaction or snapshot; see
    /// the type-level docs for why that is sound.
    pub fn reader(&self, tx: &impl Readable, key: impl ToKeySlice<K::Current>) -> Result<Option<LargeBlobReader>> {
        self.reader_at(tx, &self.manifest_key(key))
    }

    /// [`reader`](Self::reader) for a key as stored, version prefix included.
    pub(crate) fn reader_at(&self, tx: &impl Readable, manifest_key: &[u8]) -> Result<Option<LargeBlobReader>> {
        Ok(self.read_manifest(tx, manifest_key)?.map(|manifest| LargeBlobReader {
            chunks: self.storage.chunks.clone(),
            manifest,
            next_index: 0,
        }))
    }

    /// Reads a whole blob into one buffer. Only for blobs known to be small;
    /// large blobs should stream through [`reader`](Self::reader).
    pub fn read_all(&self, tx: &impl Readable, key: impl ToKeySlice<K::Current>) -> Result<Option<Vec<u8>>> {
        let Some(reader) = self.reader(tx, key)? else {
            return Ok(None);
        };
        #[expect(clippy::cast_possible_truncation, reason = "caller asserts the blob fits in memory")]
        let mut bytes = Vec::with_capacity(reader.total_len() as usize);
        for chunk in reader {
            bytes.extend_from_slice(&chunk?);
        }
        Ok(Some(bytes))
    }

    /// Number of committed blobs (manifest count estimate).
    pub fn approximate_len(&self) -> usize {
        self.manifests.inner().approximate_len()
    }

    pub fn disk_space(&self) -> u64 {
        self.manifests.inner().disk_space() + self.storage.chunks.inner().disk_space() + self.storage.staging.inner().disk_space()
    }
}

/// A transaction that can keep staged blobs alive until it's dropped, which
/// [`LargeBlobSpace::commit`] needs: a staged blob's chunks are only cleaned up
/// once no transaction that could still commit it exists.
///
/// Implementors must keep every blob passed to [`keep_staged`](Self::keep_staged)
/// until the inner transaction has committed or been dropped. A `commit(self)`
/// that consumes the wrapper does this naturally, as [`BlobWriteTx`] does.
pub trait BlobTx: DerefMut<Target = OptimisticWriteTx> {
    fn keep_staged(&mut self, blob: StagedBlob);
}

/// [`BlobTx`] for plain callers: a write transaction plus the staged blobs it keeps.
/// Don't swap the transaction out through `DerefMut`, since the kept blobs would
/// stop covering it.
#[must_use]
pub struct BlobWriteTx {
    tx: OptimisticWriteTx,
    staged: Vec<StagedBlob>,
}

impl BlobWriteTx {
    pub fn new(tx: OptimisticWriteTx) -> Self {
        Self {
            tx,
            staged: Vec::new(),
        }
    }

    /// Commits the transaction, then releases the staged blobs it kept.
    pub fn commit(self) -> fjall::Result<Result<(), Conflict>> {
        let Self {
            tx,
            staged,
        } = self;
        let result = tx.commit();
        drop(staged);
        result
    }
}

impl Deref for BlobWriteTx {
    type Target = OptimisticWriteTx;

    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

impl DerefMut for BlobWriteTx {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.tx
    }
}

impl BlobTx for BlobWriteTx {
    fn keep_staged(&mut self, blob: StagedBlob) {
        self.staged.push(blob);
    }
}

/// One upload's chunk run, owned by its writer and then by its [`StagedBlob`].
/// Counts as live on the database's closing gate until dropped.
struct StagedRun {
    storage: Arc<BlobStorage>,
    blob_id: [u8; 16],
    _entry: GateEntry,
}

impl StagedRun {
    /// Deletes the run's chunks and marker if the marker is still on disk, which
    /// means no transaction committed it. Does nothing once the database is
    /// closed. Either way, a run left behind is swept by the next open.
    fn discard_uncommitted(&self) {
        let storage = &self.storage;
        let discarded = storage.gate.write(|| -> Result<()> {
            if storage.staging.contains_key(self.blob_id)? {
                storage.discard_staged(&self.blob_id)?;
            }
            Ok(())
        });
        if let Ok(Err(e)) = discarded {
            error!("Failed to discard uncommitted large blob: {e:?}");
        }
    }
}

/// Streams a blob into staged chunks. Feed bytes with [`write`](Self::write) in
/// any increments; every full chunk is committed in its own small write batch,
/// so memory stays bounded by one chunk regardless of blob size. Call
/// [`finalize`](Self::finalize) to flush the tail and obtain the [`StagedBlob`]
/// to commit; dropping the writer instead deletes everything staged so far
/// (a cancelled upload cleans up immediately).
///
/// Any error poisons the writer: later calls fail, and only dropping it is left,
/// which discards what it wrote.
pub struct LargeBlobWriter {
    run: DropGuard<StagedRun, fn(StagedRun)>,
    buffer: Vec<u8>,
    chunk_size: usize,
    next_index: u32,
    total_len: u64,
    poisoned: bool,
}

impl LargeBlobWriter {
    fn ensure_usable(&self) -> Result<()> {
        if self.poisoned {
            return Err(anyhow!("Large blob writer is unusable after an earlier error"));
        }
        self.run.storage.gate.ensure_open()
    }

    pub fn write(&mut self, mut bytes: &[u8]) -> Result<()> {
        self.ensure_usable()?;
        // Only cleared once everything below succeeded.
        self.poisoned = true;
        let len = bytes.len() as u64;

        while !bytes.is_empty() {
            if self.buffer.is_empty() && bytes.len() >= self.chunk_size {
                let (chunk, rest) = bytes.split_at(self.chunk_size);
                self.commit_chunk(Some(chunk))?;
                bytes = rest;
                continue;
            }

            let take = (self.chunk_size - self.buffer.len()).min(bytes.len());
            let (part, rest) = bytes.split_at(take);
            self.buffer.extend_from_slice(part);
            bytes = rest;

            if self.buffer.len() == self.chunk_size {
                let chunk = std::mem::take(&mut self.buffer);
                self.commit_chunk(Some(&chunk))?;
                self.buffer = chunk;
                self.buffer.clear();
            }
        }

        self.total_len += len;
        self.poisoned = false;
        Ok(())
    }

    /// Writes `chunk` as the next chunk, or only the staging marker if `chunk` is
    /// `None`. The marker rides in the same atomic batch as the first write, so no
    /// chunk can ever hit disk without a marker pointing the cleanup at it.
    fn commit_chunk(&mut self, chunk: Option<&[u8]>) -> Result<()> {
        let run = &*self.run;
        let mut batch = OwnedWriteBatch::with_capacity(run.storage.database.inner().clone(), 2);
        if self.next_index == 0 {
            batch.insert(run.storage.staging.inner(), run.blob_id, []);
        }
        if let Some(chunk) = chunk {
            batch.insert(run.storage.chunks.inner(), chunk_key(&run.blob_id, self.next_index), chunk);
        }
        run.storage.gate.write(|| batch.commit())??;

        if chunk.is_some() {
            self.next_index += 1;
        }
        Ok(())
    }

    pub fn total_len(&self) -> u64 {
        self.total_len
    }

    /// Flushes the final partial chunk and hands the staged blob over for
    /// [`LargeBlobSpace::commit`]. Cleanup responsibility moves to the returned
    /// [`StagedBlob`]. A blob with no chunks still gets its staging marker, so it
    /// can be committed like any other.
    pub fn finalize(mut self) -> Result<StagedBlob> {
        self.ensure_usable()?;
        if !self.buffer.is_empty() {
            let chunk = std::mem::take(&mut self.buffer);
            self.commit_chunk(Some(&chunk))?;
        } else if self.next_index == 0 {
            self.commit_chunk(None)?;
        }

        #[expect(clippy::cast_possible_truncation, reason = "chunk size is created from a u32")]
        Ok(StagedBlob(Arc::new(StagedInner {
            total_len: self.total_len,
            chunk_size: self.chunk_size as u32,
            chunk_count: self.next_index,
            run: DropGuard::dismiss(self.run),
        })))
    }
}

/// A fully staged blob awaiting [`LargeBlobSpace::commit`]. Clones are cheap and
/// share one upload. When the last clone drops, the chunks are deleted unless a
/// transaction committed them, so a duplicate (commit returned `false`), a failed
/// transaction or an abandoned upload cleans up by simply going out of scope.
#[must_use]
#[derive(Clone)]
pub struct StagedBlob(Arc<StagedInner>);

struct StagedInner {
    run: StagedRun,
    total_len: u64,
    chunk_size: u32,
    chunk_count: u32,
}

impl StagedBlob {
    pub fn total_len(&self) -> u64 {
        self.0.total_len
    }

    pub fn chunk_count(&self) -> u32 {
        self.0.chunk_count
    }
}

impl Drop for StagedInner {
    fn drop(&mut self) {
        self.run.discard_uncommitted();
    }
}

/// Streams a committed blob back out, one chunk per call. Holds no snapshot:
/// every chunk is an independent point read, so long-running reads (a slow
/// client downloading gigabytes) pin no memtables, no tree versions, and let the
/// cache evict chunks as soon as they have been served.
///
/// If the blob is removed while a read is in flight, the next chunk read fails
/// with an error rather than returning torn data.
pub struct LargeBlobReader {
    chunks: OptimisticTxKeyspace,
    manifest: BlobManifest,
    next_index: u32,
}

impl LargeBlobReader {
    pub fn total_len(&self) -> u64 {
        self.manifest.total_len
    }

    pub fn chunk_count(&self) -> u32 {
        self.manifest.chunk_count()
    }

    pub fn blob_id(&self) -> [u8; 16] {
        self.manifest.blob_id
    }

    pub fn seek(&mut self, offset: u64) -> usize {
        if offset >= self.manifest.total_len {
            self.next_index = self.manifest.chunk_count();
            return 0;
        }
        let chunk_size = u64::from(self.manifest.chunk_size).max(1);
        self.next_index = u32::try_from(offset / chunk_size).unwrap_or(u32::MAX);
        #[expect(clippy::cast_possible_truncation, reason = "the remainder is below a u32 chunk size")]
        {
            (offset % chunk_size) as usize
        }
    }

    pub fn next_chunk(&mut self) -> Result<Option<Slice>> {
        if self.next_index >= self.manifest.chunk_count() {
            return Ok(None);
        }

        let index = self.next_index;
        let Some(chunk) = self.chunks.get(chunk_key(&self.manifest.blob_id, index))? else {
            return Err(anyhow!("Large blob chunk {index} disappeared mid-read (blob removed concurrently?)"));
        };

        // Every chunk is exactly chunk_size except the final one; anything else
        // means the manifest and chunk run disagree, so fail before serving it.
        let read_so_far = u64::from(index) * u64::from(self.manifest.chunk_size);
        let expected = (self.manifest.total_len - read_so_far).min(u64::from(self.manifest.chunk_size));
        if chunk.len() as u64 != expected {
            return Err(anyhow!("Large blob chunk {index} is {} bytes, expected {expected}", chunk.len()));
        }

        self.next_index += 1;
        Ok(Some(chunk))
    }
}

impl Iterator for LargeBlobReader {
    type Item = Result<Slice>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_chunk().transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ManagedDatabaseConfig, NoTx, open_managed_database};

    #[derive(Migrateable)]
    enum TestBlobKey {
        V1(Type<[u8; 16]>),
    }

    const CHUNK: u32 = 8;

    fn open_space(path: &std::path::Path) -> Result<crate::ManagedDatabase<LargeBlobSpace<TestBlobKey>>> {
        open_managed_database(ManagedDatabaseConfig::new(path), |init| {
            let mut group = init.group("test");
            LargeBlobSpace::stage_open(&mut group, "blobs", SpaceOptions::default(), CHUNK)
        })
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    fn commit_staged(
        db: &crate::ManagedDatabase<LargeBlobSpace<TestBlobKey>>,
        key: [u8; 16],
        staged: &StagedBlob,
    ) -> Result<bool> {
        let mut tx = BlobWriteTx::new(db.write_tx()?);
        let inserted = db.state().commit(&mut tx, key, staged)?;
        tx.commit()??;
        Ok(inserted)
    }

    fn chunk_entry_count(db: &crate::ManagedDatabase<LargeBlobSpace<TestBlobKey>>) -> usize {
        fjall::Readable::iter(&db.read_tx(), &db.state().storage.chunks).count()
    }

    fn staging_entry_count(db: &crate::ManagedDatabase<LargeBlobSpace<TestBlobKey>>) -> usize {
        fjall::Readable::iter(&db.read_tx(), &db.state().storage.staging).count()
    }

    #[test]
    fn large_blob_round_trip() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open_space(dir.path())?;
        let space = db.state();

        // 3 full chunks + a 4-byte tail
        let data = payload(28);
        let staged = space.stage(&data)?;
        assert_eq!(4, staged.chunk_count());
        assert!(commit_staged(&db, [1; 16], &staged)?);
        drop(staged);

        assert!(space.contains_key(&NoTx, [1; 16])?);
        assert_eq!(Some(28), space.size_of(&NoTx, [1; 16])?);

        let reader = space.reader(&NoTx, [1; 16])?.expect("blob should exist");
        assert_eq!(28, reader.total_len());
        let mut streamed = Vec::new();
        for chunk in reader {
            let chunk = chunk?;
            assert!(chunk.len() <= CHUNK as usize);
            streamed.extend_from_slice(&chunk);
        }
        assert_eq!(data, streamed);

        assert_eq!(Some(data), space.read_all(&NoTx, [1; 16])?);
        assert_eq!(0, staging_entry_count(&db));
        Ok(())
    }

    #[test]
    fn large_blob_empty() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open_space(dir.path())?;
        let space = db.state();

        let staged = space.stage(&[])?;
        assert_eq!(0, staged.chunk_count());
        assert!(commit_staged(&db, [2; 16], &staged)?);
        drop(staged);

        assert_eq!(Some(0), space.size_of(&NoTx, [2; 16])?);
        assert_eq!(Some(Vec::new()), space.read_all(&NoTx, [2; 16])?);
        Ok(())
    }

    #[test]
    fn large_blob_duplicate_commit_discards_staged() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open_space(dir.path())?;
        let space = db.state();

        let staged = space.stage(&payload(20))?;
        assert!(commit_staged(&db, [3; 16], &staged)?);
        drop(staged);
        assert_eq!(3, chunk_entry_count(&db));

        // Same key again: commit refuses, dropping the duplicate removes its chunks.
        let duplicate = space.stage(&payload(20))?;
        assert!(!commit_staged(&db, [3; 16], &duplicate)?);
        drop(duplicate);

        assert_eq!(3, chunk_entry_count(&db));
        assert_eq!(0, staging_entry_count(&db));
        assert_eq!(Some(payload(20)), space.read_all(&NoTx, [3; 16])?);
        Ok(())
    }

    #[test]
    fn large_blob_writer_drop_discards() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open_space(dir.path())?;
        let space = db.state();

        let mut writer = space.writer()?;
        writer.write(&payload(20))?;
        drop(writer);

        assert_eq!(0, chunk_entry_count(&db));
        assert_eq!(0, staging_entry_count(&db));
        Ok(())
    }

    #[test]
    fn large_blob_remove_deletes_chunks() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open_space(dir.path())?;
        let space = db.state();

        let staged = space.stage(&payload(24))?;
        assert!(commit_staged(&db, [4; 16], &staged)?);
        drop(staged);
        assert_eq!(3, chunk_entry_count(&db));

        let mut tx = db.write_tx()?;
        assert!(space.remove(&mut tx, [4; 16])?);
        tx.commit()??;

        assert!(!space.contains_key(&NoTx, [4; 16])?);
        assert_eq!(0, chunk_entry_count(&db));
        Ok(())
    }

    #[test]
    fn large_blob_failed_commit_reclaimed_live_upload_kept() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open_space(dir.path())?;
        let space = db.state();

        // An upload still in flight must not be touched.
        let mut writer = space.writer()?;
        writer.write(&payload(9))?;

        // A commit whose transaction never lands leaves its marker behind, so the
        // last clone's drop reclaims the chunks.
        let staged = space.stage(&payload(20))?;
        let mut tx = BlobWriteTx::new(db.write_tx()?);
        assert!(space.commit(&mut tx, [6; 16], &staged)?);
        drop(tx);
        assert_eq!(2, staging_entry_count(&db));
        assert_eq!(4, chunk_entry_count(&db));

        drop(staged);
        assert_eq!(1, staging_entry_count(&db));
        assert_eq!(1, chunk_entry_count(&db));

        drop(writer);
        assert_eq!(0, staging_entry_count(&db));
        assert_eq!(0, chunk_entry_count(&db));
        Ok(())
    }

    #[test]
    fn large_blob_commit_rejects_foreign_staged() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open_managed_database(ManagedDatabaseConfig::new(dir.path()), |init| {
            let mut group = init.group("test");
            Ok((
                LargeBlobSpace::<TestBlobKey>::stage_open(&mut group, "a", SpaceOptions::default(), CHUNK)?,
                LargeBlobSpace::<TestBlobKey>::stage_open(&mut group, "b", SpaceOptions::default(), CHUNK)?,
            ))
        })?;
        let (space_a, space_b) = db.state();

        let staged = space_a.stage(&payload(20))?;
        let mut tx = BlobWriteTx::new(db.write_tx()?);
        assert!(space_b.commit(&mut tx, [7; 16], &staged).is_err());
        drop(tx);
        Ok(())
    }

    #[test]
    fn large_blob_orphans_swept_on_reopen() -> Result<()> {
        let dir = tempfile::tempdir()?;

        {
            let db = open_space(dir.path())?;
            let space = db.state();

            let staged = space.stage(&payload(30))?;
            assert!(commit_staged(&db, [5; 16], &staged)?);
            drop(staged);

            // Simulate a crash mid-upload: chunks and marker on disk, no cleanup runs.
            // (Written raw rather than through a leaked writer, which would keep the
            // database handle alive and hold the file lock across the reopen.)
            let blob_id = [9u8; 16];
            let mut batch = OwnedWriteBatch::with_capacity(db.inner().clone(), 4);
            batch.insert(space.storage.staging.inner(), blob_id, [0u8; 0]);
            batch.insert(space.storage.chunks.inner(), chunk_key(&blob_id, 0), payload(8));
            batch.insert(space.storage.chunks.inner(), chunk_key(&blob_id, 1), payload(8));
            batch.commit()?;

            assert_eq!(1, staging_entry_count(&db));
            db.persist(fjall::PersistMode::SyncAll)?;
        }

        let db = open_space(dir.path())?;
        assert_eq!(0, staging_entry_count(&db));
        assert_eq!(4, chunk_entry_count(&db));
        assert_eq!(Some(payload(30)), db.state().read_all(&NoTx, [5; 16])?);
        Ok(())
    }
}
