use std::collections::HashSet;
use std::marker::PhantomData;
use std::ops::Bound;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use easy_rkyv::Rkyv;
use fjall::{OptimisticTxDatabase, OptimisticTxKeyspace, OptimisticWriteTx, OwnedWriteBatch, Slice};
use log::info;
use migrateable::{MigrateDataKind, Migrateable};
use rkyv::api::high::{HighDeserializer, HighSerializer, HighValidator};
use rkyv::bytecheck::CheckBytes;
use rkyv::ser::allocator::ArenaHandle;
use rkyv::{Archive, Deserialize, Portable, Serialize, rancor};

use crate::large_blob_space::{LargeBlobValue, next_space_id};
use crate::managed_database::{Gate, SpaceGroup, SpaceOptions};
use crate::schema_map_space::{ValidatedSchema, migrating};
use crate::{
    BlobTx, ChunkSize, IterExtensions, KeySource, LargeBlobReader, LargeBlobSpace, LargeBlobWriter, OverseerKey, OverseerValue,
    PartialBlob, Readable, SchemaMapSpace, SpaceKey, StagedBlob, ToKeySlice,
};

const MIGRATION_BATCH: usize = 4096;

/// Holders or keys, each with the reasons of its hold, as [`HeldBlobSpace::holds`] and
/// [`HeldBlobSpace::held_by`] return them.
pub type HoldList<T, R> = Vec<(SpaceKey<T>, Vec<R>)>;

/// What a [`HeldBlobSpace`] needs from its reason type's current version: equality, so each
/// `(holder, reason)` is kept once, and rkyv to store it. Every type with both has it.
pub trait HoldReason:
    Sized
    + PartialEq
    + Archive<
        Archived: Portable
                      + Deserialize<Self, HighDeserializer<rancor::Error>>
                      + for<'a> CheckBytes<HighValidator<'a, rancor::Error>>,
    > + for<'a> Serialize<HighSerializer<Vec<u8>, ArenaHandle<'a>, rancor::Error>>
{
}

impl<T> HoldReason for T where
    T: PartialEq
        + Archive<
            Archived: Portable
                          + Deserialize<T, HighDeserializer<rancor::Error>>
                          + for<'a> CheckBytes<HighValidator<'a, rancor::Error>>,
        > + for<'a> Serialize<HighSerializer<Vec<u8>, ArenaHandle<'a>, rancor::Error>>
{
}

/// A handle to one variant of a [`HeldBlobSpace`], returned by
/// [`stage_open`](HeldBlobSpace::stage_open). It only works with the space instance it came from, so a
/// handle from another space, or from before the database was reopened, is an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Variant {
    space: u64,
    index: usize,
}

/// Blobs that exist exactly as long as something holds them. Each blob has up to N named variants (for
/// example a display copy and the original) sharing one key and one set of holds, and each hold is a
/// holder keeping the blob for one or more reasons.
///
/// Each variant is a [`LargeBlobSpace`] opened under the variant's own name in the group, so a store
/// that already has `LargeBlobSpace`s under those names is adopted in place. Two more keyspaces track
/// the holds:
///
/// - `{name}.holds`: `[k_ver][K][h_ver][H]` → `[r_ver][key_len]` and the reasons
/// - `{name}.held`: `[h_ver][H][k_ver][K]` → `[holder_len]`, the holder index
///
/// The lengths (two bytes each) say where the second segment of the key starts, which a migration of
/// an old key or holder version needs. Each reason is stored as its own rkyv buffer, so an old reason
/// version can be migrated one reason at a time.
///
/// Every write keeps three invariants inside the caller's transaction:
///
/// 1. A blob's variants exist if and only if it has at least one hold.
/// 2. `holds` and `held` mirror each other exactly.
/// 3. A hold is never added to a blob that doesn't exist.
///
/// Each read that decides a write happens inside the same transaction, so a concurrent change
/// conflicts instead of breaking them. A call that returns an error may have written part of its
/// change already, so drop the transaction instead of committing it. The one exception to
/// invariant 1 is a blob an adopted store already had with no holder, which stays until something
/// holds and then releases it.
pub struct HeldBlobSpace<K, H, R>
where
    K: Migrateable,
    K::Current: KeySource<K::Current>,
    H: Migrateable,
    H::Current: KeySource<H::Current>,
    R: Migrateable,
    R::Current: HoldReason,
{
    variants: Vec<(String, LargeBlobSpace<K>)>,
    holds: OptimisticTxKeyspace,
    held: OptimisticTxKeyspace,
    database: OptimisticTxDatabase,
    gate: Arc<Gate>,
    id: u64,
    _marker: PhantomData<fn() -> (H, R)>,
}

impl<K, H, R> Clone for HeldBlobSpace<K, H, R>
where
    K: Migrateable,
    K::Current: KeySource<K::Current>,
    H: Migrateable,
    H::Current: KeySource<H::Current>,
    R: Migrateable,
    R::Current: HoldReason,
{
    fn clone(&self) -> Self {
        Self {
            variants: self.variants.clone(),
            holds: self.holds.clone(),
            held: self.held.clone(),
            database: self.database.clone(),
            gate: self.gate.clone(),
            id: self.id,
            _marker: PhantomData,
        }
    }
}

/// The validated schemas of the two hold keyspaces, carried into the deferred migration.
struct HoldSchemas {
    holds_name: String,
    holds: ValidatedSchema,
    held_name: String,
    held: ValidatedSchema,
    schema_map: SchemaMapSpace,
}

#[cfg(feature = "overseer")]
impl<K, H, R> crate::overseer::SpaceHandle for HeldBlobSpace<K, H, R>
where
    K: Migrateable,
    K::Current: KeySource<K::Current>,
    H: Migrateable,
    H::Current: KeySource<H::Current>,
    R: Migrateable,
    R::Current: HoldReason,
{
    fn primary_keyspace(&self) -> &str {
        crate::overseer::keyspace_name(&self.holds)
    }
}

impl<K, H, R> HeldBlobSpace<K, H, R>
where
    K: Migrateable + 'static,
    K::Current: KeySource<K::Current> + OverseerKey,
    H: Migrateable + 'static,
    H::Current: KeySource<H::Current> + OverseerKey,
    R: Migrateable + 'static,
    R::Current: HoldReason + OverseerValue,
{
    /// Opens every variant as a [`LargeBlobSpace`] under its own name, plus `{name}.holds` and
    /// `{name}.held`, and validates their stored schemas. Returns the space with one handle per
    /// variant, in the order given: `let (files, [display, original]) = …`. Migrations run after every
    /// space has validated, the variants' own first.
    ///
    /// `options` applies to every variant, as in [`LargeBlobSpace::stage_open`]. Each write picks
    /// its own blob's chunk size.
    pub fn stage_open<const N: usize>(
        group: &mut SpaceGroup,
        name: impl AsRef<str>,
        variants: [&str; N],
        options: SpaceOptions,
    ) -> Result<(Self, [Variant; N])> {
        if H::CURRENT_DATA_KIND != MigrateDataKind::Key && H::CURRENT_DATA_KIND != MigrateDataKind::Bytes {
            return Err(anyhow!("Migrateable holders for `HeldBlobSpace` must use the `Type` or `KeyType` data kind"));
        }
        if R::CURRENT_DATA_KIND != MigrateDataKind::Rkyv {
            return Err(anyhow!("Current migrateable reason for `HeldBlobSpace` must use the `Rkyv` data kind"));
        }
        if N == 0 {
            return Err(anyhow!("`HeldBlobSpace` needs at least one variant"));
        }
        if variants.iter().collect::<HashSet<_>>().len() != N {
            return Err(anyhow!("`HeldBlobSpace` variant names must be distinct"));
        }

        // Overseer shows the variants as part of this space, not as blob spaces of their own
        let variants = variants
            .into_iter()
            .map(|variant| Ok((variant.to_string(), LargeBlobSpace::stage_open_unregistered(group, variant, options.clone())?)))
            .collect::<Result<_>>()?;

        let name = name.as_ref();
        let holds_name = group.full_name(format!("{name}.holds"));
        let held_name = group.full_name(format!("{name}.held"));
        let space = Self {
            variants,
            holds: group.open_keyspace(holds_name.clone(), SpaceOptions::default())?,
            held: group.open_keyspace(held_name.clone(), SpaceOptions::default())?,
            database: group.database().clone(),
            gate: group.gate().clone(),
            id: next_space_id(),
            _marker: PhantomData,
        };

        let schemas = HoldSchemas {
            holds: group.schema_map().check_space_schema_and_insert_if_empty::<K, R>(&holds_name)?,
            holds_name,
            held: group.schema_map().check_space_schema_and_insert_if_empty::<H, LargeBlobValue>(&held_name)?,
            held_name,
            schema_map: group.schema_map().clone(),
        };
        let migrator = space.clone();
        group.defer_migration(move || migrator.run_migration(&schemas));

        #[cfg(feature = "overseer")]
        {
            let own = [&space.holds, &space.held];
            let variant_keyspaces = space.variants.iter().flat_map(|(_, variant)| variant.keyspaces());
            let keyspaces =
                own.into_iter().chain(variant_keyspaces).map(|keyspace| crate::overseer::keyspace_name(keyspace).to_owned());
            group.register(name, crate::overseer::Registration::held_blob(&space, keyspaces.collect()))?;
        }

        let handles = std::array::from_fn(|index| Variant {
            space: space.id,
            index,
        });
        Ok((space, handles))
    }

    fn run_migration(&self, schemas: &HoldSchemas) -> Result<()> {
        self.migrate_keys(&schemas.holds_name, &schemas.holds)?;
        self.migrate_holders(&schemas.held_name, &schemas.held)?;
        self.migrate_reasons(&schemas.holds_name, &schemas.holds)?;
        schemas.schema_map.update_space_schema::<K, R>(&schemas.holds_name, &schemas.holds)?;
        schemas.schema_map.update_space_schema::<H, LargeBlobValue>(&schemas.held_name, &schemas.held)
    }

    /// Reads up to a batch of entries whose key starts with `version`. Each batch reads afresh, since a
    /// migrated entry moves out from under that prefix.
    fn old_version_batch(&self, keyspace: &OptimisticTxKeyspace, version: u8) -> Result<Vec<(Slice, Slice)>> {
        self.database.read_tx().iter_prefixed(&self.database, keyspace, [version]).take(MIGRATION_BATCH).collect()
    }

    /// Rewrites old key versions in `holds`, and their mirrors in `held` in the same batch.
    fn migrate_keys(&self, space_name: &str, schema: &ValidatedSchema) -> Result<()> {
        let version = schema.stored_key_version;
        if version < K::CURRENT_VERSION {
            let mut logged = false;
            loop {
                let entries = self.old_version_batch(&self.holds, version)?;
                if entries.is_empty() {
                    break;
                }
                if !logged {
                    info!("Migrating held blob keys in '{space_name}' from version {} to {}", version, K::CURRENT_VERSION);
                    logged = true;
                }

                let mut batch = OwnedWriteBatch::with_capacity(self.database.inner().clone(), entries.len() * 4);
                let mut new_keys = HashSet::with_capacity(entries.len());
                for (holds_key, value) in entries {
                    let mut stored = StoredHold::decode(&value)?;
                    let (old_key, holder) = split_entry_key(&holds_key, stored.key_len)?;
                    let new_key = K::migrate(version, old_key).with_context(|| migrating(space_name, &holds_key))?;
                    let new_holds_key = [&[K::CURRENT_VERSION][..], &new_key, holder].concat();

                    if !new_keys.insert(new_holds_key.clone()) || self.holds.contains_key(&new_holds_key)? {
                        return Err(anyhow!(
                            "Migrating held blob keys in '{space_name}' from version {} maps two holds onto the same key",
                            version
                        ));
                    }

                    stored.key_len = new_key.len();
                    batch.remove(self.holds.inner(), holds_key.clone());
                    batch.insert(self.holds.inner(), new_holds_key, stored.encode()?);
                    batch.remove(self.held.inner(), [holder, &[version][..], old_key].concat());
                    batch.insert(
                        self.held.inner(),
                        [holder, &[K::CURRENT_VERSION][..], &new_key].concat(),
                        encode_len(holder.len() - 1)?,
                    );
                }

                batch.commit()?;
                crate::wait_for_write_buffer(self.database.inner());
            }
        }

        Ok(())
    }

    /// Rewrites old holder versions in `held`, and their mirrors in `holds` in the same batch.
    fn migrate_holders(&self, space_name: &str, schema: &ValidatedSchema) -> Result<()> {
        let version = schema.stored_key_version;
        if version < H::CURRENT_VERSION {
            let mut logged = false;
            loop {
                let entries = self.old_version_batch(&self.held, version)?;
                if entries.is_empty() {
                    break;
                }
                if !logged {
                    info!("Migrating held blob holders in '{space_name}' from version {} to {}", version, H::CURRENT_VERSION);
                    logged = true;
                }

                let mut batch = OwnedWriteBatch::with_capacity(self.database.inner().clone(), entries.len() * 4);
                let mut new_keys = HashSet::with_capacity(entries.len());
                for (held_key, value) in entries {
                    let (old_holder, key) = split_entry_key(&held_key, decode_len(&value)?)?;
                    let new_holder = H::migrate(version, old_holder).with_context(|| migrating(space_name, &held_key))?;
                    let new_held_key = [&[H::CURRENT_VERSION][..], &new_holder, key].concat();

                    if !new_keys.insert(new_held_key.clone()) || self.held.contains_key(&new_held_key)? {
                        return Err(anyhow!(
                            "Migrating held blob holders in '{space_name}' from version {} maps two holders onto the same one",
                            version
                        ));
                    }

                    let old_holds_key = [key, &[version][..], old_holder].concat();
                    let hold = self
                        .holds
                        .get(&old_holds_key)?
                        .ok_or_else(|| anyhow!("Held blob index entry in '{space_name}' has no matching hold"))?;

                    batch.remove(self.held.inner(), held_key.clone());
                    batch.insert(self.held.inner(), new_held_key, encode_len(new_holder.len())?);
                    batch.remove(self.holds.inner(), old_holds_key);
                    batch.insert(self.holds.inner(), [key, &[H::CURRENT_VERSION][..], &new_holder].concat(), hold);
                }

                batch.commit()?;
                crate::wait_for_write_buffer(self.database.inner());
            }
        }

        Ok(())
    }

    /// Rewrites holds stored under an old reason version. The version lives in the value, so this walks
    /// every hold once, in key order.
    fn migrate_reasons(&self, space_name: &str, schema: &ValidatedSchema) -> Result<()> {
        let version = schema.stored_value_version;
        if version < R::CURRENT_VERSION {
            let mut logged = false;
            let mut after = Bound::Unbounded;
            loop {
                let entries: Vec<(Slice, Slice)> = self
                    .database
                    .read_tx()
                    .range(&self.database, &self.holds, (after.clone(), Bound::Unbounded))
                    .take(MIGRATION_BATCH)
                    .map(fjall::Guard::into_inner)
                    .collect::<fjall::Result<_>>()?;
                let Some((last, _)) = entries.last() else {
                    break;
                };
                after = Bound::Excluded(last.clone());
                let exhausted = entries.len() < MIGRATION_BATCH;

                let mut batch = OwnedWriteBatch::with_capacity(self.database.inner().clone(), entries.len());
                for (holds_key, value) in entries {
                    let stored = StoredHold::decode(&value)?;
                    if stored.version != version {
                        continue;
                    }
                    if !logged {
                        info!("Migrating held blob reasons in '{space_name}' from version {} to {}", version, R::CURRENT_VERSION);
                        logged = true;
                    }

                    // Two old reasons can migrate to the same new one, which is kept once.
                    let mut reasons = Vec::with_capacity(stored.reasons.len());
                    for reason in &stored.reasons {
                        let migrated =
                            R::migrate(version, reason.as_slice()).with_context(|| migrating(space_name, &holds_key))?;
                        let reason = Rkyv::deserialize_untrusted::<R::Current>(&migrated)?;
                        if !reasons.contains(&reason) {
                            reasons.push(reason);
                        }
                    }
                    batch.insert(self.holds.inner(), holds_key, encode_hold::<R>(stored.key_len, &reasons)?);
                }

                batch.commit()?;
                crate::wait_for_write_buffer(self.database.inner());
                if exhausted {
                    break;
                }
            }
        }

        Ok(())
    }
}

impl<K, H, R> HeldBlobSpace<K, H, R>
where
    K: Migrateable + 'static,
    K::Current: KeySource<K::Current>,
    H: Migrateable,
    H::Current: KeySource<H::Current>,
    R: Migrateable,
    R::Current: HoldReason,
{
    fn pair(key: impl ToKeySlice<K::Current>, holder: impl ToKeySlice<H::Current>) -> Pair {
        Pair {
            key: segment(K::CURRENT_VERSION, &key.to_slice()),
            holder: segment(H::CURRENT_VERSION, &holder.to_slice()),
        }
    }

    fn variant(&self, variant: Variant) -> Result<&LargeBlobSpace<K>> {
        match self.variants.get(variant.index) {
            Some((_, space)) if variant.space == self.id => Ok(space),
            _ => Err(anyhow!("Variant handle belongs to a different held blob space or database instance")),
        }
    }

    /// Starts staging a blob for `variant` in chunks of `chunk_size`. The staged blob remembers its
    /// variant for [`commit_held`](Self::commit_held).
    pub fn writer(&self, variant: Variant, chunk_size: ChunkSize) -> Result<LargeBlobWriter> {
        self.variant(variant)?.writer(chunk_size)
    }

    /// Stages `bytes` for `variant` in one call, for payloads already in memory.
    pub fn stage(&self, variant: Variant, bytes: &[u8], chunk_size: ChunkSize) -> Result<StagedBlob> {
        self.variant(variant)?.stage(bytes, chunk_size)
    }

    /// Starts staging a blob for `variant` one chunk at a time, as
    /// [`LargeBlobSpace::start_partial`] does. The partial blob remembers its variant, so the
    /// functions that take it find the variant themselves.
    pub fn start_partial(&self, variant: Variant, chunk_size: ChunkSize) -> Result<PartialBlob> {
        self.variant(variant)?.start_partial(chunk_size)
    }

    /// The variant that started `partial`, if it's from this opening of this space.
    fn partial_variant(&self, partial: &PartialBlob) -> Option<&LargeBlobSpace<K>> {
        self.variants.iter().map(|(_, space)| space).find(|space| space.owns(partial))
    }

    /// [`LargeBlobSpace::append_partial`] on the variant that started `partial`. False if it isn't
    /// from this opening of this space.
    pub fn append_partial(&self, partial: &mut PartialBlob, chunk: &[u8]) -> Result<bool> {
        match self.partial_variant(partial) {
            Some(space) => space.append_partial(partial, chunk),
            None => Ok(false),
        }
    }

    /// [`LargeBlobSpace::read_partial`] on the variant that started `partial`. None if it isn't from
    /// this opening of this space.
    pub fn read_partial(&self, partial: &PartialBlob) -> Result<Option<Vec<u8>>> {
        match self.partial_variant(partial) {
            Some(space) => space.read_partial(partial),
            None => Ok(None),
        }
    }

    /// [`LargeBlobSpace::finish_partial`] on the variant that started `partial`, ready for
    /// [`commit_held`](Self::commit_held). None if it isn't from this opening of this space.
    pub fn finish_partial(&self, partial: PartialBlob) -> Result<Option<StagedBlob>> {
        match self.partial_variant(&partial) {
            Some(space) => space.finish_partial(partial),
            None => Ok(None),
        }
    }

    /// [`LargeBlobSpace::discard_partial`] on the variant that started `partial`. Does nothing if it
    /// isn't from this opening of this space.
    pub fn discard_partial(&self, partial: PartialBlob) -> Result<()> {
        match self.partial_variant(&partial) {
            Some(space) => space.discard_partial(partial),
            None => Ok(()),
        }
    }

    /// Commits the staged blobs under `key` and adds the hold, atomically. Each staged blob already
    /// knows which variant's writer made it. If `key` already exists, nothing staged is committed
    /// (content addressing, so the caller just drops them) and only the hold is added. Returns whether
    /// the blob was new.
    ///
    /// Errors on a new `key` with nothing staged, on two blobs of the same variant, on a blob staged by
    /// another space, and once the database is closed.
    pub fn commit_held(
        &self,
        tx: &mut impl BlobTx,
        key: impl ToKeySlice<K::Current>,
        staged: &[&StagedBlob],
        holder: impl ToKeySlice<H::Current>,
        reason: R::Current,
    ) -> Result<bool> {
        let mut by_variant: Vec<Option<&StagedBlob>> = vec![None; self.variants.len()];
        for blob in staged {
            let index = self
                .variants
                .iter()
                .position(|(_, space)| space.staged_here(blob))
                .ok_or_else(|| anyhow!("Staged blob belongs to a different space or database instance"))?;
            if by_variant[index].replace(blob).is_some() {
                return Err(anyhow!("Two staged blobs for held blob variant '{}'", self.variants[index].0));
            }
        }
        self.gate.ensure_open()?;

        let pair = Self::pair(key, holder);
        let blob_key = pair.blob_key::<K::Current>();
        let is_new = !self.exists(&**tx, &blob_key)?;
        if is_new {
            if staged.is_empty() {
                return Err(anyhow!("Nothing staged to commit under a new held blob key"));
            }
            for ((_, space), blob) in self.variants.iter().zip(by_variant) {
                if let Some(blob) = blob
                    && !space.commit(tx, &blob_key, blob)?
                {
                    return Err(anyhow!("Held blob variant appeared under a key that had none"));
                }
            }
        }

        self.add_reason(tx, &pair, reason)?;
        Ok(is_new)
    }

    /// Adds a hold, idempotently: an existing `(holder, reason)` is left as is. Returns whether the
    /// blob exists. On a missing blob it writes nothing and returns false.
    #[must_use = "false means the blob doesn't exist and nothing was held"]
    pub fn hold(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToKeySlice<K::Current>,
        holder: impl ToKeySlice<H::Current>,
        reason: R::Current,
    ) -> Result<bool> {
        let pair = Self::pair(key, holder);
        if !self.exists(&*tx, &pair.blob_key())? {
            return Ok(false);
        }
        self.add_reason(tx, &pair, reason)?;
        Ok(true)
    }

    /// Removes one hold, and returns whether it existed. When the blob's last hold goes, every variant
    /// goes with it, in the same transaction.
    pub fn release(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToKeySlice<K::Current>,
        holder: impl ToKeySlice<H::Current>,
        reason: &R::Current,
    ) -> Result<bool> {
        self.update_hold(tx, &Self::pair(key, holder), |reasons| {
            let held = reasons.len();
            reasons.retain(|kept| kept != reason);
            reasons.len() != held
        })
    }

    /// Changes one of `holder`'s reasons on `key` from `old` to `new`. Both happen in one write that
    /// holds `new` before `old` goes, so the blob never passes through zero holds, which releasing first
    /// would cause if `old` was its last hold. A no-op when `old == new`. If `holder` didn't hold `old`,
    /// it just adds `new`. Returns whether the blob exists, and writes nothing if it doesn't.
    #[must_use = "false means the blob doesn't exist and nothing was held"]
    pub fn rehold(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToKeySlice<K::Current>,
        holder: impl ToKeySlice<H::Current>,
        old: &R::Current,
        new: R::Current,
    ) -> Result<bool> {
        let pair = Self::pair(key, holder);
        if !self.exists(&*tx, &pair.blob_key())? {
            return Ok(false);
        }
        if *old == new {
            return Ok(true);
        }

        self.update_hold(tx, &pair, |reasons| {
            let held = reasons.len();
            reasons.retain(|kept| kept != old);
            let released = reasons.len() != held;
            let added = !reasons.contains(&new);
            if added {
                reasons.push(new);
            }
            released || added
        })?;
        Ok(true)
    }

    /// Removes every hold `holder` has, through the holder index, releasing blobs as
    /// [`release`](Self::release) does. Call it in the same transaction that deletes the holder.
    pub fn release_all(&self, tx: &mut OptimisticWriteTx, holder: impl ToKeySlice<H::Current>) -> Result<()> {
        let holder = segment(H::CURRENT_VERSION, &holder.to_slice());
        for key in self.held_keys(&*tx, &holder)? {
            self.set_hold(
                tx,
                &Pair {
                    key,
                    holder: holder.clone(),
                },
                &[],
            )?;
        }
        Ok(())
    }

    /// Every holder of `key`, with the reasons each one holds it for.
    pub fn holds(&self, tx: &impl Readable, key: impl ToKeySlice<K::Current>) -> Result<HoldList<H::Current, R::Current>> {
        let key = segment(K::CURRENT_VERSION, &key.to_slice());
        let mut holds = Vec::new();
        for entry in self.raw_holds(tx, &key) {
            let (holds_key, value) = entry?;
            if let Some((holder, stored)) = Self::decode_hold(&key, &holds_key, &value)? {
                holds.push((SpaceKey::new(holder), stored.reasons::<R>()?));
            }
        }
        Ok(holds)
    }

    /// The stored `holds` entries under the key segment `key`, which also include the holds of any key
    /// whose encoding merely starts with this one's. [`decode_hold`](Self::decode_hold) tells them apart.
    pub(crate) fn raw_holds(&self, tx: &impl Readable, key: &[u8]) -> impl Iterator<Item = fjall::Result<(Slice, Slice)>> {
        tx.prefix(&self.database, &self.holds, key).map(fjall::Guard::into_inner)
    }

    /// Whether one of [`raw_holds`](Self::raw_holds)' entries belongs to the blob whose key segment is
    /// `key`, from its stored key length alone, or `None` when the value is too short to say.
    #[cfg(feature = "overseer")]
    pub(crate) fn hold_belongs(key: &[u8], value: &[u8]) -> Option<bool> {
        Some(decode_len(value.get(1..)?).ok()? == key.len() - 1)
    }

    /// One of [`raw_holds`](Self::raw_holds)' entries as the holder's encoding and its stored reasons,
    /// or `None` when it belongs to another blob.
    pub(crate) fn decode_hold(key: &[u8], holds_key: &[u8], value: &[u8]) -> Result<Option<(Slice, StoredHold)>> {
        let stored = StoredHold::decode(value)?;
        if stored.key_len != key.len() - 1 {
            return Ok(None);
        }
        let holder = holds_key.get(key.len()..).ok_or_else(|| anyhow!("Held blob hold is outside its key's prefix"))?;
        Ok(Some((current_segment(holder, H::CURRENT_VERSION)?, stored)))
    }

    /// Every variant's name and its space, in the order `stage_open` was given them.
    #[cfg(feature = "overseer")]
    pub(crate) fn variant_spaces(&self) -> impl Iterator<Item = (&str, &LargeBlobSpace<K>)> {
        self.variants.iter().map(|(name, space)| (name.as_str(), space))
    }

    /// The handle `stage_open` returned for the variant at `index`.
    #[cfg(feature = "overseer")]
    pub(crate) fn variant_handle(&self, index: usize) -> Option<Variant> {
        (index < self.variants.len()).then_some(Variant {
            space: self.id,
            index,
        })
    }

    /// Whether the holder encoded as `holder` holds any blob, read through `tx`.
    #[cfg(feature = "overseer")]
    pub(crate) fn has_holds(&self, tx: &impl Readable, holder: &[u8]) -> Result<bool> {
        let holder = segment(H::CURRENT_VERSION, holder);
        for entry in tx.iter_prefixed(&self.database, &self.held, &holder) {
            let (_, value) = entry?;
            // A holder whose encoding merely starts with this one's is someone else.
            if decode_len(&value)? == holder.len() - 1 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Every blob `holder` holds, with the reasons it holds each one for.
    pub fn held_by(&self, tx: &impl Readable, holder: impl ToKeySlice<H::Current>) -> Result<HoldList<K::Current, R::Current>> {
        let holder = segment(H::CURRENT_VERSION, &holder.to_slice());
        let mut held = Vec::new();
        for key in self.held_keys(tx, &holder)? {
            let pair = Pair {
                key,
                holder: holder.clone(),
            };
            let reasons =
                self.read_hold(tx, &pair.holds_key())?.ok_or_else(|| anyhow!("Held blob index entry has no matching hold"))?;
            held.push((pair.blob_key(), reasons));
        }
        Ok(held)
    }

    /// Opens a streaming reader over `variant` of the blob under `key`, if that variant exists.
    pub fn reader(
        &self,
        tx: &impl Readable,
        key: impl ToKeySlice<K::Current>,
        variant: Variant,
    ) -> Result<Option<LargeBlobReader>> {
        self.variant(variant)?.reader(tx, key)
    }

    /// Total byte length of `variant` of the blob under `key`, if that variant exists.
    pub fn size_of(&self, tx: &impl Readable, key: impl ToKeySlice<K::Current>, variant: Variant) -> Result<Option<u64>> {
        self.variant(variant)?.size_of(tx, key)
    }

    /// Whether any variant of the blob exists. Reading every manifest key inside the transaction puts
    /// them in its conflict set, so a concurrent release of the blob conflicts with what this decides.
    fn exists(&self, tx: &impl Readable, key: &SpaceKey<K::Current>) -> Result<bool> {
        for (_, space) in &self.variants {
            if space.contains_key(tx, key)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether anything still holds the blob whose key segment is `key`. The prefix scan joins the
    /// transaction's conflict set, so a hold added concurrently conflicts with a release that saw none.
    fn is_held(&self, tx: &impl Readable, key: &[u8]) -> Result<bool> {
        for entry in tx.iter_prefixed(&self.database, &self.holds, key) {
            let (_, value) = entry?;
            if StoredHold::decode(&value)?.key_len == key.len() - 1 {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The key segments of every blob the holder segment `holder` holds, from the holder index.
    fn held_keys(&self, tx: &impl Readable, holder: &[u8]) -> Result<Vec<Vec<u8>>> {
        let mut keys = Vec::new();
        for entry in tx.iter_prefixed(&self.database, &self.held, holder) {
            let (held_key, value) = entry?;
            // A holder whose encoding merely starts with this one's is someone else.
            if decode_len(&value)? != holder.len() - 1 {
                continue;
            }
            let key = &held_key[holder.len()..];
            current_segment(key, K::CURRENT_VERSION)?;
            keys.push(key.to_vec());
        }
        Ok(keys)
    }

    fn read_hold(&self, tx: &impl Readable, holds_key: &[u8]) -> Result<Option<Vec<R::Current>>> {
        match tx.get(&self.holds, holds_key)? {
            Some(value) => Ok(Some(StoredHold::decode(&value)?.reasons::<R>()?)),
            None => Ok(None),
        }
    }

    fn add_reason(&self, tx: &mut OptimisticWriteTx, pair: &Pair, reason: R::Current) -> Result<()> {
        self.update_hold(tx, pair, |reasons| {
            let added = !reasons.contains(&reason);
            if added {
                reasons.push(reason);
            }
            added
        })?;
        Ok(())
    }

    /// Reads the pair's reasons inside the transaction, so a concurrent change to the same hold
    /// conflicts, lets `update` change them, and stores the result if `update` says it changed
    /// anything. Returns that.
    fn update_hold(
        &self,
        tx: &mut OptimisticWriteTx,
        pair: &Pair,
        update: impl FnOnce(&mut Vec<R::Current>) -> bool,
    ) -> Result<bool> {
        let mut reasons = self.read_hold(&*tx, &pair.holds_key())?.unwrap_or_default();
        if !update(&mut reasons) {
            return Ok(false);
        }
        self.set_hold(tx, pair, &reasons)?;
        Ok(true)
    }

    /// The one place holds are written. Stores `reasons` as the pair's hold in both keyspaces, or with
    /// none left removes it from both, along with every variant once nothing else holds the blob.
    fn set_hold(&self, tx: &mut OptimisticWriteTx, pair: &Pair, reasons: &[R::Current]) -> Result<()> {
        if !reasons.is_empty() {
            tx.insert(&self.holds, pair.holds_key(), encode_hold::<R>(pair.key.len() - 1, reasons)?);
            tx.insert(&self.held, pair.held_key(), encode_len(pair.holder.len() - 1)?);
            return Ok(());
        }

        tx.remove(&self.holds, pair.holds_key());
        tx.remove(&self.held, pair.held_key());
        if !self.is_held(&*tx, &pair.key)? {
            let key = pair.blob_key::<K::Current>();
            for (_, space) in &self.variants {
                space.remove(tx, &key)?;
            }
        }
        Ok(())
    }
}

/// A blob key and a holder, each as stored: its version byte followed by its encoding.
struct Pair {
    key: Vec<u8>,
    holder: Vec<u8>,
}

impl Pair {
    fn holds_key(&self) -> Vec<u8> {
        [&self.key[..], &self.holder[..]].concat()
    }

    fn held_key(&self) -> Vec<u8> {
        [&self.holder[..], &self.key[..]].concat()
    }

    /// The key as its variants' manifests take it, without the version byte they add themselves.
    fn blob_key<KC: KeySource<KC>>(&self) -> SpaceKey<KC> {
        SpaceKey::new(Slice::from(&self.key[1..]))
    }
}

fn segment(version: u8, body: &[u8]) -> Vec<u8> {
    [&[version][..], body].concat()
}

/// The body of a stored segment, checking it was written under the current version, which the
/// migrations on open guarantee.
fn current_segment(segment: &[u8], version: u8) -> Result<Slice> {
    match segment.split_first() {
        Some((&stored, body)) if stored == version => Ok(Slice::from(body)),
        _ => Err(anyhow!("Held blob entry isn't stored under the current version")),
    }
}

/// Splits an entry's key into the body of its leading segment, `body_len` bytes after the version
/// byte, and the whole segment after it.
fn split_entry_key(key: &[u8], body_len: usize) -> Result<(&[u8], &[u8])> {
    let end = 1 + body_len;
    if key.len() <= end {
        return Err(anyhow!("Invalid held blob entry key of {} bytes", key.len()));
    }
    Ok((&key[1..end], &key[end..]))
}

fn encode_len(len: usize) -> Result<[u8; 2]> {
    Ok(u16::try_from(len).map_err(|_| anyhow!("Held blob key or holder of {len} bytes is too long"))?.to_be_bytes())
}

fn decode_len(raw: &[u8]) -> Result<usize> {
    match raw {
        [high, low, ..] => Ok(u16::from_be_bytes([*high, *low]).into()),
        _ => Err(anyhow!("Invalid held blob length of {} bytes", raw.len())),
    }
}

/// A `holds` value: the reason version, the length of the key's encoding (where the holder starts in
/// the entry's key), and each reason as its own rkyv buffer, all in one rkyv `Vec<Vec<u8>>`.
pub(crate) struct StoredHold {
    version: u8,
    key_len: usize,
    reasons: Vec<Vec<u8>>,
}

impl StoredHold {
    /// The reasons, which must be stored under the current reason version, as the migrations on
    /// open guarantee.
    pub(crate) fn reasons<R: Migrateable>(&self) -> Result<Vec<R::Current>>
    where
        R::Current: HoldReason,
    {
        if self.version != R::CURRENT_VERSION {
            return Err(anyhow!("Held blob hold is stored under reason version {}, not {}", self.version, R::CURRENT_VERSION));
        }
        self.reasons.iter().map(|reason| Rkyv::deserialize_untrusted(reason)).collect()
    }

    fn decode(raw: &[u8]) -> Result<Self> {
        let Some((&version, rest)) = raw.split_first() else {
            return Err(anyhow!("Empty held blob hold"));
        };
        Ok(Self {
            version,
            key_len: decode_len(rest)?,
            reasons: Rkyv::deserialize_untrusted(&rest[2..])?,
        })
    }

    fn encode(&self) -> Result<Vec<u8>> {
        Ok([&[self.version][..], &encode_len(self.key_len)?, &Rkyv::serialize(&self.reasons)?].concat())
    }
}

fn encode_hold<R: Migrateable>(key_len: usize, reasons: &[R::Current]) -> Result<Vec<u8>>
where
    R::Current: HoldReason,
{
    StoredHold {
        version: R::CURRENT_VERSION,
        key_len,
        reasons: reasons.iter().map(Rkyv::serialize).collect::<Result<_>>()?,
    }
    .encode()
}
