use std::marker::PhantomData;
use std::ops::RangeBounds;

use anyhow::{Result, anyhow};
use fjall::{Slice, UserValue};
use migrateable::MigrateDataKind;
use migrateable::Migrateable;

use crate::SchemaMapSpace;
use crate::schema_map_space::{ValidatedSchema, migrate_versioned_space};
use crate::versioned_key::VersionedKeyRef;
use crate::versioned_key::{make_versioned_prefix, make_versioned_range};
use crate::versioned_key_slice::ToVersionedKeySlice;
use crate::{AliasGuard, ReturnType};

use fjall::{Iter, OptimisticTxDatabase, OptimisticTxKeyspace, OptimisticWriteTx};

use crate::managed_database::{SpaceGroup, SpaceOptions};
use crate::{KeySource, OverseerKey, Readable, VersionedKey, WriteTxExtensions};

// ── VersionedAliasSpace struct ──────────────────────────────────────────────────

pub struct VersionedAliasSpace<K: Migrateable, V: Migrateable>
where
    K::Current: KeySource<K::Current>,
    V::Current: KeySource<V::Current>,
{
    inner: OptimisticTxKeyspace,
    database: OptimisticTxDatabase,
    _marker: PhantomData<fn() -> (K, V)>,
}

impl<K, V> Clone for VersionedAliasSpace<K, V>
where
    K: Migrateable,
    K::Current: KeySource<K::Current>,
    V: Migrateable,
    V::Current: KeySource<V::Current>,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            database: self.database.clone(),
            _marker: PhantomData,
        }
    }
}

#[cfg(feature = "overseer")]
impl<K, V> crate::overseer::SpaceHandle for VersionedAliasSpace<K, V>
where
    K: Migrateable,
    K::Current: KeySource<K::Current>,
    V: Migrateable,
    V::Current: KeySource<V::Current>,
{
    fn primary_keyspace(&self) -> &str {
        crate::overseer::keyspace_name(&self.inner)
    }
}

// ── Constructors ───────────────────────────────────────────────────────

impl<K, V> VersionedAliasSpace<K, V>
where
    K: Migrateable + 'static,
    K::Current: KeySource<K::Current> + OverseerKey,
    V: Migrateable + 'static,
    V::Current: KeySource<V::Current> + OverseerKey,
{
    /// Opens the keyspace and validates its stored schema against the current
    /// types, returning the live space with its data migration queued to run
    /// after every space has validated. Validation reads only, so a schema
    /// mismatch here leaves the store untouched.
    pub fn stage_open(group: &mut SpaceGroup, name: impl AsRef<str>, options: SpaceOptions) -> Result<Self> {
        let (space, full_name, validated, schema_map) = Self::open_and_validate(group, &name, options)?;
        let migrator = space.clone();
        group.defer_migration(move || {
            migrate_versioned_space::<K, V>(&migrator.database, &migrator.inner, &full_name, &validated, &schema_map)
        });
        #[cfg(feature = "overseer")]
        group.register(name, crate::overseer::Registration::versioned_alias::<K, V>(&space.inner))?;
        Ok(space)
    }

    fn open_and_validate(
        group: &mut SpaceGroup,
        name: impl AsRef<str>,
        options: SpaceOptions,
    ) -> Result<(Self, String, ValidatedSchema, SchemaMapSpace)> {
        if K::CURRENT_DATA_KIND != MigrateDataKind::Key && K::CURRENT_DATA_KIND != MigrateDataKind::Bytes {
            return Err(anyhow!("Migrateable keys for `VersionedAliasSpace` must use the `Type` or `KeyType` data kind"));
        }

        let full_name = group.full_name(name);
        let keyspace = group.open_keyspace(full_name.clone(), options)?;
        let database = group.database().clone();

        let space = Self {
            inner: keyspace,
            database,
            _marker: PhantomData,
        };
        let validated = group.schema_map().check_space_schema_and_insert_if_empty::<K, V>(&full_name)?;
        let schema_map = group.schema_map().clone();
        Ok((space, full_name, validated, schema_map))
    }
}

// ── Read methods (Readable + IterExtensions mirrors) ───────────────────

impl<K, V> VersionedAliasSpace<K, V>
where
    K: Migrateable,
    K::Current: KeySource<K::Current>,
    V: Migrateable,
    V::Current: KeySource<V::Current>,
{
    // ── Readable mirrors ───────────────────────────────────────────

    pub fn get<'kc>(
        &self,
        tx: &impl Readable,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
    {
        match tx.get(&self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))? {
            Some(v) => Ok(Some(v.into())),
            None => Ok(None),
        }
    }

    pub fn contains_key<'kc>(
        &self,
        tx: &impl Readable,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
    ) -> fjall::Result<bool>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
    {
        tx.contains_key(&self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))
    }

    pub fn iter(&self, tx: &impl Readable) -> impl Iterator<Item = Result<(VersionedKey<K::Current>, VersionedKey<V::Current>)>> {
        tx.iter(&self.database, &self.inner).map(|guard| {
            let (key, value) = guard.into_inner()?;
            Ok((key.into(), value.into()))
        })
    }

    pub fn is_empty(&self, tx: &impl Readable) -> fjall::Result<bool> {
        tx.is_empty(&self.database, &self.inner)
    }

    pub fn len(&self, tx: &impl Readable) -> fjall::Result<usize> {
        tx.len(&self.database, &self.inner)
    }

    pub fn size_of<'kc>(
        &self,
        tx: &impl Readable,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
    ) -> fjall::Result<Option<u32>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
    {
        tx.size_of(&self.database, &self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))
    }

    pub fn first_key_value(&self, tx: &impl Readable) -> Option<AliasGuard<K::Current, V::Current>> {
        tx.first_key_value(&self.inner).map(AliasGuard::new)
    }

    pub fn last_key_value(&self, tx: &impl Readable) -> Option<AliasGuard<K::Current, V::Current>> {
        tx.last_key_value(&self.inner).map(AliasGuard::new)
    }

    // ── IterExtensions mirrors ─────────────────────────────────────

    pub fn iter_guarded(&self, tx: &impl Readable) -> impl Iterator<Item = AliasGuard<K::Current, V::Current>> {
        tx.iter(&self.database, &self.inner).map(AliasGuard::new)
    }

    pub fn iter_keys(&self, tx: &impl Readable) -> impl Iterator<Item = Result<VersionedKey<K::Current>>> {
        tx.iter(&self.database, &self.inner).map(|guard| Ok(guard.key()?.into()))
    }

    pub fn iter_values(&self, tx: &impl Readable) -> impl Iterator<Item = Result<VersionedKey<V::Current>>> {
        tx.iter(&self.database, &self.inner).map(|guard| {
            let raw = guard.value()?;
            Ok(raw.into())
        })
    }

    pub fn iter_prefixed<P: AsRef<[u8]>>(
        &self,
        tx: &impl Readable,
        prefix: P,
    ) -> impl Iterator<Item = Result<(VersionedKey<K::Current>, VersionedKey<V::Current>)>> {
        tx.prefix(&self.database, &self.inner, make_versioned_prefix(K::CURRENT_VERSION, V::CURRENT_VERSION, prefix))
            .map(|guard| {
                let (key, value) = guard.into_inner()?;
                Ok((key.into(), value.into()))
            })
    }

    pub fn iter_guarded_prefixed<P: AsRef<[u8]>>(
        &self,
        tx: &impl Readable,
        prefix: P,
    ) -> impl Iterator<Item = AliasGuard<K::Current, V::Current>> {
        tx.prefix(&self.database, &self.inner, make_versioned_prefix(K::CURRENT_VERSION, V::CURRENT_VERSION, prefix))
            .map(AliasGuard::new)
    }

    pub fn iter_keys_prefixed<P: AsRef<[u8]>>(
        &self,
        tx: &impl Readable,
        prefix: P,
    ) -> impl Iterator<Item = Result<VersionedKey<K::Current>>> {
        tx.prefix(&self.database, &self.inner, make_versioned_prefix(K::CURRENT_VERSION, V::CURRENT_VERSION, prefix))
            .map(|guard| Ok(guard.key()?.into()))
    }

    pub fn iter_values_prefixed<P: AsRef<[u8]>>(
        &self,
        tx: &impl Readable,
        prefix: P,
    ) -> impl Iterator<Item = Result<VersionedKey<V::Current>>> {
        tx.prefix(&self.database, &self.inner, make_versioned_prefix(K::CURRENT_VERSION, V::CURRENT_VERSION, prefix))
            .map(|guard| {
                let raw = guard.value()?;
                Ok(raw.into())
            })
    }

    pub fn iter_guarded_rev(&self, tx: &impl Readable) -> impl Iterator<Item = AliasGuard<K::Current, V::Current>> {
        tx.iter(&self.database, &self.inner).rev().map(AliasGuard::new)
    }

    pub fn iter_keys_rev(&self, tx: &impl Readable) -> impl Iterator<Item = Result<VersionedKey<K::Current>>> {
        tx.iter(&self.database, &self.inner).rev().map(|guard| Ok(guard.key()?.into()))
    }

    pub fn iter_values_rev(&self, tx: &impl Readable) -> impl Iterator<Item = Result<VersionedKey<V::Current>>> {
        tx.iter(&self.database, &self.inner).rev().map(|guard| {
            let raw = guard.value()?;
            Ok(raw.into())
        })
    }

    pub fn iter_prefixed_rev<P: AsRef<[u8]>>(
        &self,
        tx: &impl Readable,
        prefix: P,
    ) -> impl Iterator<Item = Result<(VersionedKey<K::Current>, VersionedKey<V::Current>)>> {
        tx.prefix(&self.database, &self.inner, make_versioned_prefix(K::CURRENT_VERSION, V::CURRENT_VERSION, prefix))
            .rev()
            .map(|guard| {
                let (key, value) = guard.into_inner()?;
                Ok((key.into(), value.into()))
            })
    }

    pub fn iter_guarded_prefixed_rev<P: AsRef<[u8]>>(
        &self,
        tx: &impl Readable,
        prefix: P,
    ) -> impl Iterator<Item = AliasGuard<K::Current, V::Current>> {
        tx.prefix(&self.database, &self.inner, make_versioned_prefix(K::CURRENT_VERSION, V::CURRENT_VERSION, prefix))
            .rev()
            .map(AliasGuard::new)
    }

    pub fn iter_keys_prefixed_rev<P: AsRef<[u8]>>(
        &self,
        tx: &impl Readable,
        prefix: P,
    ) -> impl Iterator<Item = Result<VersionedKey<K::Current>>> {
        tx.prefix(&self.database, &self.inner, make_versioned_prefix(K::CURRENT_VERSION, V::CURRENT_VERSION, prefix))
            .rev()
            .map(|guard| Ok(guard.key()?.into()))
    }

    pub fn iter_values_prefixed_rev<P: AsRef<[u8]>>(
        &self,
        tx: &impl Readable,
        prefix: P,
    ) -> impl Iterator<Item = Result<VersionedKey<V::Current>>> {
        tx.prefix(&self.database, &self.inner, make_versioned_prefix(K::CURRENT_VERSION, V::CURRENT_VERSION, prefix))
            .rev()
            .map(|guard| {
                let raw = guard.value()?;
                Ok(raw.into())
            })
    }

    // ── Range scans ────────────────────────────────────────────────
    //
    // Bounds are over keys as they're encoded, without the version prefix, which
    // is added here like the prefixed scans add it.

    fn stored_range<RK: AsRef<[u8]>, R: RangeBounds<RK>>(&self, tx: &impl Readable, range: R) -> Iter {
        tx.range(&self.database, &self.inner, make_versioned_range(K::CURRENT_VERSION, V::CURRENT_VERSION, range))
    }

    pub fn range<RK: AsRef<[u8]>, R: RangeBounds<RK>>(
        &self,
        tx: &impl Readable,
        range: R,
    ) -> impl Iterator<Item = Result<(VersionedKey<K::Current>, VersionedKey<V::Current>)>> {
        self.stored_range(tx, range).map(|guard| {
            let (key, value) = guard.into_inner()?;
            Ok((key.into(), value.into()))
        })
    }

    pub fn range_guarded<RK: AsRef<[u8]>, R: RangeBounds<RK>>(
        &self,
        tx: &impl Readable,
        range: R,
    ) -> impl Iterator<Item = AliasGuard<K::Current, V::Current>> {
        self.stored_range(tx, range).map(AliasGuard::new)
    }

    pub fn range_keys<RK: AsRef<[u8]>, R: RangeBounds<RK>>(
        &self,
        tx: &impl Readable,
        range: R,
    ) -> impl Iterator<Item = Result<VersionedKey<K::Current>>> {
        self.stored_range(tx, range).map(|guard| Ok(guard.key()?.into()))
    }

    pub fn range_values<RK: AsRef<[u8]>, R: RangeBounds<RK>>(
        &self,
        tx: &impl Readable,
        range: R,
    ) -> impl Iterator<Item = Result<VersionedKey<V::Current>>> {
        self.stored_range(tx, range).map(|guard| {
            let raw = guard.value()?;
            Ok(raw.into())
        })
    }

    pub fn range_rev<RK: AsRef<[u8]>, R: RangeBounds<RK>>(
        &self,
        tx: &impl Readable,
        range: R,
    ) -> impl Iterator<Item = Result<(VersionedKey<K::Current>, VersionedKey<V::Current>)>> {
        self.stored_range(tx, range).rev().map(|guard| {
            let (key, value) = guard.into_inner()?;
            Ok((key.into(), value.into()))
        })
    }

    pub fn range_guarded_rev<RK: AsRef<[u8]>, R: RangeBounds<RK>>(
        &self,
        tx: &impl Readable,
        range: R,
    ) -> impl Iterator<Item = AliasGuard<K::Current, V::Current>> {
        self.stored_range(tx, range).rev().map(AliasGuard::new)
    }

    pub fn range_keys_rev<RK: AsRef<[u8]>, R: RangeBounds<RK>>(
        &self,
        tx: &impl Readable,
        range: R,
    ) -> impl Iterator<Item = Result<VersionedKey<K::Current>>> {
        self.stored_range(tx, range).rev().map(|guard| Ok(guard.key()?.into()))
    }

    pub fn range_values_rev<RK: AsRef<[u8]>, R: RangeBounds<RK>>(
        &self,
        tx: &impl Readable,
        range: R,
    ) -> impl Iterator<Item = Result<VersionedKey<V::Current>>> {
        self.stored_range(tx, range).rev().map(|guard| {
            let raw = guard.value()?;
            Ok(raw.into())
        })
    }
}

// ── Write methods ───────────────────────────────────────────

impl<K, V> VersionedAliasSpace<K, V>
where
    K: Migrateable,
    K::Current: KeySource<K::Current>,
    V: Migrateable,
    V::Current: KeySource<V::Current> + ToVersionedKeySlice<V::Current>,
{
    // ── Base write methods ─────────────────────────────────────────

    pub fn insert<'kc, 'vc>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        value: impl ToVersionedKeySlice<V::CurrentLifetimed<'vc>>,
    ) -> Result<()>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
        V::CurrentLifetimed<'vc>: KeySource<V::CurrentLifetimed<'vc>>,
    {
        let raw: Slice = value.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION);
        tx.insert(&self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION), raw);
        Ok(())
    }

    pub fn remove<'kc>(&self, tx: &mut OptimisticWriteTx, key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>)
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
    {
        tx.remove(&self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION));
    }

    pub fn take<'kc>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
    {
        match tx.take(&self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))? {
            Some(raw) => Ok(Some(raw.into())),
            None => Ok(None),
        }
    }

    pub fn update_fetch<'kc, F: FnOnce(Option<VersionedKeyRef<V::Current>>) -> Option<V::Current>>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        f: F,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
    {
        let result =
            tx.update_fetch(&self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION), |old: Option<&UserValue>| {
                let typed_old: Option<VersionedKeyRef<V::Current>> = old.map(|v| v.into());

                f(typed_old).map(|new_val| new_val.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))
            })?;

        Ok(result.map(|slice| slice.into()))
    }

    pub fn fetch_update<'kc, F: FnOnce(Option<VersionedKeyRef<V::Current>>) -> Option<V::Current>>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        f: F,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
    {
        let result =
            tx.fetch_update(&self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION), |old: Option<&UserValue>| {
                let typed_old: Option<VersionedKeyRef<V::Current>> = old.map(|v| v.into());

                f(typed_old).map(|new_val| new_val.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))
            })?;

        Ok(result.map(|slice| slice.into()))
    }

    // ── WriteTxExtensions mirrors ──────────────────────────────────

    pub fn update<'kc, 'vc>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        value: Option<impl ToVersionedKeySlice<V::CurrentLifetimed<'vc>>>,
        return_type: ReturnType,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
        V::CurrentLifetimed<'vc>: KeySource<V::CurrentLifetimed<'vc>>,
    {
        let raw_value: Option<Slice> = value.map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION));
        let result = tx.update(&self.inner, key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION), raw_value, return_type)?;
        Ok(result.map(|slice| slice.into()))
    }

    pub fn update_with<'kc, F>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        update: F,
        return_type: ReturnType,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
        F: FnOnce(VersionedKeyRef<V::Current>) -> Option<V::Current>,
    {
        let result = tx.update_with(
            &self.inner,
            key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION),
            |old_value: &UserValue| -> Option<Slice> {
                let typed: VersionedKeyRef<V::Current> = old_value.into();
                update(typed).map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))
            },
            return_type,
        )?;
        Ok(result.map(|slice| slice.into()))
    }

    pub fn try_update_with<'kc, F>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        update: F,
        return_type: ReturnType,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
        F: FnOnce(VersionedKeyRef<V::Current>) -> Result<Option<V::Current>>,
    {
        let result = tx.try_update_with(
            &self.inner,
            key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION),
            |old_value: &UserValue| -> Result<Option<Slice>> {
                let typed: VersionedKeyRef<V::Current> = old_value.into();
                Ok(update(typed)?.map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION)))
            },
            return_type,
        )?;
        Ok(result.map(|slice| slice.into()))
    }

    pub fn update_or_insert<'kc, 'vc, F>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        update: F,
        value: Option<impl ToVersionedKeySlice<V::CurrentLifetimed<'vc>>>,
        return_type: ReturnType,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
        V::CurrentLifetimed<'vc>: KeySource<V::CurrentLifetimed<'vc>>,
        F: FnOnce(VersionedKeyRef<V::Current>) -> Option<V::Current>,
    {
        let raw_fallback: Option<Slice> = value.map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION));
        let result = tx.update_or_insert(
            &self.inner,
            key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION),
            |old_value: &UserValue| -> Option<Slice> {
                let typed: VersionedKeyRef<V::Current> = old_value.into();
                update(typed).map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))
            },
            raw_fallback,
            return_type,
        )?;
        Ok(result.map(|slice| slice.into()))
    }

    pub fn update_or_insert_with<'kc, F1, F2>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        update: F1,
        insert: F2,
        return_type: ReturnType,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
        F1: FnOnce(VersionedKeyRef<V::Current>) -> Option<V::Current>,
        F2: FnOnce() -> Option<V::Current>,
    {
        let result = tx.update_or_insert_with(
            &self.inner,
            key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION),
            |old_value: &UserValue| -> Option<Slice> {
                let typed: VersionedKeyRef<V::Current> = old_value.into();
                update(typed).map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))
            },
            || -> Option<Slice> { insert().map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION)) },
            return_type,
        )?;
        Ok(result.map(|slice| slice.into()))
    }

    pub fn try_update_or_insert<'kc, 'vc, F>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        update: F,
        value: Option<impl ToVersionedKeySlice<V::CurrentLifetimed<'vc>>>,
        return_type: ReturnType,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
        V::CurrentLifetimed<'vc>: KeySource<V::CurrentLifetimed<'vc>>,
        F: FnOnce(VersionedKeyRef<V::Current>) -> Result<Option<V::Current>>,
    {
        let raw_fallback: Option<Slice> = value.map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION));
        let result = tx.try_update_or_insert(
            &self.inner,
            key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION),
            |old_value: &UserValue| -> Result<Option<Slice>> {
                let typed: VersionedKeyRef<V::Current> = old_value.into();
                Ok(update(typed)?.map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION)))
            },
            raw_fallback,
            return_type,
        )?;
        Ok(result.map(|slice| slice.into()))
    }

    pub fn try_update_or_insert_with<'kc, F1, F2>(
        &self,
        tx: &mut OptimisticWriteTx,
        key: impl ToVersionedKeySlice<K::CurrentLifetimed<'kc>>,
        update: F1,
        insert: F2,
        return_type: ReturnType,
    ) -> Result<Option<VersionedKey<V::Current>>>
    where
        K::CurrentLifetimed<'kc>: KeySource<K::CurrentLifetimed<'kc>>,
        F1: FnOnce(VersionedKeyRef<V::Current>) -> Result<Option<V::Current>>,
        F2: FnOnce() -> Result<Option<V::Current>>,
    {
        let result = tx.try_update_or_insert_with(
            &self.inner,
            key.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION),
            |old_value: &UserValue| -> Result<Option<Slice>> {
                let typed: VersionedKeyRef<V::Current> = old_value.into();
                Ok(update(typed)?.map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION)))
            },
            || -> Result<Option<Slice>> { Ok(insert()?.map(|v| v.to_slice(K::CURRENT_VERSION, V::CURRENT_VERSION))) },
            return_type,
        )?;
        Ok(result.map(|slice| slice.into()))
    }
}
