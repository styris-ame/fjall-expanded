use std::array::TryFromSliceError;
use std::borrow::Cow;
use std::collections::HashSet;

use anyhow::Context;
use fjall::{KeyspaceCreateOptions, OptimisticTxDatabase, OptimisticTxKeyspace, OptimisticWriteTx, OwnedWriteBatch, Slice};
use log::info;
use migrateable::{MigrateDataKind, Migrateable, Version};

use crate::{IterExtensions, SpaceKey, ToKeySlice, encode_key_prefix};

pub(crate) const SCHEMA_MAP_KEYSPACE: &str = "__fjall_expanded_migrateable_schema";

#[derive(Clone)]
pub struct SchemaMapSpace {
    inner: OptimisticTxKeyspace,
    database: OptimisticTxDatabase,
}

#[derive(storekey::Encode, storekey::BorrowDecode, crate::SpaceKey)]
struct SchemaKey<'a> {
    key: Cow<'a, str>,
    schema_type: SchemaType,
    data_kind: u8,
    version: u8,
}

/// A space's key and value versions, as recorded or as the code has them
#[derive(PartialEq)]
pub(crate) struct SpaceSchema {
    pub keys: Vec<&'static Version>,
    pub values: Vec<&'static Version>,
}

impl SpaceSchema {
    /// Every version of `K` and `V`
    pub fn current<K: Migrateable, V: Migrateable>() -> Self {
        Self {
            keys: K::VERSIONS.iter().collect(),
            values: V::VERSIONS.iter().collect(),
        }
    }
}

/// The stored schema of a space that has passed validation, owned so it can
/// outlive the borrow of the [`SchemaMapSpace`] and travel into a deferred
/// migration. The two version fields are the highest key and value versions
/// found on disk, which bound how far back a migration has to scan.
///
/// `retired` says the store recorded versions the code no longer has. They're
/// below the highest on their side, so the open that recorded that one migrated
/// their data, and the schema write after migrating drops them.
pub(crate) struct ValidatedSchema {
    pub schema: SpaceSchema,
    pub stored_key_version: u8,
    pub stored_value_version: u8,
    pub retired: bool,
}

impl ValidatedSchema {
    fn new(schema: SpaceSchema, retired: bool) -> Self {
        let highest = |versions: &[&Version]| versions.iter().map(|version| version.number).max().unwrap_or(0);
        Self {
            stored_key_version: highest(&schema.keys),
            stored_value_version: highest(&schema.values),
            schema,
            retired,
        }
    }
}

/// One version as the schema map records it
struct Recorded {
    side: SchemaType,
    data_kind: u8,
    version: u8,
    hash: u128,
}

#[derive(Clone, Copy, PartialEq, storekey::Encode, storekey::BorrowDecode)]
#[repr(u8)]
enum SchemaType {
    Key,
    Value,
}

impl SchemaType {
    fn name(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Value => "value",
        }
    }
}

impl SchemaMapSpace {
    pub fn open(database: &OptimisticTxDatabase) -> fjall::Result<Self> {
        let keyspace = database.keyspace(SCHEMA_MAP_KEYSPACE, KeyspaceCreateOptions::default)?;
        Ok(Self {
            inner: keyspace,
            database: database.clone(),
        })
    }

    pub(crate) fn check_space_schema_and_insert_if_empty<K: Migrateable, V: Migrateable>(
        &self,
        key: &str,
    ) -> anyhow::Result<ValidatedSchema> {
        let mut tx = self.database.write_tx()?;

        let mut stored = Vec::new();
        for kv in tx.iter_prefixed(&self.database, &self.inner, encode_key_prefix(&key)?) {
            let (existing_key, existing_value) = kv?;
            let existing_key: SpaceKey<SchemaKey> = existing_key.into();
            let existing_key = existing_key.get();
            stored.push(Recorded {
                side: existing_key.schema_type,
                data_kind: existing_key.data_kind,
                version: existing_key.version,
                hash: u128::from_le_bytes(existing_value.as_ref().try_into().map_err(|e: TryFromSliceError| anyhow::anyhow!(e))?),
            });
        }

        let (mut keys, retired_keys) = check_recorded::<K>(key, SchemaType::Key, &stored)?;
        let (mut values, retired_values) = check_recorded::<V>(key, SchemaType::Value, &stored)?;

        let current = SpaceSchema::current::<K, V>();
        if keys.is_empty() {
            self.record(&mut tx, key, SchemaType::Key, &current.keys);
            keys = current.keys;
        }
        if values.is_empty() {
            self.record(&mut tx, key, SchemaType::Value, &current.values);
            values = current.values;
        }

        tx.commit()??;
        Ok(ValidatedSchema::new(
            SpaceSchema {
                keys,
                values,
            },
            retired_keys || retired_values,
        ))
    }

    /// Records the code's schema for the space after its migration, unless
    /// that's what `previous` already recorded with nothing retired, so a
    /// reopen that changed nothing writes nothing.
    pub(crate) fn update_space_schema<K: Migrateable, V: Migrateable>(
        &self,
        key: &str,
        previous: &ValidatedSchema,
    ) -> anyhow::Result<()> {
        let current = SpaceSchema::current::<K, V>();
        if !previous.retired && previous.schema == current {
            return Ok(());
        }
        self.write_space_schema(key, &current)
    }

    /// Records `schema` as the space's, in place of whatever it had
    pub(crate) fn write_space_schema(&self, key: &str, next: &SpaceSchema) -> anyhow::Result<()> {
        let mut tx = self.database.write_tx()?;
        for existing_key in
            tx.iter_keys_prefixed(&self.database, &self.inner, encode_key_prefix(&key)?).collect::<Result<Vec<_>, _>>()?
        {
            tx.remove(&self.inner, existing_key);
        }
        self.record(&mut tx, key, SchemaType::Key, &next.keys);
        self.record(&mut tx, key, SchemaType::Value, &next.values);
        tx.commit()??;
        self.database.persist(fjall::PersistMode::SyncAll)?;
        Ok(())
    }

    /// Every key and value version recorded for the space stored under `key`, read through `tx`.
    #[cfg(any(feature = "overseer", test))]
    pub(crate) fn recorded_versions(&self, tx: &impl crate::Readable, key: &str) -> anyhow::Result<(Vec<u8>, Vec<u8>)> {
        let mut keys = Vec::new();
        let mut values = Vec::new();
        for stored in tx.iter_keys_prefixed(&self.database, &self.inner, encode_key_prefix(&key)?) {
            let stored: SpaceKey<SchemaKey> = stored?.into();
            let stored = stored.get();
            if stored.key != key {
                continue;
            }
            match stored.schema_type {
                SchemaType::Key => keys.push(stored.version),
                SchemaType::Value => values.push(stored.version),
            }
        }
        Ok((keys, values))
    }

    pub(crate) fn remove_space(&self, key: &str) -> anyhow::Result<()> {
        let mut tx = self.database.write_tx()?;
        for existing_key in
            tx.iter_keys_prefixed(&self.database, &self.inner, encode_key_prefix(&key)?).collect::<Result<Vec<_>, _>>()?
        {
            tx.remove(&self.inner, existing_key);
        }
        tx.commit()??;
        Ok(())
    }

    fn record(&self, tx: &mut OptimisticWriteTx, space: &str, schema_type: SchemaType, versions: &[&'static Version]) {
        for version in versions {
            let key = SchemaKey {
                key: Cow::Borrowed(space),
                schema_type,
                data_kind: version.kind as u8,
                version: version.number,
            };
            tx.insert(&self.inner, key.to_slice(), version.hash.to_le_bytes());
        }
    }
}

/// The versions of `M` recorded on `side` of the space `space`, each checked against the code's,
/// and the ones the code has retired
fn check_recorded<M: Migrateable>(
    space: &str,
    side: SchemaType,
    stored: &[Recorded],
) -> anyhow::Result<(Vec<&'static Version>, bool)> {
    let stored = stored.iter().filter(|recorded| recorded.side == side);
    let highest = stored.clone().map(|recorded| recorded.version).max();
    let (name, side_name) = (M::NAME, side.name());
    let mut versions = Vec::new();
    let mut retired = false;
    for recorded in stored {
        let number = recorded.version;
        let Some(version) = M::version(number) else {
            if Some(number) < highest {
                info!("Dropping retired V{number} of `{name}` from the schema of '{space}' {side_name}s");
                retired = true;
                continue;
            }
            anyhow::bail!(
                "The store holds `{space}` {side_name}s at V{number} of `{name}`, but the code no longer has a V{number}. \
                 Restore it, or open the store once with a release that migrates it."
            );
        };
        if recorded.data_kind != version.kind as u8 {
            let stored_kind = MigrateDataKind::from_repr(recorded.data_kind)
                .map_or_else(|| format!("an unknown kind ({})", recorded.data_kind), |kind| format!("{kind:?}"));
            anyhow::bail!(
                "`{name}` V{number} (`{space}`, {side_name}) was stored as {stored_kind} but is now {:?}. Put it back \
                 and add a new version with a migration.",
                version.kind
            );
        }
        if version.hash != recorded.hash {
            anyhow::bail!(
                "`{name}` V{number} (`{space}`, {side_name}) no longer matches the store: stored {:#x}, now {:#x}. Put \
                 it back and add a new version with a migration. In development, recreating the store also works.",
                recorded.hash,
                version.hash
            );
        }
        versions.push(version);
    }
    // The map orders them by data kind first, and they're compared with the code's, which go by number
    versions.sort_by_key(|version| version.number);
    Ok((versions, retired))
}

/// Migrates a space whose keys start with their key version then their value
/// version, as the rkyv, store and alias spaces' do, then records the code's
/// schema for it. Only the highest recorded version of each side can still
/// hold data, since the open that recorded it migrated everything below.
pub(crate) fn migrate_versioned_space<K: Migrateable, V: Migrateable>(
    database: &OptimisticTxDatabase,
    keyspace: &OptimisticTxKeyspace,
    space_name: &str,
    schema: &ValidatedSchema,
    schema_map: &SchemaMapSpace,
) -> anyhow::Result<()> {
    const BATCH_SIZE: usize = 1024 * 1024 * 64;

    // Reads up to a batch of entries under `prefix`. Each batch reads afresh, since a migrated entry
    // moves out from under it.
    let batch = |prefix: &[u8]| -> anyhow::Result<Vec<(Slice, Slice)>> {
        let mut size = 0;
        let mut results = Vec::with_capacity(1024);
        for kv in database.read_tx().iter_prefixed(database, keyspace, prefix) {
            let (key, value) = kv?;
            size += (1024 * 16) + (key.len() + value.len());
            results.push((key, value));
            if size >= BATCH_SIZE {
                break;
            }
        }
        Ok(results)
    };

    let key_version = schema.stored_key_version;
    if key_version < K::CURRENT_VERSION {
        for pass in 0.. {
            let results = batch(&[key_version])?;
            if results.is_empty() {
                break;
            }
            if pass == 0 {
                info!("Migrating keys in '{space_name}' from version {key_version} to {}", K::CURRENT_VERSION);
            }
            let mut tx = OwnedWriteBatch::with_capacity(database.inner().clone(), results.len() * 2);
            let mut new_keys = HashSet::with_capacity(results.len());
            for (key, mut value) in results {
                if key[1] != V::CURRENT_VERSION {
                    value = V::migrate(key[1], &value).with_context(|| migrating(space_name, &key))?.into();
                }
                let migrated = K::migrate(key_version, &key[2..]).with_context(|| migrating(space_name, &key))?;
                let new_key = [&[K::CURRENT_VERSION, V::CURRENT_VERSION][..], &migrated].concat();
                if !new_keys.insert(new_key.clone()) || keyspace.contains_key(&new_key)? {
                    anyhow::bail!(
                        "{}: `{}` V{key_version} → V{} maps two keys onto the same one, which would lose one's value",
                        migrating(space_name, &key),
                        K::NAME,
                        K::CURRENT_VERSION
                    );
                }
                tx.remove(keyspace.inner(), key);
                tx.insert(keyspace.inner(), new_key, value);
            }
            tx.commit()?;
            crate::wait_for_write_buffer(database.inner());
        }
    }

    let value_version = schema.stored_value_version;
    if value_version < V::CURRENT_VERSION {
        for pass in 0.. {
            let results = batch(&[K::CURRENT_VERSION, value_version])?;
            if results.is_empty() {
                break;
            }
            if pass == 0 {
                info!("Migrating values in '{space_name}' from version {value_version} to {}", V::CURRENT_VERSION);
            }
            let mut tx = OwnedWriteBatch::with_capacity(database.inner().clone(), results.len() * 2);
            for (key, value) in results {
                let mut new_key = key.to_vec();
                new_key[1] = V::CURRENT_VERSION;
                let new_value = V::migrate(value_version, &value).with_context(|| migrating(space_name, &key))?;
                tx.remove(keyspace.inner(), key);
                tx.insert(keyspace.inner(), new_key, new_value);
            }
            tx.commit()?;
            crate::wait_for_write_buffer(database.inner());
        }
    }

    schema_map.update_space_schema::<K, V>(space_name, schema)
}

/// Names the space and the start of an entry's key, in hex, in a migration error
pub(crate) fn migrating(space: &str, key: &[u8]) -> String {
    let shown: String = key.iter().take(64).map(|byte| format!("{byte:02x}")).collect();
    let more = if key.len() > 64 {
        "…"
    } else {
        ""
    };
    format!("migrating `{space}` at key {shown}{more}")
}

#[cfg(test)]
mod tests {
    use anyhow::Result;
    use fjall::PersistMode;
    use migrateable::{HashedTypeDef, KeyType, MigrateFrom, MigrateResult, RkyvType, Type};

    use super::*;
    use crate::{ManagedDatabaseConfig, Readable, SpaceOptions, VersionedRkyvSpace, namespaced, open_managed_database};

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, HashedTypeDef)]
    #[cfg_attr(feature = "overseer", derive(zerompk::ToMessagePack, zerompk::FromMessagePack, specta::Type))]
    struct ThingV1 {
        name: String,
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, HashedTypeDef)]
    #[cfg_attr(feature = "overseer", derive(zerompk::ToMessagePack, zerompk::FromMessagePack, specta::Type))]
    struct ThingV2 {
        name: String,
        count: u32,
    }

    #[derive(Migrateable)]
    enum Id {
        V1(Type<[u8; 16]>),
    }

    #[derive(Migrateable)]
    enum Ids {
        V1(Type<[u8; 16]>),
        V2(Type<[u8; 16]>),
    }

    impl MigrateFrom<[u8; 16], Ids, 2> for [u8; 16] {
        fn migrate_from(prev: [u8; 16]) -> MigrateResult<Self> {
            Ok(prev)
        }
    }

    /// Its versions' data kinds sort the other way round from their numbers
    #[derive(Migrateable)]
    enum MixedId {
        V1(KeyType<u32>),
        V2(Type<[u8; 16]>),
    }

    impl MigrateFrom<u32, MixedId, 2> for [u8; 16] {
        fn migrate_from(prev: u32) -> MigrateResult<Self> {
            let mut id = [0; 16];
            id[..4].copy_from_slice(&prev.to_be_bytes());
            Ok(id)
        }
    }

    /// `Ids` with its V1 retired
    #[derive(Migrateable)]
    enum RetiredId {
        V2(Type<[u8; 16]>),
    }

    #[derive(Migrateable)]
    enum OnlyV1 {
        V1(RkyvType<ThingV1>),
    }

    #[derive(Migrateable)]
    enum Both {
        V1(RkyvType<ThingV1>),
        V2(RkyvType<ThingV2>),
    }

    impl MigrateFrom<ThingV1, Both, 2> for ThingV2 {
        fn migrate_from(prev: ThingV1) -> MigrateResult<Self> {
            Ok(Self {
                name: prev.name,
                count: 0,
            })
        }
    }

    /// `Both` with its V1 retired
    #[derive(Migrateable)]
    enum Retired {
        V2(RkyvType<ThingV2>),
    }

    /// `OnlyV1` with its V1 edited in place
    #[derive(Migrateable)]
    enum Edited {
        V1(RkyvType<ThingV2>),
    }

    #[derive(Migrateable)]
    enum Failing {
        V1(RkyvType<ThingV1>),
        V2(RkyvType<ThingV2>),
    }

    impl MigrateFrom<ThingV1, Failing, 2> for ThingV2 {
        fn migrate_from(prev: ThingV1) -> MigrateResult<Self> {
            anyhow::bail!("no count for {}", prev.name)
        }
    }

    macro_rules! open {
        ($dir:expr, $value:ty) => {
            open!($dir, Id, $value)
        };
        ($dir:expr, $key:ty, $value:ty) => {
            open_managed_database(ManagedDatabaseConfig::new($dir).temporary(false), |init| {
                let mut group = init.group("things");
                let space = VersionedRkyvSpace::<$key, $value>::stage_open(&mut group, "data", SpaceOptions::default())?;
                Ok((space, group.schema_map().clone()))
            })
        };
    }

    /// The error opening the store at `dir`, with its whole chain
    macro_rules! open_error {
        ($dir:expr, $($types:ty),+) => {
            format!("{:#}", open!($dir, $($types),+).err().expect("the open fails"))
        };
    }

    fn space() -> String {
        namespaced("things", "data")
    }

    fn recorded(schema_map: &SchemaMapSpace, tx: &impl Readable) -> Result<(Vec<u8>, Vec<u8>)> {
        schema_map.recorded_versions(tx, &space())
    }

    #[test]
    fn a_retired_version_is_accepted_and_pruned_on_either_side() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let id = [1; 16];
        {
            let db = open!(dir.path(), Ids, Both)?;
            let mut tx = db.write_tx()?;
            db.state().0.insert(
                &mut tx,
                id,
                ThingV2 {
                    name: "a".into(),
                    count: 1,
                },
            )?;
            tx.commit()??;
            assert_eq!(recorded(&db.state().1, &db.read_tx())?, (vec![1, 2], vec![1, 2]));
            db.persist(PersistMode::SyncAll)?;
        }

        {
            let db = open!(dir.path(), RetiredId, Retired)?;
            assert_eq!(recorded(&db.state().1, &db.read_tx())?, (vec![2], vec![2]));
            assert!(db.state().0.get(&db.read_tx(), id)?.is_some());
            db.persist(PersistMode::SyncAll)?;
        }

        // Pruned, so the next open finds nothing left to retire
        let db = open!(dir.path(), RetiredId, Retired)?;
        assert_eq!(recorded(&db.state().1, &db.read_tx())?, (vec![2], vec![2]));
        Ok(())
    }

    #[test]
    fn the_highest_recorded_version_cant_be_retired() -> Result<()> {
        let refused = |side: &str, version: u8, name: &str| {
            format!(
                "The store holds `{}` {side}s at V{version} of `{name}`, but the code no longer has a V{version}. \
                 Restore it, or open the store once with a release that migrates it.",
                space()
            )
        };

        // Recorded only at V1, which the code dropped
        let dir = tempfile::tempdir()?;
        open!(dir.path(), OnlyV1)?.persist(PersistMode::SyncAll)?;
        let error = open_error!(dir.path(), Retired);
        assert!(error.contains(&refused("value", 1, "Retired")), "{error}");
        // The refused open left the store as it was
        open!(dir.path(), OnlyV1)?.persist(PersistMode::SyncAll)?;

        // V2 dropped and V1 kept, which can't be read as V2's data
        let dir = tempfile::tempdir()?;
        open!(dir.path(), Ids, Both)?.persist(PersistMode::SyncAll)?;
        let error = open_error!(dir.path(), Ids, OnlyV1);
        assert!(error.contains(&refused("value", 2, "OnlyV1")), "{error}");
        let error = open_error!(dir.path(), Id, Both);
        assert!(error.contains(&refused("key", 2, "Id")), "{error}");
        Ok(())
    }

    #[test]
    fn a_reopen_matches_the_code_whatever_its_versions_kinds() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let db = open!(dir.path(), MixedId, OnlyV1)?;
        let validated = db.state().1.check_space_schema_and_insert_if_empty::<MixedId, OnlyV1>(&space())?;
        assert!(!validated.retired && validated.schema == SpaceSchema::current::<MixedId, OnlyV1>());
        Ok(())
    }

    #[test]
    fn a_hash_conflict_names_the_enum_version_and_hashes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        open!(dir.path(), OnlyV1)?.persist(PersistMode::SyncAll)?;

        let error = open_error!(dir.path(), Edited);
        let wanted = format!(
            "`Edited` V1 (`{}`, value) no longer matches the store: stored {:#x}, now {:#x}.",
            space(),
            ThingV1::TYPE_HASH,
            ThingV2::TYPE_HASH
        );
        assert!(error.contains(&wanted), "{error}");
        Ok(())
    }

    #[test]
    fn a_migration_error_names_the_space_and_key() -> Result<()> {
        let dir = tempfile::tempdir()?;
        {
            let db = open!(dir.path(), OnlyV1)?;
            let mut tx = db.write_tx()?;
            db.state().0.insert(
                &mut tx,
                [7; 16],
                ThingV1 {
                    name: "a".into(),
                },
            )?;
            tx.commit()??;
            db.persist(PersistMode::SyncAll)?;
        }

        let error = open_error!(dir.path(), Failing);
        // The key's own version, then its value's, then the id
        let key = format!("0101{}", "07".repeat(16));
        assert!(error.contains(&format!("migrating `{}` at key {key}", space())), "{error}");
        assert!(error.contains("`Failing` V1 → V2"), "{error}");
        assert!(error.contains("no count for a"), "{error}");
        Ok(())
    }

    #[test]
    fn a_long_key_is_cut_short() {
        assert_eq!(migrating("s", &[0xab; 70]), format!("migrating `s` at key {}…", "ab".repeat(64)));
    }
}
