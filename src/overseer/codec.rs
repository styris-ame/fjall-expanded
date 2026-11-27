use std::any::Any;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use anyhow::{Result, anyhow};
use easy_rkyv::Rkyv;
use fjall::{OptimisticTxKeyspace, OptimisticWriteTx, Snapshot};
use migrateable::Migrateable;
use rkyv::api::high::{HighDeserializer, HighSerializer, HighValidator};
use rkyv::bytecheck::CheckBytes;
use rkyv::ser::allocator::ArenaHandle;
use rkyv::{Archive, Deserialize, Portable, Serialize, rancor};
use zerompk::Value;

use crate::large_blob_space::BlobManifest;
use crate::overseer::catalog::sealed::KeyCodec;
use crate::overseer::catalog::{
    OverseerKey, OverseerStoreValue, OverseerValue, Registration, SpaceKind, SpaceTypes, TypeSlot, from_value, keyspace_name,
    to_value,
};
use crate::{HeldBlobSpace, HoldReason, KeySource, LargeBlobReader, LargeBlobSpace, Readable, Variant};

/// What rkyv needs to check and rebuild a stored value. Every type the rkyv spaces accept has it.
pub(crate) trait RkyvValue:
    Archive<
        Archived: Portable
                      + Deserialize<Self, HighDeserializer<rancor::Error>>
                      + for<'a> CheckBytes<HighValidator<'a, rancor::Error>>,
    > + for<'a> Serialize<HighSerializer<Vec<u8>, ArenaHandle<'a>, rancor::Error>>
    + Sized
{
}

impl<T> RkyvValue for T where
    T: Archive<
            Archived: Portable
                          + Deserialize<T, HighDeserializer<rancor::Error>>
                          + for<'a> CheckBytes<HighValidator<'a, rancor::Error>>,
        > + for<'a> Serialize<HighSerializer<Vec<u8>, ArenaHandle<'a>, rancor::Error>>
{
}

/// The version bytes in front of each stored key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PrefixLayout {
    None,
    KeyValueVersion {
        key: u8,
        value: u8,
    },
    KeyVersion {
        key: u8,
    },
}

impl PrefixLayout {
    fn versioned<K: Migrateable, V: Migrateable>() -> Self {
        Self::KeyValueVersion {
            key: K::CURRENT_VERSION,
            value: V::CURRENT_VERSION,
        }
    }

    fn key_versioned<K: Migrateable>() -> Self {
        Self::KeyVersion {
            key: K::CURRENT_VERSION,
        }
    }

    /// The prefix the current versions are stored under.
    pub(crate) fn current(self) -> Vec<u8> {
        match self {
            Self::None => Vec::new(),
            Self::KeyValueVersion {
                key,
                value,
            } => vec![key, value],
            Self::KeyVersion {
                key,
            } => vec![key],
        }
    }

    /// A stored key without its prefix, or `None` for a key stored under other versions.
    pub(crate) fn body(self, stored: &[u8]) -> Option<&[u8]> {
        stored.strip_prefix(self.current().as_slice())
    }
}

/// How a stored key reads back.
#[derive(Debug, PartialEq)]
pub(crate) enum KeyRead {
    Decoded(Value<'static>),
    /// Stored under versions older than the current ones, so the current key type can't read it
    StaleVersion,
    Undecodable(String),
}

/// How a stored value reads back. A value its type can't read flags its row as corrupt, and never
/// fails the page the row is on.
#[derive(Debug, PartialEq)]
pub(crate) enum ValueRead {
    Decoded(Value<'static>),
    Corrupt(String),
    /// Only identified, since the reader didn't ask for the value
    Unread,
}

impl ValueRead {
    fn decode(context: &ReadContext<'_>, decode: impl FnOnce() -> Result<Value<'static>>) -> Self {
        if !context.decode {
            return Self::Unread;
        }
        match guarded(decode) {
            Ok(value) => Self::Decoded(value),
            Err(error) => Self::Corrupt(format!("{error:#}")),
        }
    }
}

/// A row's value as read, with what identifies its content: an etag that changes whenever the
/// value does, and its size, which for blobs is the blob's.
pub(crate) struct RowValue {
    pub(crate) value: ValueRead,
    pub(crate) etag: [u8; 16],
    pub(crate) size: u64,
}

impl RowValue {
    /// A value identified by its stored bytes.
    pub(crate) fn of_bytes(stored: &[u8], value: ValueRead) -> Self {
        Self {
            value,
            etag: etag_of(stored),
            size: stored.len() as u64,
        }
    }

    /// A blob row identified by its manifest's blob id and size, or by the manifest's bytes when it
    /// doesn't decode.
    fn of_manifest(stored: &[u8], value: impl FnOnce(&BlobManifest) -> ValueRead) -> Self {
        match BlobManifest::decode(stored) {
            Ok(manifest) => Self {
                value: value(&manifest),
                etag: manifest.blob_id,
                size: manifest.total_len,
            },
            Err(error) => Self::of_bytes(stored, ValueRead::Corrupt(format!("{error:#}"))),
        }
    }
}

/// The etag of a row stored as these bytes, an xxh3-128 hash of them.
pub(crate) fn etag_of(stored: &[u8]) -> [u8; 16] {
    xxhash_rust::xxh3::xxh3_128(stored).to_be_bytes()
}

const NOT_CURRENT: &str = "The row isn't stored under the current versions";

/// Runs code that converts stored bytes, turning a panic in a type's own conversion (a hand-written
/// `TryFrom` or decode) into an error, so bad bytes can't take a request down.
fn guarded<T>(convert: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(convert))
        .unwrap_or_else(|panic| Err(anyhow!("Conversion panicked: {}", panic_message(&*panic))))
}

fn panic_message(panic: &(dyn Any + Send)) -> &str {
    panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message")
}

/// What reading a value can need besides its bytes: the snapshot the row came from, for kinds whose
/// row spans other keyspaces, how many holds to show per held blob, and whether to decode the
/// value at all or only work out its etag and size.
pub(crate) struct ReadContext<'a> {
    pub(crate) snapshot: &'a Snapshot,
    pub(crate) max_holds: usize,
    pub(crate) decode: bool,
}

/// Turns one space's stored keys and values into schema-less values and back, through the types the
/// space was opened with. Bad stored bytes never fail a read, they read as undecodable or corrupt,
/// and only a failing storage read is an error. Each encode either succeeds completely or fails, so
/// nothing half-encoded can be written.
pub(crate) trait RowCodec: Send + Sync {
    fn read_key(&self, stored: &[u8]) -> KeyRead;
    /// The full stored key, with the current version prefix.
    fn encode_key(&self, key: &Value<'_>) -> Result<Vec<u8>>;
    /// Reads a row's value. A row stored under other versions reads as corrupt, since its value
    /// isn't the current type either.
    fn read_value(&self, context: &ReadContext<'_>, stored_key: &[u8], stored: &[u8]) -> fjall::Result<RowValue>;
    /// The value as the space's own writes store it, byte for byte.
    fn encode_value(&self, value: &Value<'_>) -> Result<Vec<u8>>;
    /// For an alias, the target's key as stored without its version prefix, which is the value
    /// without the alias's own.
    fn target_body<'a>(&self, stored: &'a [u8]) -> Option<&'a [u8]>;
}

/// The value half of a [`RowCodec`].
trait Values: Send + Sync + 'static {
    /// `key` is the row's key without its version prefix.
    fn read(&self, context: &ReadContext<'_>, key: &[u8], stored: &[u8]) -> fjall::Result<RowValue>;
    /// A row whose key is stored under other versions.
    fn read_stale(&self, stored: &[u8]) -> RowValue {
        RowValue::of_bytes(stored, ValueRead::Corrupt(NOT_CURRENT.to_owned()))
    }
    fn encode(&self, value: &Value<'_>) -> Result<Vec<u8>>;
    fn target_body<'a>(&self, _stored: &'a [u8]) -> Option<&'a [u8]> {
        None
    }
}

struct Codec<K, V> {
    layout: PrefixLayout,
    values: V,
    _key: PhantomData<fn() -> K>,
}

impl<K: OverseerKey, V: Values> RowCodec for Codec<K, V> {
    fn read_key(&self, stored: &[u8]) -> KeyRead {
        let Some(body) = self.layout.body(stored) else {
            return if stored.len() < self.layout.current().len() {
                KeyRead::Undecodable("The key is shorter than its version prefix".to_owned())
            } else {
                KeyRead::StaleVersion
            };
        };
        match guarded(|| K::raw_to_value(body)) {
            Ok(key) => KeyRead::Decoded(key),
            Err(error) => KeyRead::Undecodable(format!("{error:#}")),
        }
    }

    fn encode_key(&self, key: &Value<'_>) -> Result<Vec<u8>> {
        Ok([self.layout.current(), guarded(|| K::value_to_raw(key))?].concat())
    }

    fn read_value(&self, context: &ReadContext<'_>, stored_key: &[u8], stored: &[u8]) -> fjall::Result<RowValue> {
        match self.layout.body(stored_key) {
            Some(key) => self.values.read(context, key, stored),
            None => Ok(self.values.read_stale(stored)),
        }
    }

    fn encode_value(&self, value: &Value<'_>) -> Result<Vec<u8>> {
        guarded(|| self.values.encode(value))
    }

    fn target_body<'a>(&self, stored: &'a [u8]) -> Option<&'a [u8]> {
        self.values.target_body(stored)
    }
}

/// Values as checked rkyv, never trusted.
struct RkyvValues<V>(PhantomData<fn() -> V>);

impl<V: OverseerValue + RkyvValue> Values for RkyvValues<V> {
    fn read(&self, context: &ReadContext<'_>, _: &[u8], stored: &[u8]) -> fjall::Result<RowValue> {
        let value = ValueRead::decode(context, || to_value(&Rkyv::deserialize_untrusted::<V>(stored)?));
        Ok(RowValue::of_bytes(stored, value))
    }

    fn encode(&self, value: &Value<'_>) -> Result<Vec<u8>> {
        Rkyv::serialize(&from_value::<V>(value)?)
    }
}

/// Values through the type's own `TryFrom<Slice>` and `TryInto<Slice>`, or plain bytes.
struct StoreValues<V, M>(PhantomData<fn() -> (V, M)>);

impl<M: 'static, V: OverseerStoreValue<M>> Values for StoreValues<V, M> {
    fn read(&self, context: &ReadContext<'_>, _: &[u8], stored: &[u8]) -> fjall::Result<RowValue> {
        let value = ValueRead::decode(context, || V::stored_to_value(stored));
        Ok(RowValue::of_bytes(stored, value))
    }

    fn encode(&self, value: &Value<'_>) -> Result<Vec<u8>> {
        V::value_to_stored(value)
    }
}

/// Values that are keys of the target space. A versioned alias keeps two version bytes in front of
/// each value. Reads strip them, and writes store the alias's own versions there, exactly as its
/// `insert` does whatever key it's given, so a value Overseer wrote is the same bytes the app would.
struct AliasValues<V> {
    /// The alias's own key and value versions, for a versioned alias
    versions: Option<[u8; 2]>,
    _value: PhantomData<fn() -> V>,
}

impl<V: OverseerKey> Values for AliasValues<V> {
    fn read(&self, context: &ReadContext<'_>, _: &[u8], stored: &[u8]) -> fjall::Result<RowValue> {
        let value = ValueRead::decode(context, || {
            let body = self.target_body(stored).ok_or_else(|| anyhow!("The alias value is shorter than its version prefix"))?;
            V::raw_to_value(body)
        });
        Ok(RowValue::of_bytes(stored, value))
    }

    fn target_body<'a>(&self, stored: &'a [u8]) -> Option<&'a [u8]> {
        match self.versions {
            Some(_) => stored.get(2..),
            None => Some(stored),
        }
    }

    fn encode(&self, value: &Value<'_>) -> Result<Vec<u8>> {
        let body = V::value_to_raw(value)?;
        Ok(match self.versions {
            Some(versions) => [&versions[..], &body].concat(),
            None => body,
        })
    }
}

fn manifest_value(manifest: &BlobManifest, with_chunk_size: bool) -> Value<'static> {
    let mut fields = vec![(Value::from("size"), Value::from(manifest.total_len))];
    if with_chunk_size {
        fields.push((Value::from("chunk_size"), Value::from(manifest.chunk_size)));
    }
    fields.push((Value::from("chunk_count"), Value::from(manifest.chunk_count())));
    fields.push((Value::from("blob_id"), Value::from(manifest.blob_id.to_vec())));
    Value::Map(fields)
}

fn not_writable(kind: &str) -> Result<Vec<u8>> {
    Err(anyhow!("{kind} rows can't be written through Overseer"))
}

/// A blob row is its manifest. Blobs can only be deleted.
struct BlobValues;

impl Values for BlobValues {
    fn read(&self, _: &ReadContext<'_>, _: &[u8], stored: &[u8]) -> fjall::Result<RowValue> {
        Ok(RowValue::of_manifest(stored, |manifest| ValueRead::Decoded(manifest_value(manifest, true))))
    }

    /// A blob's manifest doesn't depend on its key's version, so only the value is flagged.
    fn read_stale(&self, stored: &[u8]) -> RowValue {
        RowValue::of_manifest(stored, |_| ValueRead::Corrupt(NOT_CURRENT.to_owned()))
    }

    fn encode(&self, _: &Value<'_>) -> Result<Vec<u8>> {
        not_writable("Blob")
    }
}

/// A held blob row is every variant's manifest and the holds, read from the space's own keyspaces.
struct HeldValues<K, H, R>
where
    K: Migrateable,
    K::Current: OverseerKey,
    H: Migrateable,
    H::Current: OverseerKey,
    R: Migrateable,
    R::Current: HoldReason,
{
    space: HeldBlobSpace<K, H, R>,
}

impl<K, H, R> Values for HeldValues<K, H, R>
where
    K: Migrateable + 'static,
    K::Current: OverseerKey,
    H: Migrateable + 'static,
    H::Current: OverseerKey,
    R: Migrateable + 'static,
    R::Current: HoldReason + OverseerValue,
{
    fn read(&self, context: &ReadContext<'_>, key: &[u8], _: &[u8]) -> fjall::Result<RowValue> {
        // Everything is read before anything is decoded, so only storage errors fail the read
        let segment = [&[K::CURRENT_VERSION][..], key].concat();
        let mut manifests = Vec::new();
        for (name, space) in self.space.variant_spaces() {
            manifests.push((name, Readable::get(context.snapshot, space.manifests(), &segment)?));
        }
        // Every hold is counted, but only the shown ones are kept, so a blob with many holds costs
        // no more memory than one with the most a row shows. A row that's only identified skips them.
        let mut holds = Vec::new();
        let mut hold_count = 0_u64;
        let mut unreadable = false;
        let shown_holds = context.decode.then(|| self.space.raw_holds(context.snapshot, &segment));
        for entry in shown_holds.into_iter().flatten() {
            let (holds_key, value) = entry?;
            let belongs = HeldBlobSpace::<K, H, R>::hold_belongs(&segment, &value);
            if belongs == Some(false) {
                continue;
            }
            hold_count += 1;
            if holds.len() < context.max_holds {
                holds.push((holds_key, value));
            } else if belongs.is_none() {
                unreadable = true;
            }
        }

        // The etag covers every variant's blob id, or its manifest's bytes when that doesn't decode
        let mut etag = xxhash_rust::xxh3::Xxh3::new();
        let mut size = 0;
        for (_, manifest) in &manifests {
            let Some(raw) = manifest else {
                etag.update(&[0]);
                continue;
            };
            etag.update(&[1]);
            match BlobManifest::decode(raw) {
                Ok(manifest) => {
                    etag.update(&manifest.blob_id);
                    size += manifest.total_len;
                }
                Err(_) => etag.update(raw),
            }
        }

        let value = ValueRead::decode(context, || {
            let mut variants = Vec::with_capacity(manifests.len());
            for (name, manifest) in &manifests {
                let manifest = match manifest {
                    Some(raw) => manifest_value(&BlobManifest::decode(raw)?, false),
                    None => Value::Nil,
                };
                variants.push((Value::from(name.to_string()), manifest));
            }

            if unreadable {
                return Err(anyhow!("One of the blob's holds is too short to read"));
            }
            let mut shown = Vec::with_capacity(holds.len());
            for (holds_key, value) in &holds {
                let (holder, stored) = HeldBlobSpace::<K, H, R>::decode_hold(&segment, holds_key, value)?
                    .ok_or_else(|| anyhow!("A hold belongs to another blob"))?;
                let reasons = stored.reasons::<R>()?.iter().map(to_value).collect::<Result<_>>()?;
                shown.push(Value::Array(vec![H::Current::raw_to_value(&holder)?, Value::Array(reasons)]));
            }

            Ok(Value::Map(vec![
                (Value::from("variants"), Value::Map(variants)),
                (Value::from("holds"), Value::Array(shown)),
                (Value::from("hold_count"), Value::from(hold_count)),
            ]))
        });
        Ok(RowValue {
            value,
            etag: etag.digest128().to_be_bytes(),
            size,
        })
    }

    /// Its holds can't be found under a stale key, so the row is only the manifest it was found by.
    fn read_stale(&self, stored: &[u8]) -> RowValue {
        RowValue::of_manifest(stored, |_| ValueRead::Corrupt(NOT_CURRENT.to_owned()))
    }

    fn encode(&self, _: &Value<'_>) -> Result<Vec<u8>> {
        not_writable("Held blob")
    }
}

/// Opens a blob space's blobs by their full stored key, for downloads and deletes.
pub(crate) trait BlobSource: Send + Sync {
    /// `variant` indexes a held blob space's variants, and is `None` for a plain blob space.
    fn reader(&self, snapshot: &Snapshot, stored_key: &[u8], variant: Option<usize>) -> Result<Option<LargeBlobReader>>;
    /// The handle the app got for a held blob space's variant, which `blob_meta` is given.
    fn handle(&self, variant: usize) -> Option<Variant>;
    /// Removes the blob under `stored_key` in `tx`. Only plain blob spaces allow it, since held
    /// blobs go when the app releases their last hold.
    fn remove(&self, _tx: &mut OptimisticWriteTx, _stored_key: &[u8]) -> Result<()> {
        Err(anyhow!("Only plain blob spaces can delete their blobs"))
    }
    /// Whether the holder encoded as `holder` holds any blob here, read through `tx`. Only held
    /// blob spaces have holders.
    fn holds_anything(&self, _tx: &OptimisticWriteTx, _holder: &[u8]) -> Result<bool> {
        Ok(false)
    }
}

impl<K> BlobSource for LargeBlobSpace<K>
where
    K: Migrateable + 'static,
    K::Current: KeySource<K::Current>,
{
    fn reader(&self, snapshot: &Snapshot, stored_key: &[u8], variant: Option<usize>) -> Result<Option<LargeBlobReader>> {
        match variant {
            None => self.reader_at(snapshot, stored_key),
            Some(_) => Err(anyhow!("A plain blob space has no variants")),
        }
    }

    fn handle(&self, _: usize) -> Option<Variant> {
        None
    }

    /// A manifest that doesn't decode can't name its chunks, so only the manifest goes, and its
    /// chunks stay behind as dead weight.
    fn remove(&self, tx: &mut OptimisticWriteTx, stored_key: &[u8]) -> Result<()> {
        let manifest = tx.get(self.manifests(), stored_key)?;
        if manifest.is_some_and(|raw| BlobManifest::decode(&raw).is_err()) {
            tx.remove(self.manifests(), stored_key);
        } else {
            self.remove_at(tx, stored_key)?;
        }
        Ok(())
    }
}

impl<K, H, R> BlobSource for HeldBlobSpace<K, H, R>
where
    K: Migrateable + 'static,
    K::Current: OverseerKey,
    H: Migrateable + 'static,
    H::Current: OverseerKey,
    R: Migrateable + 'static,
    R::Current: HoldReason,
{
    fn reader(&self, snapshot: &Snapshot, stored_key: &[u8], variant: Option<usize>) -> Result<Option<LargeBlobReader>> {
        let space = variant
            .and_then(|index| self.variant_spaces().nth(index))
            .ok_or_else(|| anyhow!("A held blob download needs one of the space's variants"))?;
        space.1.reader_at(snapshot, stored_key)
    }

    fn handle(&self, variant: usize) -> Option<Variant> {
        self.variant_handle(variant)
    }

    fn holds_anything(&self, tx: &OptimisticWriteTx, holder: &[u8]) -> Result<bool> {
        self.has_holds(tx, holder)
    }
}

fn names(keyspaces: &[&OptimisticTxKeyspace]) -> Vec<String> {
    keyspaces.iter().map(|keyspace| keyspace_name(keyspace).to_owned()).collect()
}

fn key_types<K: OverseerKey>() -> SpaceTypes {
    SpaceTypes {
        key: TypeSlot::of::<K>(),
        value: None,
        holder: None,
        reason: None,
    }
}

fn row_types<K: OverseerKey, V: specta::Type + 'static>() -> SpaceTypes {
    SpaceTypes {
        value: Some(TypeSlot::of::<V>()),
        ..key_types::<K>()
    }
}

fn store_types<K: OverseerKey, V: OverseerStoreValue<M>, M>() -> SpaceTypes {
    SpaceTypes {
        value: Some(TypeSlot::of_store_value::<V, M>()),
        ..key_types::<K>()
    }
}

impl Registration {
    fn new<K: OverseerKey, V: Values>(
        kind: SpaceKind,
        layout: PrefixLayout,
        keyspaces: Vec<String>,
        rows: Vec<OptimisticTxKeyspace>,
        values: V,
        types: SpaceTypes,
    ) -> Self {
        Self {
            kind,
            layout,
            keyspaces,
            rows,
            codec: Arc::new(Codec::<K, V> {
                layout,
                values,
                _key: PhantomData,
            }),
            blobs: None,
            types,
        }
    }

    /// A space whose rows are the entries of its one keyspace.
    fn single<K: OverseerKey, V: Values>(
        kind: SpaceKind,
        layout: PrefixLayout,
        keyspace: &OptimisticTxKeyspace,
        values: V,
        types: SpaceTypes,
    ) -> Self {
        Self::new::<K, _>(kind, layout, names(&[keyspace]), vec![keyspace.clone()], values, types)
    }

    pub(crate) fn rkyv<K: OverseerKey, V: OverseerValue + RkyvValue>(keyspace: &OptimisticTxKeyspace) -> Self {
        Self::single::<K, _>(SpaceKind::Rkyv, PrefixLayout::None, keyspace, RkyvValues::<V>(PhantomData), row_types::<K, V>())
    }

    pub(crate) fn versioned_rkyv<K, V>(keyspace: &OptimisticTxKeyspace) -> Self
    where
        K: Migrateable,
        K::Current: OverseerKey,
        V: Migrateable,
        V::Current: OverseerValue + RkyvValue,
    {
        Self::single::<K::Current, _>(
            SpaceKind::VersionedRkyv,
            PrefixLayout::versioned::<K, V>(),
            keyspace,
            RkyvValues::<V::Current>(PhantomData),
            row_types::<K::Current, V::Current>(),
        )
    }

    pub(crate) fn store<K: OverseerKey, V: OverseerStoreValue<M>, M: 'static>(keyspace: &OptimisticTxKeyspace) -> Self {
        Self::single::<K, _>(
            SpaceKind::Store,
            PrefixLayout::None,
            keyspace,
            StoreValues::<V, M>(PhantomData),
            store_types::<K, V, M>(),
        )
    }

    pub(crate) fn versioned_store<K, V, M: 'static>(keyspace: &OptimisticTxKeyspace) -> Self
    where
        K: Migrateable,
        K::Current: OverseerKey,
        V: Migrateable,
        V::Current: OverseerStoreValue<M>,
    {
        Self::single::<K::Current, _>(
            SpaceKind::VersionedStore,
            PrefixLayout::versioned::<K, V>(),
            keyspace,
            StoreValues::<V::Current, M>(PhantomData),
            store_types::<K::Current, V::Current, M>(),
        )
    }

    pub(crate) fn alias<K: OverseerKey, V: OverseerKey>(keyspace: &OptimisticTxKeyspace) -> Self {
        let values = AliasValues::<V> {
            versions: None,
            _value: PhantomData,
        };
        Self::single::<K, _>(SpaceKind::Alias, PrefixLayout::None, keyspace, values, row_types::<K, V>())
    }

    pub(crate) fn versioned_alias<K, V>(keyspace: &OptimisticTxKeyspace) -> Self
    where
        K: Migrateable,
        K::Current: OverseerKey,
        V: Migrateable,
        V::Current: OverseerKey,
    {
        let values = AliasValues::<V::Current> {
            versions: Some([K::CURRENT_VERSION, V::CURRENT_VERSION]),
            _value: PhantomData,
        };
        Self::single::<K::Current, _>(
            SpaceKind::VersionedAlias,
            PrefixLayout::versioned::<K, V>(),
            keyspace,
            values,
            row_types::<K::Current, V::Current>(),
        )
    }

    /// A blob space's rows are its manifests.
    pub(crate) fn blob<K>(space: &LargeBlobSpace<K>) -> Self
    where
        K: Migrateable + 'static,
        K::Current: OverseerKey,
    {
        let keyspaces = space.keyspaces();
        Self {
            blobs: Some(Arc::new(space.clone())),
            ..Self::new::<K::Current, _>(
                SpaceKind::Blob,
                PrefixLayout::key_versioned::<K>(),
                names(&keyspaces),
                vec![space.manifests().clone()],
                BlobValues,
                key_types::<K::Current>(),
            )
        }
    }

    /// `keyspaces` start with the holds and the holder index, then every variant's own keyspaces.
    /// A held blob's rows are the keys any variant has a manifest under.
    pub(crate) fn held_blob<K, H, R>(space: &HeldBlobSpace<K, H, R>, keyspaces: Vec<String>) -> Self
    where
        K: Migrateable + 'static,
        K::Current: OverseerKey,
        H: Migrateable + 'static,
        H::Current: OverseerKey,
        R: Migrateable + 'static,
        R::Current: HoldReason + OverseerValue,
    {
        let kind = SpaceKind::HeldBlob {
            variants: space.variant_spaces().map(|(name, _)| name.to_owned()).collect(),
        };
        let rows = space.variant_spaces().map(|(_, variant)| variant.manifests().clone()).collect();
        let types = SpaceTypes {
            holder: Some(TypeSlot::of::<H::Current>()),
            reason: Some(TypeSlot::of::<R::Current>()),
            ..key_types::<K::Current>()
        };
        let values = HeldValues {
            space: space.clone(),
        };
        Self {
            blobs: Some(Arc::new(space.clone())),
            ..Self::new::<K::Current, _>(kind, PrefixLayout::key_versioned::<K>(), keyspaces, rows, values, types)
        }
    }
}
