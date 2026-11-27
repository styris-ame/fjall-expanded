use std::any::TypeId;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use fjall::{OptimisticTxKeyspace, Slice, Snapshot};
use migrateable::Migrateable;
use specta::Types;
use specta::datatype::DataType;
use zerompk::{FromMessagePackOwned, ToMessagePack, Value};

use crate::managed_database::SpaceGroup;
use crate::overseer::codec::{BlobSource, PrefixLayout, RowCodec};
use crate::{AliasSpace, HeldBlobSpace, HoldReason, KeySource, LargeBlobSpace, ToKeySlice, Variant, VersionedAliasSpace};

pub(crate) mod sealed {
    use anyhow::Result;
    use zerompk::Value;

    /// How Overseer turns a stored key into a value and back. Only fjall-expanded implements it, so
    /// the two directions can't disagree.
    pub trait KeyCodec {
        fn raw_to_value(raw: &[u8]) -> Result<Value<'static>>;
        fn value_to_raw(value: &Value<'_>) -> Result<Vec<u8>>;
    }

    /// Gives the catalog the keyspace that identifies a space, the first one it registered.
    pub trait SpaceHandle {
        fn primary_keyspace(&self) -> &str;
    }

    /// How Overseer turns a store space's stored value into a value and back, and describes it.
    pub trait StoreValueCodec<M> {
        fn stored_to_value(stored: &[u8]) -> Result<Value<'static>>;
        fn value_to_stored(value: &Value<'_>) -> Result<Vec<u8>>;
        fn definition(types: &mut specta::Types) -> specta::datatype::DataType;
    }
}

impl<T> sealed::KeyCodec for T
where
    T: KeySource<T> + ToKeySlice<T> + FromMessagePackOwned,
    for<'a> <T as KeySource<T>>::GetType<'a>: ToMessagePack,
{
    fn raw_to_value(raw: &[u8]) -> Result<Value<'static>> {
        to_value(&T::try_decode(raw)?)
    }

    fn value_to_raw(value: &Value<'_>) -> Result<Vec<u8>> {
        Ok(from_value::<T>(value)?.try_to_slice()?.to_vec())
    }
}

/// A key Overseer can decode without panicking and build from a typed value. Every key type with
/// zerompk's two traits and `specta::Type` has it, so a key only needs the ordinary derives, plus
/// `ToMessagePack` on its borrowed form.
pub trait OverseerKey: sealed::KeyCodec + KeySource<Self> + specta::Type + Sized + 'static {}

impl<T: sealed::KeyCodec + KeySource<T> + specta::Type + 'static> OverseerKey for T {}

/// A stored value Overseer can show and write: zerompk for the data, specta for the schema.
pub trait OverseerValue: ToMessagePack + FromMessagePackOwned + specta::Type + 'static {}

impl<T: ToMessagePack + FromMessagePackOwned + specta::Type + 'static> OverseerValue for T {}

/// A store space's value: either a type Overseer shows and writes, or plain `fjall::Slice` bytes,
/// which it shows and writes as binary. `M` tells the two apart and is always inferred.
pub trait OverseerStoreValue<M>: sealed::StoreValueCodec<M> + 'static {}

impl<M, T: sealed::StoreValueCodec<M> + 'static> OverseerStoreValue<M> for T {}

/// Marks a store space value with a type of its own, for [`OverseerStoreValue`].
pub enum TypedStoreValue {}

/// Marks a store space value kept as plain `fjall::Slice` bytes, for [`OverseerStoreValue`].
pub enum SliceStoreValue {}

impl<T> sealed::StoreValueCodec<TypedStoreValue> for T
where
    T: OverseerValue + TryFrom<Slice, Error: Into<anyhow::Error>> + TryInto<Slice, Error: Into<anyhow::Error>>,
{
    fn stored_to_value(stored: &[u8]) -> Result<Value<'static>> {
        to_value(&T::try_from(Slice::from(stored)).map_err(Into::into)?)
    }

    fn value_to_stored(value: &Value<'_>) -> Result<Vec<u8>> {
        let stored: Slice = from_value::<T>(value)?.try_into().map_err(Into::into)?;
        Ok(stored.to_vec())
    }

    fn definition(types: &mut Types) -> DataType {
        T::definition(types)
    }
}

impl sealed::StoreValueCodec<SliceStoreValue> for Slice {
    fn stored_to_value(stored: &[u8]) -> Result<Value<'static>> {
        to_value(&bytes::Bytes::copy_from_slice(stored))
    }

    fn value_to_stored(value: &Value<'_>) -> Result<Vec<u8>> {
        Ok(from_value::<bytes::Bytes>(value)?.to_vec())
    }

    fn definition(types: &mut Types) -> DataType {
        <bytes::Bytes as specta::Type>::definition(types)
    }
}

/// A space whose rows Overseer can show, which is every kind but search spaces.
pub trait OverseerSpace: sealed::SpaceHandle {}

impl<T: sealed::SpaceHandle> OverseerSpace for T {}

/// Encodes `value` the way its own `ToMessagePack` does, as a schema-less value.
pub(crate) fn to_value<T: ToMessagePack>(value: &T) -> Result<Value<'static>> {
    let bytes = zerompk::to_msgpack_vec(value)?;
    Ok(into_owned(zerompk::from_msgpack::<Value<'_>>(&bytes)?))
}

pub(crate) fn from_value<T: FromMessagePackOwned>(value: &Value<'_>) -> Result<T> {
    Ok(zerompk::from_msgpack(&zerompk::to_msgpack_vec(value)?)?)
}

fn into_owned(value: Value<'_>) -> Value<'static> {
    match value {
        Value::Nil => Value::Nil,
        Value::Boolean(value) => Value::Boolean(value),
        Value::Unsigned(value) => Value::Unsigned(value),
        Value::Signed(value) => Value::Signed(value),
        Value::Float32(value) => Value::Float32(value),
        Value::Float64(value) => Value::Float64(value),
        Value::String(value) => Value::String(value.into_owned().into()),
        Value::Binary(value) => Value::Binary(value.into_owned().into()),
        Value::Array(values) => Value::Array(values.into_iter().map(into_owned).collect()),
        Value::Map(entries) => Value::Map(entries.into_iter().map(|(key, value)| (into_owned(key), into_owned(value))).collect()),
        Value::Extension(tag, bytes) => Value::Extension(tag, bytes.into_owned().into()),
    }
}

pub(crate) fn keyspace_name(keyspace: &OptimisticTxKeyspace) -> &str {
    keyspace.inner().name()
}

/// A space's namespace and name, shown as `namespace/name`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SpaceId {
    pub(crate) namespace: String,
    pub(crate) name: String,
}

impl SpaceId {
    pub(crate) fn new(namespace: &str, name: &str) -> Result<Self> {
        let id = Self {
            namespace: namespace.to_owned(),
            name: name.to_owned(),
        };
        id.validate()?;
        Ok(id)
    }

    /// Overseer's routes take the id as two path segments, so neither part may be empty or hold a `/`.
    pub(crate) fn validate(&self) -> Result<()> {
        for part in [&self.namespace, &self.name] {
            if part.is_empty() || part.contains('/') {
                return Err(anyhow!("Space id '{self}' needs a namespace and a name, neither empty nor holding a '/'"));
            }
        }
        Ok(())
    }
}

impl fmt::Display for SpaceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.namespace, self.name)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SpaceKind {
    Rkyv,
    VersionedRkyv,
    Store,
    VersionedStore,
    Alias,
    VersionedAlias,
    Blob,
    HeldBlob {
        variants: Vec<String>,
    },
}

impl SpaceKind {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Rkyv => "rkyv",
            Self::VersionedRkyv => "versioned_rkyv",
            Self::Store => "store",
            Self::VersionedStore => "versioned_store",
            Self::Alias => "alias",
            Self::VersionedAlias => "versioned_alias",
            Self::Blob => "blob",
            Self::HeldBlob {
                ..
            } => "held_blob",
        }
    }

    pub(crate) fn is_alias(&self) -> bool {
        matches!(self, Self::Alias | Self::VersionedAlias)
    }
}

/// One of a space's types: its identity, for matching alias targets, and its schema.
#[derive(Clone, Copy)]
pub(crate) struct TypeSlot {
    pub(crate) id: TypeId,
    pub(crate) name: &'static str,
    pub(crate) define: fn(&mut Types) -> DataType,
}

impl TypeSlot {
    pub(crate) fn of<T: specta::Type + 'static>() -> Self {
        Self {
            id: TypeId::of::<T>(),
            name: std::any::type_name::<T>(),
            define: T::definition,
        }
    }

    pub(crate) fn of_store_value<T: OverseerStoreValue<M>, M>() -> Self {
        Self {
            id: TypeId::of::<T>(),
            name: std::any::type_name::<T>(),
            define: T::definition,
        }
    }
}

/// The types a space stores, as its kind has them. An alias's value is a key of its target.
#[derive(Clone, Copy)]
pub(crate) struct SpaceTypes {
    pub(crate) key: TypeSlot,
    pub(crate) value: Option<TypeSlot>,
    pub(crate) holder: Option<TypeSlot>,
    pub(crate) reason: Option<TypeSlot>,
}

/// What a space tells the catalog when it opens.
pub(crate) struct Registration {
    pub(crate) kind: SpaceKind,
    pub(crate) layout: PrefixLayout,
    /// Every keyspace the space owns, the one identifying it first
    pub(crate) keyspaces: Vec<String>,
    /// The keyspaces whose keys are the space's rows. A held blob row is in any of its variants',
    /// and every other kind has exactly one, which its edits write to.
    pub(crate) rows: Vec<OptimisticTxKeyspace>,
    pub(crate) codec: Arc<dyn RowCodec>,
    /// How blob and held blob spaces open their blobs
    pub(crate) blobs: Option<Arc<dyn BlobSource>>,
    pub(crate) types: SpaceTypes,
}

/// Decides what to show for a download: the borrowed key's raw bytes, the variant (`None` in a plain
/// blob space) and the snapshot the manifest came from.
pub(crate) type BlobMetaFn = Arc<dyn Fn(&[u8], Option<Variant>, &Snapshot) -> Option<BlobMeta> + Send + Sync>;

/// How the app wants Overseer to treat one space, set with [`SpaceGroup::overseer`].
#[derive(Default)]
pub(crate) struct Policy {
    pub(crate) sealed: bool,
    pub(crate) read_only: Option<String>,
    /// The primary keyspace of the space an alias points into, when the app names it
    pub(crate) target: Option<String>,
    pub(crate) max_value_bytes: Option<usize>,
    pub(crate) blob_meta: Option<BlobMetaFn>,
}

pub(crate) struct SpaceEntry {
    pub(crate) id: SpaceId,
    pub(crate) space: Registration,
    pub(crate) policy: Policy,
}

impl SpaceEntry {
    /// Why the space can't be written, or `None` when it can be. Held blob spaces never can, since
    /// their blobs live exactly as long as the app's holds.
    pub(crate) fn read_only(&self) -> Option<&str> {
        match (&self.policy.read_only, &self.space.kind) {
            (Some(reason), _) => Some(reason),
            (
                None,
                SpaceKind::HeldBlob {
                    ..
                },
            ) => Some("held"),
            (None, _) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HiddenKind {
    Search,
    VersionedSearch,
    /// fjall-expanded's own registry and schema map
    System,
}

impl HiddenKind {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Search => "search",
            Self::VersionedSearch => "versioned_search",
            Self::System => "system",
        }
    }
}

/// Keyspaces Overseer lists in stats only, with no schema and no codec.
pub(crate) struct HiddenEntry {
    pub(crate) owner: Option<SpaceId>,
    pub(crate) kind: HiddenKind,
    pub(crate) keyspaces: Vec<String>,
}

/// Collects every space as it opens. Carried by the database initializer and moved into the
/// [`ManagedDatabase`](crate::ManagedDatabase) once it's built.
#[derive(Default)]
pub(crate) struct CatalogBuilder {
    spaces: Vec<SpaceEntry>,
    hidden: Vec<HiddenEntry>,
    /// Policy mistakes, which fail the open once the initializer returns
    errors: Vec<String>,
}

impl CatalogBuilder {
    pub(crate) fn register(&mut self, id: SpaceId, space: Registration) -> Result<()> {
        self.ensure_new(&id)?;
        self.spaces.push(SpaceEntry {
            id,
            space,
            policy: Policy::default(),
        });
        Ok(())
    }

    pub(crate) fn register_hidden(&mut self, owner: Option<SpaceId>, kind: HiddenKind, keyspaces: Vec<String>) -> Result<()> {
        if let Some(owner) = &owner {
            self.ensure_new(owner)?;
        }
        self.hidden.push(HiddenEntry {
            owner,
            kind,
            keyspaces,
        });
        Ok(())
    }

    fn ensure_new(&self, id: &SpaceId) -> Result<()> {
        let taken =
            self.spaces.iter().any(|entry| entry.id == *id) || self.hidden.iter().any(|entry| entry.owner.as_ref() == Some(id));
        if taken {
            return Err(anyhow!("Two spaces are both registered as '{id}'"));
        }
        Ok(())
    }

    /// Fails with every policy mistake made while the spaces were declared.
    pub(crate) fn check(&self) -> Result<()> {
        if self.errors.is_empty() {
            return Ok(());
        }
        Err(anyhow!("Overseer policy: {}", self.errors.join("; ")))
    }

    pub(crate) fn finish(self) -> Catalog {
        Catalog {
            spaces: self.spaces,
            hidden: self.hidden,
        }
    }
}

/// Every space of a database, as Overseer shows it.
pub(crate) struct Catalog {
    pub(crate) spaces: Vec<SpaceEntry>,
    pub(crate) hidden: Vec<HiddenEntry>,
}

impl Catalog {
    pub(crate) fn position(&self, primary_keyspace: &str) -> Option<usize> {
        position(&self.spaces, primary_keyspace)
    }

    /// The space addressed by `namespace/name` in a route.
    pub(crate) fn find(&self, namespace: &str, name: &str) -> Option<usize> {
        self.spaces.iter().position(|entry| entry.id.namespace == namespace && entry.id.name == name)
    }

    /// Who owns the keyspace `name`, and as what kind: a space, a search index or the system.
    pub(crate) fn owner(&self, keyspace: &str) -> Option<(Option<&SpaceId>, &'static str)> {
        let owns = |keyspaces: &[String]| keyspaces.iter().any(|owned| owned == keyspace);
        if let Some(entry) = self.spaces.iter().find(|entry| owns(&entry.space.keyspaces)) {
            return Some((Some(&entry.id), entry.space.kind.name()));
        }
        self.hidden.iter().find(|entry| owns(&entry.keyspaces)).map(|entry| (entry.owner.as_ref(), entry.kind.name()))
    }
}

/// The space identified by `primary_keyspace`, the first keyspace it registered.
fn position(spaces: &[SpaceEntry], primary_keyspace: &str) -> Option<usize> {
    spaces.iter().position(|entry| entry.space.keyspaces.first().is_some_and(|name| name == primary_keyspace))
}

/// How a blob is offered for download.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlobMeta {
    /// The file name to save it as, or empty to leave that to the browser
    pub filename: String,
    pub content_type: String,
    /// Whether the blob may render in the browser when a download asks for that. Leave it off for
    /// anything a user uploaded that could be HTML or script.
    pub inline_safe: bool,
}

impl SpaceGroup<'_> {
    /// Sets how Overseer treats `space`, which must have been opened through this database. A space
    /// that wasn't fails the open once the initializer returns.
    pub fn overseer<S: OverseerSpace>(&mut self, space: &S) -> OverseerEntry<'_, S> {
        let primary = space.primary_keyspace();
        let catalog = self.catalog_mut();
        let policy = match position(&catalog.spaces, primary) {
            Some(index) => Some(&mut catalog.spaces[index].policy),
            None => {
                catalog.errors.push(format!("the space stored in '{primary}' wasn't opened through this database"));
                None
            }
        };
        OverseerEntry {
            policy,
            _space: PhantomData,
        }
    }
}

/// Overseer's policy for one space, from [`SpaceGroup::overseer`]. Each call takes effect at once, so
/// the entry can be dropped after any of them.
pub struct OverseerEntry<'g, S> {
    policy: Option<&'g mut Policy>,
    _space: PhantomData<fn(&S)>,
}

impl<S> OverseerEntry<'_, S> {
    fn set(mut self, update: impl FnOnce(&mut Policy)) -> Self {
        if let Some(policy) = self.policy.as_deref_mut() {
            update(policy);
        }
        self
    }

    /// Shows the space with its stats only. Its rows are never read, written or downloaded. For
    /// spaces holding live secrets, like sessions and tokens.
    pub fn seal(self) -> Self {
        self.set(|policy| policy.sealed = true)
    }

    /// Never lets Overseer write the space, showing `reason` instead. For indexes, aliases, reverse
    /// references and anything else derived from other data.
    pub fn read_only(self, reason: impl Into<String>) -> Self {
        let reason = reason.into();
        self.set(|policy| policy.read_only = Some(reason))
    }

    /// Values longer than this many bytes are truncated in pages, instead of at the default limit.
    pub fn max_value_bytes(self, bytes: usize) -> Self {
        self.set(|policy| policy.max_value_bytes = Some(bytes))
    }

    fn target(self, target: &impl OverseerSpace) -> Self {
        let primary = target.primary_keyspace().to_owned();
        self.set(|policy| policy.target = Some(primary))
    }

    fn meta(self, meta: BlobMetaFn) -> Self {
        self.set(|policy| policy.blob_meta = Some(meta))
    }
}

impl<K: KeySource<K>, V: KeySource<V>> OverseerEntry<'_, AliasSpace<K, V>> {
    /// Names the space this alias's values point into, for when Overseer can't tell from the key
    /// types. Overseer checks that its key type is the alias's value type.
    pub fn targets(self, target: &impl OverseerSpace) -> Self {
        self.target(target)
    }
}

impl<K: Migrateable, V: Migrateable> OverseerEntry<'_, VersionedAliasSpace<K, V>>
where
    K::Current: KeySource<K::Current>,
    V::Current: KeySource<V::Current>,
{
    /// Names the space this alias's values point into, for when Overseer can't tell from the key
    /// types. Overseer checks that its key type is the alias's value type.
    pub fn targets(self, target: &impl OverseerSpace) -> Self {
        self.target(target)
    }
}

impl<K: Migrateable> OverseerEntry<'_, LargeBlobSpace<K>>
where
    K::Current: KeySource<K::Current>,
{
    /// Names a blob's download and its content type. Called when a download is served, with the
    /// borrowed key, `None` for the variant, and the snapshot the manifest was read from. `None`, or
    /// no closure, serves an `application/octet-stream` attachment.
    pub fn blob_meta<F>(self, meta: F) -> Self
    where
        F: for<'a> Fn(<K::Current as KeySource<K::Current>>::GetType<'a>, Option<Variant>, &Snapshot) -> Option<BlobMeta>
            + Send
            + Sync
            + 'static,
    {
        self.meta(Arc::new(move |raw, variant, snapshot| meta(K::Current::try_decode(raw).ok()?, variant, snapshot)))
    }
}

impl<K: Migrateable, H: Migrateable, R: Migrateable> OverseerEntry<'_, HeldBlobSpace<K, H, R>>
where
    K::Current: KeySource<K::Current>,
    H::Current: KeySource<H::Current>,
    R::Current: HoldReason,
{
    /// Names a blob's download and its content type. Called when a download is served, with the
    /// borrowed key, the variant handle (compare it with the ones `stage_open` returned) and the
    /// snapshot the manifest was read from. `None`, or no closure, serves an
    /// `application/octet-stream` attachment.
    pub fn blob_meta<F>(self, meta: F) -> Self
    where
        F: for<'a> Fn(<K::Current as KeySource<K::Current>>::GetType<'a>, Option<Variant>, &Snapshot) -> Option<BlobMeta>
            + Send
            + Sync
            + 'static,
    {
        self.meta(Arc::new(move |raw, variant, snapshot| meta(K::Current::try_decode(raw).ok()?, variant, snapshot)))
    }
}
