//! Overseer's request and response bodies. Everything is msgpack in map form, whatever the app's
//! zerompk flags, and every name is prefixed, since the app's bindings share one namespace.

use std::borrow::Cow;

use specta::Types;
use specta::datatype::DataType;
use zerompk::{FromMessagePack, Read, ToMessagePack, Value, Write};

use crate::overseer::Grant;

/// Bytes on the wire, always as msgpack `bin`, which the bindings call `Uint8Array`. Requests borrow
/// them from the body.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Raw<'a>(pub Cow<'a, [u8]>);

impl Raw<'_> {
    pub fn owned(bytes: impl Into<Vec<u8>>) -> Raw<'static> {
        Raw(Cow::Owned(bytes.into()))
    }
}

impl ToMessagePack for Raw<'_> {
    fn write<W: Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_binary(&self.0)
    }
}

impl<'de: 'a, 'a> FromMessagePack<'de> for Raw<'a> {
    fn read<R: Read<'de>>(reader: &mut R) -> zerompk::Result<Self> {
        Ok(Self(reader.read_binary()?))
    }
}

impl specta::Type for Raw<'_> {
    fn definition(types: &mut Types) -> DataType {
        bytes::Bytes::definition(types)
    }
}

/// Stored data as a schema-less msgpack value. Its real type comes from `overseer_schema.ts`, so
/// the bindings call it `unknown`.
#[derive(Clone, Debug, PartialEq)]
pub struct Data<'a>(pub Value<'a>);

impl ToMessagePack for Data<'_> {
    fn write<W: Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        self.0.write(writer)
    }
}

impl<'de: 'a, 'a> FromMessagePack<'de> for Data<'a> {
    fn read<R: Read<'de>>(reader: &mut R) -> zerompk::Result<Self> {
        Ok(Self(Value::read(reader)?))
    }
}

impl specta::Type for Data<'_> {
    fn definition(types: &mut Types) -> DataType {
        specta_typescript::Unknown::<()>::definition(types)
    }
}

/// `GET /session`: who's asking and the schema the server runs, which the client compares with the
/// one it was compiled against.
#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerSession {
    pub grant: Grant,
    pub schema_hash: String,
}

/// Which way a scan walks the keys.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ToMessagePack, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub enum OverseerDirection {
    #[default]
    Forward,
    Backward,
}

/// A page of rows. Every key here is a full stored key, version prefix included. `from` is
/// inclusive and `to` exclusive, and `prefix` narrows both. `cursor` is the `next` of the previous
/// page, scanned in the same direction, and must lie inside the range.
#[derive(Clone, Debug, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerScanRequest<'a> {
    #[msgpack(default)]
    pub cursor: Option<Raw<'a>>,
    #[msgpack(default)]
    pub dir: OverseerDirection,
    pub limit: u32,
    #[msgpack(default)]
    pub prefix: Option<Raw<'a>>,
    #[msgpack(default)]
    pub from: Option<Raw<'a>>,
    #[msgpack(default)]
    pub to: Option<Raw<'a>>,
}

/// One row by its full stored key. `full` returns a value past the page's truncation limit, up to
/// the response cap.
#[derive(Clone, Debug, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerGetRequest<'a> {
    pub key: Raw<'a>,
    #[msgpack(default)]
    pub full: bool,
}

/// A typed key to turn into its full stored form.
#[derive(Clone, Debug, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerKeyRequest<'a> {
    pub key: Data<'a>,
}

#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerKeyResponse {
    /// The full stored key, with the current version prefix
    pub raw: Raw<'static>,
    pub exists: bool,
}

/// A new row under a typed key, which gets the current version prefix. Answers 409 `exists` when
/// the row is there already.
#[derive(Clone, Debug, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerInsertRequest<'a> {
    pub key: Data<'a>,
    pub value: Data<'a>,
}

/// A whole new value for a row, by its full stored key. `if_match` is the etag the client loaded,
/// and the replace answers 409 `stale` when the row has changed since.
#[derive(Clone, Debug, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerReplaceRequest<'a> {
    pub key: Raw<'a>,
    pub if_match: Raw<'a>,
    pub value: Data<'a>,
}

/// Removes a row by its full stored key, if it still has the etag the client loaded. For a blob
/// that's its blob id.
#[derive(Clone, Debug, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerDeleteRequest<'a> {
    pub key: Raw<'a>,
    pub if_match: Raw<'a>,
}

#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerWriteResponse {
    /// The row as written, or `None` once it's deleted
    pub row: Option<OverseerRow>,
}

/// A keyspace to flush, rotate or compact, by its fjall name.
#[derive(Clone, Debug, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerMaintenanceRequest {
    pub keyspace: String,
}

#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerMaintenanceResponse {
    pub keyspace: String,
    /// Whether it carries on in the background, as a compaction does, showing in `/stats` until
    /// it's done
    pub background: bool,
}

/// A download link for a blob, or for one variant of a held blob, which needs `variant`.
#[derive(Clone, Debug, FromMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerTicketRequest<'a> {
    pub key: Raw<'a>,
    #[msgpack(default)]
    pub variant: Option<String>,
    /// Whether the download may render in the browser, which it only does when the space's
    /// `blob_meta` also says it's safe
    #[msgpack(default)]
    pub inline: bool,
}

#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerTicket {
    /// Relative to the router, so plain links and `<img>` work
    pub url: String,
    /// Unix seconds
    pub expires: u64,
}

/// The stored versions a versioned row's key starts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerRowVersion {
    pub key: u8,
    /// `None` for blob spaces, whose keys carry only a key version
    pub value: Option<u8>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerRowFlags {
    /// Stored under older versions than the current ones, so only `raw` is shown
    pub stale_version: bool,
    pub undecodable_key: bool,
    /// The value doesn't read as its type, so only `raw` is shown
    pub corrupt_value: bool,
    /// The value is over the space's limit and left out. `get` with `full` returns it.
    pub truncated: bool,
}

#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerRow {
    /// The full stored key, which identifies the row
    pub key: Raw<'static>,
    /// `None` when the key isn't decodable. `unknown` already covers its nil, so the bindings say just that.
    #[specta(type = Data<'static>)]
    pub key_value: Option<Data<'static>>,
    pub version: Option<OverseerRowVersion>,
    /// `None` when stale, corrupt or truncated. A blob row is its manifest, and a held blob row is
    /// its variants and holds.
    #[specta(type = Data<'static>)]
    pub value: Option<Data<'static>>,
    /// For an alias with a target space, the target row's full stored key, ready for `get` there
    pub target_key: Option<Raw<'static>>,
    /// The stored value, for stale and corrupt rows only
    pub raw: Option<Raw<'static>>,
    /// Changes whenever the value does: an xxh3-128 hash of it, a blob's id, or for a held blob a
    /// hash of every variant's blob id
    pub etag: Raw<'static>,
    /// The stored value's length, or a blob's size, which for a held blob counts every variant
    pub size: u64,
    pub flags: OverseerRowFlags,
    pub error: Option<String>,
}

#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerPage {
    pub rows: Vec<OverseerRow>,
    /// The cursor for the next page, or `None` when there's nothing past this one
    pub next: Option<Raw<'static>>,
    pub exhausted: bool,
    /// fjall's estimate of the space's row count
    pub approx_total: u64,
}

#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerError {
    pub code: String,
    pub message: String,
    /// The row as it is now, for errors about a row that changed
    pub current: Option<OverseerRow>,
}

#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerKeyspaceStats {
    pub name: String,
    /// The space owning the keyspace, as `namespace/name`, where there is one
    pub space: Option<String>,
    /// The owner's kind, or `search` or `system`
    pub kind: Option<String>,
    pub disk_space: u64,
    /// Bytes written but not yet flushed into tables, which `disk_space` doesn't count until they are
    pub memtable_size: u64,
    pub approximate_len: u64,
    pub table_count: u64,
    pub blob_file_count: u64,
    /// The maintenance running on it in the background, which is only ever `compact`
    pub running: Option<String>,
}

/// `GET /stats`: the database as a whole, and every keyspace in it.
#[derive(Clone, Debug, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerStats {
    pub disk_space: u64,
    pub write_buffer_size: u64,
    pub outstanding_flushes: u64,
    pub active_compactions: u64,
    pub journal_count: u64,
    pub journal_disk_space: u64,
    pub cache_capacity: u64,
    pub cache_size: u64,
    pub keyspaces: Vec<OverseerKeyspaceStats>,
}
