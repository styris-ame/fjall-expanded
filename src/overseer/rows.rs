//! Rows: reading with `scan`, `get` and `key`, and editing one row at a time with `insert`,
//! `replace` and `delete`.

use std::iter::Peekable;
use std::ops::Bound;

use axum::extract::{Extension, Path, Request, State};
use axum::response::Response;
use fjall::{OptimisticTxKeyspace, OptimisticWriteTx, Slice, Snapshot};
use zerompk::Value;

use crate::Readable;
use crate::overseer::catalog::{SpaceKind, keyspace_name};
use crate::overseer::codec::{KeyRead, PrefixLayout, ReadContext, ValueRead};
use crate::overseer::{
    Access, ApiError, AuditAction, AuditEvent, AuditRow, Data, Grant, Live, OverseerDeleteRequest, OverseerDirection,
    OverseerGetRequest, OverseerInsertRequest, OverseerKeyRequest, OverseerKeyResponse, OverseerPage, OverseerReplaceRequest,
    OverseerRow, OverseerRowFlags, OverseerRowVersion, OverseerScanRequest, OverseerWriteResponse, Provider, Raw, decode,
    space_call, space_write,
};

pub(crate) async fn scan(
    State(provider): State<Provider>,
    grant: Option<Extension<Grant>>,
    Path(space): Path<(String, String)>,
    request: Request,
) -> Response {
    space_call(provider, grant, space, request, Access::Read, |live, index, body| live.scan(index, &decode(body)?)).await
}

pub(crate) async fn get(
    State(provider): State<Provider>,
    grant: Option<Extension<Grant>>,
    Path(space): Path<(String, String)>,
    request: Request,
) -> Response {
    space_call(provider, grant, space, request, Access::Read, |live, index, body| live.get(index, &decode(body)?)).await
}

pub(crate) async fn key(
    State(provider): State<Provider>,
    grant: Option<Extension<Grant>>,
    Path(space): Path<(String, String)>,
    request: Request,
) -> Response {
    space_call(provider, grant, space, request, Access::Read, |live, index, body| live.key(index, &decode(body)?)).await
}

pub(crate) async fn insert(
    State(provider): State<Provider>,
    grant: Option<Extension<Grant>>,
    Path(space): Path<(String, String)>,
    request: Request,
) -> Response {
    space_write(provider, grant, space, request, AuditAction::Insert, |live, index, body, event| {
        live.insert(index, &decode(body)?, event)
    })
    .await
}

pub(crate) async fn replace(
    State(provider): State<Provider>,
    grant: Option<Extension<Grant>>,
    Path(space): Path<(String, String)>,
    request: Request,
) -> Response {
    space_write(provider, grant, space, request, AuditAction::Replace, |live, index, body, event| {
        live.replace(index, &decode(body)?, event)
    })
    .await
}

pub(crate) async fn delete(
    State(provider): State<Provider>,
    grant: Option<Extension<Grant>>,
    Path(space): Path<(String, String)>,
    request: Request,
) -> Response {
    space_write(provider, grant, space, request, AuditAction::Delete, |live, index, body, event| {
        live.delete(index, &decode(body)?, event)
    })
    .await
}

type Entries = Box<dyn Iterator<Item = fjall::Result<(Slice, Slice)>>>;

/// The entries of several keyspaces in key order, each key once, with the value of the first
/// keyspace holding it. A held blob's row is in any of its variants' manifests.
struct Merged {
    sources: Vec<Peekable<Entries>>,
    backward: bool,
}

impl Iterator for Merged {
    type Item = fjall::Result<(Slice, Slice)>;

    fn next(&mut self) -> Option<Self::Item> {
        let backward = self.backward;
        let mut best: Option<(usize, Slice)> = None;
        for (index, source) in self.sources.iter_mut().enumerate() {
            if source.peek().is_some_and(Result::is_err) {
                return source.next();
            }
            if let Some(Ok((key, _))) = source.peek() {
                let ahead = best.as_ref().is_none_or(|(_, best)| {
                    if backward {
                        key > best
                    } else {
                        key < best
                    }
                });
                if ahead {
                    best = Some((index, key.clone()));
                }
            }
        }

        let (index, key) = best?;
        let entry = self.sources[index].next();
        for source in &mut self.sources {
            if source.peek().is_some_and(|peeked| peeked.as_ref().is_ok_and(|(other, _)| *other == key)) {
                source.next();
            }
        }
        entry
    }
}

type KeyRange = (Bound<Vec<u8>>, Bound<Vec<u8>>);

/// The scan's range as bounds, from its prefix, `from`, `to` and cursor, or `None` when it's empty.
fn bounds(request: &OverseerScanRequest<'_>) -> Result<Option<KeyRange>, ApiError> {
    let mut lower: Option<Vec<u8>> = request.prefix.as_ref().map(|prefix| prefix.0.to_vec());
    let mut upper: Option<Vec<u8>> = request.prefix.as_ref().and_then(|prefix| prefix_end(&prefix.0));
    if let Some(from) = &request.from {
        lower = Some(lower.map_or_else(|| from.0.to_vec(), |lower| lower.max(from.0.to_vec())));
    }
    if let Some(to) = &request.to {
        upper = Some(upper.map_or_else(|| to.0.to_vec(), |upper| upper.min(to.0.to_vec())));
    }
    if let (Some(lower), Some(upper)) = (&lower, &upper)
        && lower >= upper
    {
        return Ok(None);
    }

    let Some(cursor) = &request.cursor else {
        return Ok(Some((lower.map_or(Bound::Unbounded, Bound::Included), upper.map_or(Bound::Unbounded, Bound::Excluded))));
    };
    let cursor = cursor.0.to_vec();
    let inside = !cursor.is_empty()
        && lower.as_ref().is_none_or(|lower| cursor >= *lower)
        && upper.as_ref().is_none_or(|upper| cursor < *upper);
    if !inside {
        return Err(ApiError::bad_cursor("The cursor isn't inside the scan's range"));
    }
    Ok(Some(match request.dir {
        OverseerDirection::Forward => (Bound::Excluded(cursor), upper.map_or(Bound::Unbounded, Bound::Excluded)),
        OverseerDirection::Backward => (lower.map_or(Bound::Unbounded, Bound::Included), Bound::Excluded(cursor)),
    }))
}

/// The first key past every key starting with `prefix`, or `None` when nothing is.
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// The versions a stored key starts with, which may be older than the current ones.
fn version_of(layout: PrefixLayout, key: &[u8]) -> Option<OverseerRowVersion> {
    match layout {
        PrefixLayout::None => None,
        PrefixLayout::KeyValueVersion {
            ..
        } => Some(OverseerRowVersion {
            key: *key.first()?,
            value: key.get(1).copied(),
        }),
        PrefixLayout::KeyVersion {
            ..
        } => Some(OverseerRowVersion {
            key: *key.first()?,
            value: None,
        }),
    }
}

/// What happens to a value over the limit: a page leaves it out, and a full read refuses it.
#[derive(Clone, Copy)]
enum ValueCap {
    Truncate(usize),
    Refuse(usize),
}

impl ValueCap {
    /// Whether a value of `len` bytes is left out, or an error when it's refused.
    fn exceeded(self, len: usize) -> Result<bool, ApiError> {
        match self {
            Self::Truncate(limit) | Self::Refuse(limit) if len <= limit => Ok(false),
            Self::Truncate(_) => Ok(true),
            Self::Refuse(limit) => {
                Err(ApiError::too_large(format!("The value is {len} bytes, over the {limit} a full read returns")))
            }
        }
    }
}

impl Live {
    /// The space's own truncation limit, which can't go past what a full read returns.
    fn max_value_bytes(&self, index: usize) -> usize {
        self.space(index)
            .policy
            .max_value_bytes
            .unwrap_or(self.limits.max_value_bytes)
            .min(self.limits.full_value_bytes)
    }

    pub(crate) fn scan(&self, index: usize, request: &OverseerScanRequest<'_>) -> Result<OverseerPage, ApiError> {
        if request.limit == 0 || request.limit > self.limits.page_rows {
            return Err(ApiError::invalid(format!("A page holds 1 to {} rows", self.limits.page_rows)));
        }
        let space = &self.space(index).space;
        let approx_total = space.rows.iter().map(|rows| rows.approximate_len() as u64).max().unwrap_or(0);
        let Some(range) = bounds(request)? else {
            return Ok(OverseerPage {
                rows: Vec::new(),
                next: None,
                exhausted: true,
                approx_total,
            });
        };

        let snapshot = self.database.read_tx();
        let backward = request.dir == OverseerDirection::Backward;
        let sources = space
            .rows
            .iter()
            .map(|rows| {
                let entries = Readable::range(&snapshot, &self.database, rows, range.clone()).map(fjall::Guard::into_inner);
                let entries: Entries = if backward {
                    Box::new(entries.rev())
                } else {
                    Box::new(entries)
                };
                entries.peekable()
            })
            .collect();
        let mut entries = Merged {
            sources,
            backward,
        }
        .peekable();

        let cap = ValueCap::Truncate(self.max_value_bytes(index));
        let mut rows = Vec::new();
        let mut bytes = 0;
        let mut exhausted = true;
        while let Some(entry) = entries.next() {
            let (key, stored) = entry?;
            let mut row = self.row(index, &snapshot, &key, &stored, cap)?;
            let mut row_bytes = encoded_len(&row)?;
            if bytes + row_bytes > self.limits.page_bytes {
                if !rows.is_empty() {
                    exhausted = false;
                    break;
                }
                // A page always makes progress, so a first row too big for it comes without its value
                row = self.row(index, &snapshot, &key, &stored, ValueCap::Truncate(0))?;
                row_bytes = encoded_len(&row)?;
            }
            bytes += row_bytes;
            rows.push(row);
            if rows.len() == request.limit as usize {
                exhausted = entries.peek().is_none();
                break;
            }
        }

        let next = if exhausted {
            None
        } else {
            rows.last().map(|row| row.key.clone())
        };
        Ok(OverseerPage {
            rows,
            next,
            exhausted,
            approx_total,
        })
    }

    pub(crate) fn get(&self, index: usize, request: &OverseerGetRequest<'_>) -> Result<OverseerRow, ApiError> {
        let snapshot = self.database.read_tx();
        let key = &request.key.0;
        let mut stored = None;
        for rows in &self.space(index).space.rows {
            stored = Readable::get(&snapshot, rows, key)?;
            if stored.is_some() {
                break;
            }
        }
        let stored = stored.ok_or_else(|| ApiError::not_found("There's no row under that key"))?;
        let cap = if request.full {
            ValueCap::Refuse(self.limits.full_value_bytes)
        } else {
            ValueCap::Truncate(self.max_value_bytes(index))
        };
        self.row(index, &snapshot, key, &stored, cap)
    }

    pub(crate) fn key(&self, index: usize, request: &OverseerKeyRequest<'_>) -> Result<OverseerKeyResponse, ApiError> {
        let space = &self.space(index).space;
        let raw = space.codec.encode_key(&request.key.0).map_err(|error| ApiError::decode(format!("{error:#}")))?;
        let snapshot = self.database.read_tx();
        let mut exists = false;
        for rows in &space.rows {
            exists = Readable::contains_key(&snapshot, rows, &raw)?;
            if exists {
                break;
            }
        }
        Ok(OverseerKeyResponse {
            raw: Raw::owned(raw),
            exists,
        })
    }

    /// Reads one stored entry into a row. Bad bytes only flag the row. The cap applies to the stored
    /// bytes before anything is decoded, and to the value as it would be sent, which can be larger.
    /// A value over it is still identified, so a truncated row's etag is the one writes compare.
    fn row(&self, index: usize, snapshot: &Snapshot, key: &[u8], stored: &[u8], cap: ValueCap) -> Result<OverseerRow, ApiError> {
        let space = &self.space(index).space;
        let skip = cap.exceeded(stored.len())?;
        let context = ReadContext {
            snapshot,
            max_holds: self.limits.max_holds,
            decode: !skip,
        };
        let read = space.codec.read_value(&context, key, stored)?;
        let mut errors = Vec::new();
        let mut row = OverseerRow {
            key: Raw::owned(key),
            key_value: None,
            version: version_of(space.layout, key),
            value: None,
            target_key: None,
            raw: None,
            etag: Raw::owned(read.etag),
            size: read.size,
            flags: OverseerRowFlags::default(),
            error: None,
        };

        match space.codec.read_key(key) {
            KeyRead::Decoded(value) => row.key_value = Some(Data(value)),
            KeyRead::StaleVersion => row.flags.stale_version = true,
            KeyRead::Undecodable(error) => {
                row.flags.undecodable_key = true;
                errors.push(format!("The key doesn't decode: {error}"));
            }
        }

        if skip {
            row.flags.truncated = true;
        } else {
            match read.value {
                ValueRead::Unread => row.flags.truncated = true,
                _ if row.flags.stale_version => row.raw = Some(Raw::owned(stored)),
                ValueRead::Corrupt(error) => {
                    row.flags.corrupt_value = true;
                    row.raw = Some(Raw::owned(stored));
                    errors.push(format!("The value doesn't decode: {error}"));
                }
                ValueRead::Decoded(value) => {
                    let value = Data(value);
                    if cap.exceeded(encoded_len(&value)?)? {
                        row.flags.truncated = true;
                    } else {
                        row.target_key = self.target_key(index, stored);
                        row.value = Some(value);
                    }
                }
            }
        }

        row.error = (!errors.is_empty()).then(|| errors.join("\n"));
        Ok(row)
    }

    /// For an alias row with a target space, the target row's full stored key: the target's
    /// current version prefix in front of the key the alias stores. The target's rows are all
    /// under its current versions once it has opened, so `get` on it finds the row.
    fn target_key(&self, index: usize, stored: &[u8]) -> Option<Raw<'static>> {
        let target = self.space(self.targets[index]?).space.layout;
        let body = self.space(index).space.codec.target_body(stored)?;
        Some(Raw::owned([target.current().as_slice(), body].concat()))
    }
}

/// fjall's longest key.
const MAX_KEY_LEN: usize = u16::MAX as usize;

/// Each edit runs in one write transaction that reads the row it changes, so a row that changed
/// since the client loaded it fails the edit as `stale`, and one changed by a write that commits
/// meanwhile fails it as `tx_conflict`. Either way nothing is overwritten. It writes exactly that
/// one row, and never anything derived from it. Committing is the last step that can fail, so an
/// edit that answers with an error never committed, and one that committed always says so.
impl Live {
    pub(crate) fn insert(
        &self,
        index: usize,
        request: &OverseerInsertRequest<'_>,
        event: &mut AuditEvent,
    ) -> Result<OverseerWriteResponse, ApiError> {
        self.ensure_editable(index, AuditAction::Insert)?;
        let codec = &self.space(index).space.codec;
        let key = codec.encode_key(&request.key.0).map_err(|error| ApiError::decode(format!("{error:#}")))?;
        if !matches!(codec.read_key(&key), KeyRead::Decoded(_)) {
            return Err(ApiError::decode("The key doesn't read back as its type"));
        }
        if key.len() > MAX_KEY_LEN {
            return Err(ApiError::invalid(format!("The key is {} bytes, over the {MAX_KEY_LEN} a key can be", key.len())));
        }
        event.key = Some(key.clone());

        let snapshot = self.database.read_tx();
        let value = Slice::from(self.encode_value(index, &snapshot, &key, &request.value.0)?);
        let rows = self.rows(index);
        let mut tx = self.database.write_tx()?;
        if let Some(current) = Readable::get(&tx, rows, &key)? {
            return Err(ApiError::exists(self.shown_row(index, &snapshot, &key, &current)?));
        }
        self.ensure_no_twin(index, &tx, &snapshot, &key)?;
        tx.insert(rows, key.clone(), value.clone());
        let (after, row) = self.written(index, &snapshot, &key, value)?;
        self.commit(tx)?;

        event.after = Some(after);
        Ok(OverseerWriteResponse {
            row: Some(row),
        })
    }

    /// Replaces a row's whole value. A corrupt value under a current key can be replaced, which is
    /// how it gets repaired, but a row under old versions or with an undecodable key can't, since a
    /// current value under that key would be corrupt too.
    pub(crate) fn replace(
        &self,
        index: usize,
        request: &OverseerReplaceRequest<'_>,
        event: &mut AuditEvent,
    ) -> Result<OverseerWriteResponse, ApiError> {
        self.ensure_editable(index, AuditAction::Replace)?;
        let key = &request.key.0;
        event.key = Some(key.to_vec());

        let snapshot = self.database.read_tx();
        let mut tx = self.database.write_tx()?;
        let before = self.matching(index, &tx, &snapshot, key, &request.if_match.0)?;
        if !matches!(self.space(index).space.codec.read_key(key), KeyRead::Decoded(_)) {
            return Err(ApiError::not_replaceable(self.shown_row(index, &snapshot, key, &before.stored)?));
        }
        self.ensure_no_twin(index, &tx, &snapshot, key)?;
        let value = Slice::from(self.encode_value(index, &snapshot, key, &request.value.0)?);
        tx.insert(self.rows(index), key.to_vec(), value.clone());
        let (after, row) = self.written(index, &snapshot, key, value)?;
        self.commit(tx)?;

        event.before = Some(before);
        event.after = Some(after);
        Ok(OverseerWriteResponse {
            row: Some(row),
        })
    }

    /// Deletes a row, or in a blob space the blob, whose etag is its blob id. Rows under old
    /// versions and with undecodable keys can be deleted too.
    pub(crate) fn delete(
        &self,
        index: usize,
        request: &OverseerDeleteRequest<'_>,
        event: &mut AuditEvent,
    ) -> Result<OverseerWriteResponse, ApiError> {
        self.ensure_editable(index, AuditAction::Delete)?;
        let key = &request.key.0;
        event.key = Some(key.to_vec());

        let snapshot = self.database.read_tx();
        let mut tx = self.database.write_tx()?;
        let before = self.matching(index, &tx, &snapshot, key, &request.if_match.0)?;
        self.ensure_no_twin(index, &tx, &snapshot, key)?;
        self.ensure_no_holds(index, &tx, &snapshot, key, &before.stored)?;
        match &self.space(index).space.blobs {
            Some(blobs) => blobs.remove(&mut tx, key)?,
            None => tx.remove(self.rows(index), key.to_vec()),
        }
        self.commit(tx)?;

        event.before = Some(before);
        Ok(OverseerWriteResponse {
            row: None,
        })
    }

    /// Refuses an edit the space doesn't allow, with the reason: any edit of a read-only or held
    /// blob space, and anything but a delete in a blob space. Sealed spaces never get this far.
    fn ensure_editable(&self, index: usize, edit: AuditAction) -> Result<(), ApiError> {
        let entry = self.space(index);
        if let Some(reason) = entry.read_only() {
            return Err(ApiError::read_only_space(reason));
        }
        if entry.space.kind == SpaceKind::Blob && edit != AuditAction::Delete {
            return Err(ApiError::read_only_space("Blobs can only be deleted"));
        }
        Ok(())
    }

    /// The one keyspace a writable space keeps its rows in.
    fn rows(&self, index: usize) -> &OptimisticTxKeyspace {
        &self.space(index).space.rows[0]
    }

    /// A row as it would be shown, for the response and for conflicts.
    fn shown_row(&self, index: usize, snapshot: &Snapshot, key: &[u8], stored: &[u8]) -> Result<OverseerRow, ApiError> {
        self.row(index, snapshot, key, stored, ValueCap::Truncate(self.max_value_bytes(index)))
    }

    /// The row a write leaves, as audited and as the response shows it.
    fn written(&self, index: usize, snapshot: &Snapshot, key: &[u8], stored: Slice) -> Result<(AuditRow, OverseerRow), ApiError> {
        let row = self.shown_row(index, snapshot, key, &stored)?;
        Ok((self.audit_row(index, snapshot, key, stored)?, row))
    }

    /// A stored row's etag and bytes, as audited.
    fn audit_row(&self, index: usize, snapshot: &Snapshot, key: &[u8], stored: Slice) -> Result<AuditRow, ApiError> {
        let context = ReadContext {
            snapshot,
            max_holds: 0,
            decode: false,
        };
        let etag = self.space(index).space.codec.read_value(&context, key, &stored)?.etag;
        Ok(AuditRow {
            etag,
            stored,
        })
    }

    /// The row under `key` as `tx` reads it, as long as its etag is still `if_match`. A missing row
    /// answers 404, and a changed one 409 `stale` with the row as it is now.
    fn matching(
        &self,
        index: usize,
        tx: &OptimisticWriteTx,
        snapshot: &Snapshot,
        key: &[u8],
        if_match: &[u8],
    ) -> Result<AuditRow, ApiError> {
        let stored =
            Readable::get(tx, self.rows(index), key)?.ok_or_else(|| ApiError::not_found("There's no row under that key"))?;
        let row = self.audit_row(index, snapshot, key, stored)?;
        if row.etag[..] != *if_match {
            return Err(ApiError::stale(self.shown_row(index, snapshot, key, &row.stored)?));
        }
        Ok(row)
    }

    /// The stored form of a request's value, which must read back as its type, so nothing that
    /// would show as corrupt is ever written.
    fn encode_value(&self, index: usize, snapshot: &Snapshot, key: &[u8], value: &Value<'_>) -> Result<Vec<u8>, ApiError> {
        let codec = &self.space(index).space.codec;
        let stored = codec.encode_value(value).map_err(|error| ApiError::decode(format!("{error:#}")))?;
        let context = ReadContext {
            snapshot,
            max_holds: 0,
            decode: true,
        };
        if let ValueRead::Corrupt(error) = codec.read_value(&context, key, &stored)?.value {
            return Err(ApiError::decode(format!("The value doesn't read back as its type: {error}")));
        }
        Ok(stored)
    }

    /// Refuses to edit a current row whose key body is also stored under other versions the schema
    /// map records, since the next open would migrate that row over the edit. The lookups are reads
    /// of `tx`, so a twin written meanwhile fails the commit.
    fn ensure_no_twin(&self, index: usize, tx: &OptimisticWriteTx, snapshot: &Snapshot, key: &[u8]) -> Result<(), ApiError> {
        let layout = self.space(index).space.layout;
        let Some(body) = layout.body(key).filter(|_| layout != PrefixLayout::None) else {
            return Ok(());
        };
        let rows = self.rows(index);
        // A versioned space's schema map entry is named after its rows' keyspace
        let (keys, values) = self.schema_map.recorded_versions(tx, keyspace_name(rows))?;
        for prefix in twin_prefixes(layout, keys, values) {
            let twin = [prefix.as_slice(), body].concat();
            if let Some(stored) = Readable::get(tx, rows, &twin)? {
                return Err(ApiError::stale_twin(self.shown_row(index, snapshot, &twin, &stored)?));
            }
        }
        Ok(())
    }

    /// Refuses to delete a row that's still a holder in a held blob space, since nothing would
    /// release its holds afterwards and their blobs would be kept for good. The lookups are reads of
    /// `tx`, so a hold taken meanwhile fails the commit.
    fn ensure_no_holds(
        &self,
        index: usize,
        tx: &OptimisticWriteTx,
        snapshot: &Snapshot,
        key: &[u8],
        stored: &[u8],
    ) -> Result<(), ApiError> {
        let Some(holder) = self.space(index).space.layout.body(key) else {
            return Ok(());
        };
        for &held in &self.holders[index] {
            let entry = self.space(held);
            if let Some(blobs) = &entry.space.blobs
                && blobs.holds_anything(tx, holder)?
            {
                return Err(ApiError::holds_blobs(&entry.id).with_row(self.shown_row(index, snapshot, key, stored)?));
            }
        }
        Ok(())
    }

    /// Commits `tx`, unless the database has closed, in which case nothing is written.
    fn commit(&self, tx: OptimisticWriteTx) -> Result<(), ApiError> {
        let committed = self.gate.write(|| tx.commit()).map_err(|_| ApiError::unavailable())?;
        committed?.map_err(|_| ApiError::tx_conflict())
    }
}

/// Every version prefix the recorded key and value versions make, other than the current one.
fn twin_prefixes(layout: PrefixLayout, mut keys: Vec<u8>, mut values: Vec<u8>) -> Vec<Vec<u8>> {
    let mut prefixes: Vec<Vec<u8>> = match layout {
        PrefixLayout::None => Vec::new(),
        PrefixLayout::KeyValueVersion {
            key,
            value,
        } => {
            keys.push(key);
            values.push(value);
            keys.iter().flat_map(|&key| values.iter().map(move |&value| vec![key, value])).collect()
        }
        PrefixLayout::KeyVersion {
            key,
        } => {
            keys.push(key);
            keys.into_iter().map(|key| vec![key]).collect()
        }
    };
    prefixes.sort();
    prefixes.dedup();
    prefixes.retain(|prefix| *prefix != layout.current());
    prefixes
}

fn encoded_len(value: &impl zerompk::ToMessagePack) -> Result<usize, ApiError> {
    Ok(zerompk::to_msgpack_vec(value).map_err(anyhow::Error::from)?.len())
}
