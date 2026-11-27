//! Blob downloads: stateless tickets, and the streamed, ranged download a ticket opens.

use std::fmt::Write as _;
use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::{Body, Bytes};
use axum::extract::{Extension, Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use http_range_header::RangeUnsatisfiableError;
use tokio::sync::mpsc;

use crate::LargeBlobReader;
use crate::managed_database::{Gate, GateEntry};
use crate::overseer::catalog::{BlobMeta, SpaceKind};
use crate::overseer::{
    Access, ApiError, Grant, Live, OverseerTicket, OverseerTicketRequest, Provider, blocking, current, decode, space_call,
};

pub(crate) async fn ticket(
    State(provider): State<Provider>,
    grant: Option<Extension<Grant>>,
    Path(space): Path<(String, String)>,
    request: Request,
) -> Response {
    space_call(provider, grant, space, request, Access::Read, |live, index, body| live.ticket(index, &decode(body)?)).await
}

/// What a ticket grants: one blob, or one variant of a held blob, as it was when the ticket was
/// issued. It's signed with the Overseer's secret, so it can't be changed, and it dies with that
/// Overseer.
struct Ticket {
    expires: u64,
    inline: bool,
    blob_id: [u8; 16],
    space: u32,
    variant: Option<u16>,
    key: Vec<u8>,
}

const MAC_LEN: usize = 32;
const FIELDS_LEN: usize = 8 + 1 + 16 + 4 + 1 + 2;

impl Ticket {
    /// The fields, then the key, signed with a keyed blake3 hash in front, as unpadded URL-safe
    /// base64.
    fn encode(&self, secret: &[u8; 32]) -> String {
        let mut fields = Vec::with_capacity(FIELDS_LEN + self.key.len());
        fields.extend_from_slice(&self.expires.to_be_bytes());
        fields.push(u8::from(self.inline));
        fields.extend_from_slice(&self.blob_id);
        fields.extend_from_slice(&self.space.to_be_bytes());
        fields.push(u8::from(self.variant.is_some()));
        fields.extend_from_slice(&self.variant.unwrap_or(0).to_be_bytes());
        fields.extend_from_slice(&self.key);
        let mac = blake3::keyed_hash(secret, &fields);
        URL_SAFE_NO_PAD.encode([mac.as_bytes().as_slice(), &fields].concat())
    }

    /// The ticket, if it's well formed and signed with `secret`.
    fn decode(encoded: &str, secret: &[u8; 32]) -> Option<Self> {
        let bytes = URL_SAFE_NO_PAD.decode(encoded).ok()?;
        let (mac, fields) = bytes.split_at_checked(MAC_LEN)?;
        // blake3's Hash compares in constant time
        if blake3::keyed_hash(secret, fields) != blake3::Hash::from_bytes(mac.try_into().ok()?) {
            return None;
        }
        let (head, key) = fields.split_at_checked(FIELDS_LEN)?;
        let variant = u16::from_be_bytes(head[30..32].try_into().ok()?);
        Some(Self {
            expires: u64::from_be_bytes(head[..8].try_into().ok()?),
            inline: head[8] != 0,
            blob_id: head[9..25].try_into().ok()?,
            space: u32::from_be_bytes(head[25..29].try_into().ok()?),
            variant: (head[29] != 0).then_some(variant),
            key: key.to_vec(),
        })
    }
}

fn now() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs())
}

impl Live {
    pub(crate) fn ticket(&self, index: usize, request: &OverseerTicketRequest<'_>) -> Result<OverseerTicket, ApiError> {
        let space = &self.space(index).space;
        let blobs = space.blobs.as_ref().ok_or_else(|| ApiError::invalid("Only blob spaces have downloads"))?;
        let variant = match (&space.kind, &request.variant) {
            (
                SpaceKind::HeldBlob {
                    variants,
                },
                Some(name),
            ) => Some(
                variants
                    .iter()
                    .position(|variant| variant == name)
                    .ok_or_else(|| ApiError::invalid(format!("The space has no variant '{name}'")))?,
            ),
            (
                SpaceKind::HeldBlob {
                    ..
                },
                None,
            ) => return Err(ApiError::invalid("A held blob download needs a variant")),
            (_, Some(_)) => return Err(ApiError::invalid("A plain blob space has no variants")),
            (_, None) => None,
        };

        let snapshot = self.database.read_tx();
        let reader = blobs
            .reader(&snapshot, &request.key.0, variant)?
            .ok_or_else(|| ApiError::not_found("There's no blob under that key"))?;
        let expires = now().saturating_add(self.limits.ticket_lifetime.as_secs());
        let ticket = Ticket {
            expires,
            inline: request.inline,
            blob_id: reader.blob_id(),
            space: u32::try_from(index).map_err(anyhow::Error::from)?,
            variant: variant.map(u16::try_from).transpose().map_err(anyhow::Error::from)?,
            key: request.key.0.to_vec(),
        };
        Ok(OverseerTicket {
            url: format!("dl/{}", ticket.encode(&self.secret)),
            expires,
        })
    }

    /// Checks a ticket against the blob as it is now, and works out what to send of it.
    fn prepare_download(&self, ticket: &str, headers: &HeaderMap) -> Result<Download, ApiError> {
        let ticket = Ticket::decode(ticket, &self.secret).ok_or_else(|| ApiError::forbidden("The download link isn't valid"))?;
        if ticket.expires < now() {
            return Err(ApiError::ticket_expired());
        }
        let index = usize::try_from(ticket.space).map_err(anyhow::Error::from)?;
        let entry = self.catalog.spaces.get(index).ok_or_else(ApiError::ticket_expired)?;
        // Tickets are never issued for sealed spaces, and this makes sure one can't be served
        self.ensure_unsealed(index)?;
        let blobs = entry.space.blobs.as_ref().ok_or_else(ApiError::ticket_expired)?;
        let variant = ticket.variant.map(usize::from);

        let snapshot = self.database.read_tx();
        let reader = blobs.reader(&snapshot, &ticket.key, variant)?.ok_or_else(ApiError::ticket_expired)?;
        if reader.blob_id() != ticket.blob_id {
            return Err(ApiError::ticket_expired());
        }
        let meta = match (&entry.policy.blob_meta, entry.space.layout.body(&ticket.key)) {
            (Some(meta), Some(key)) => meta(key, variant.and_then(|variant| blobs.handle(variant)), &snapshot),
            _ => None,
        };
        Ok(Download::new(reader, meta, ticket.inline, headers))
    }
}

/// A download, worked out from its headers before anything is read: what range to send, and the
/// headers to send it with.
struct Download {
    reader: LargeBlobReader,
    status: StatusCode,
    headers: HeaderMap,
    start: u64,
    len: u64,
}

impl Download {
    fn new(reader: LargeBlobReader, meta: Option<BlobMeta>, inline: bool, request: &HeaderMap) -> Self {
        let total = reader.total_len();
        let etag = format!("\"{:032x}\"", u128::from_be_bytes(reader.blob_id()));
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        headers.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("sandbox"));
        if let Ok(etag) = HeaderValue::from_str(&etag) {
            headers.insert(header::ETAG, etag);
        }

        let (status, start, len) = match requested_range(request, &etag, total) {
            Ok(None) => (StatusCode::OK, 0, total),
            Ok(Some((start, end))) => {
                headers.insert(header::CONTENT_RANGE, content_range(&format!("bytes {start}-{end}/{total}")));
                (StatusCode::PARTIAL_CONTENT, start, end - start + 1)
            }
            Err(()) => {
                headers.insert(header::CONTENT_RANGE, content_range(&format!("bytes */{total}")));
                return Self {
                    reader,
                    status: StatusCode::RANGE_NOT_SATISFIABLE,
                    headers,
                    start: 0,
                    len: 0,
                };
            }
        };

        let meta = meta.unwrap_or_default();
        let content_type = HeaderValue::from_str(&meta.content_type)
            .ok()
            .filter(|_| !meta.content_type.is_empty())
            .unwrap_or(HeaderValue::from_static("application/octet-stream"));
        headers.insert(header::CONTENT_TYPE, content_type);
        headers.insert(header::CONTENT_DISPOSITION, disposition(inline && meta.inline_safe, &meta.filename));
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
        Self {
            reader,
            status,
            headers,
            start,
            len,
        }
    }

    /// Streams the range from a blocking thread over a bounded channel. That thread holds the
    /// reader and the gate entry, so the download counts as live while it reads, and closing the
    /// database ends it at the next chunk, or while it waits on a client that stopped reading. The
    /// body only ever holds chunks already read, so it doesn't count.
    fn respond(self, gate: Arc<Gate>, entry: GateEntry) -> Response {
        let Self {
            reader,
            status,
            headers,
            start,
            len,
        } = self;
        if status == StatusCode::RANGE_NOT_SATISFIABLE {
            drop(reader);
            drop(entry);
            return (status, headers).into_response();
        }

        let (sender, receiver) = mpsc::channel(4);
        let pump = Pump {
            reader,
            gate,
            sender,
            runtime: tokio::runtime::Handle::current(),
            start,
            len,
            _entry: entry,
        };
        tokio::task::spawn_blocking(move || pump.run());
        let body =
            futures_util::stream::unfold(
                receiver,
                |mut receiver| async move { receiver.recv().await.map(|chunk| (chunk, receiver)) },
            );
        (status, headers, Body::from_stream(body)).into_response()
    }
}

/// The blocking side of a download. The reader is declared before the entry, so its handle is gone
/// by the time the entry is.
struct Pump {
    reader: LargeBlobReader,
    gate: Arc<Gate>,
    sender: mpsc::Sender<io::Result<Bytes>>,
    runtime: tokio::runtime::Handle,
    start: u64,
    len: u64,
    _entry: GateEntry,
}

/// How long a download waits on a client that isn't reading before it checks the database is still open
const CLOSING_CHECK_INTERVAL: Duration = Duration::from_millis(250);

impl Pump {
    /// Sends `len` bytes from `start` one chunk at a time, until the client goes away. A chunk that
    /// can't be read, or the database closing, sends an error, which cuts the response off.
    fn run(mut self) {
        let mut skip = self.reader.seek(self.start);
        let mut remaining = self.len;
        while remaining > 0 {
            let chunk = self.gate.ensure_open().and_then(|()| {
                self.reader.next_chunk()?.ok_or_else(|| anyhow::anyhow!("The blob ended before its recorded length"))
            });
            let mut chunk = match chunk {
                Ok(chunk) => Bytes::from(chunk),
                Err(error) => {
                    log::warn!("Overseer download stopped: {error:#}");
                    self.send(Err(io::Error::other(error)));
                    return;
                }
            };
            chunk = chunk.slice(skip.min(chunk.len())..);
            skip = 0;
            if let Ok(remaining) = usize::try_from(remaining)
                && chunk.len() > remaining
            {
                chunk.truncate(remaining);
            }
            remaining -= chunk.len() as u64;
            if !self.send(Ok(chunk)) {
                return;
            }
        }
    }

    /// Hands the body a chunk, waiting while the client reads slowly. False once the client is
    /// gone, or the database starts closing while it waits, since the reader keeps it open.
    fn send(&self, chunk: io::Result<Bytes>) -> bool {
        loop {
            match self.runtime.block_on(tokio::time::timeout(CLOSING_CHECK_INTERVAL, self.sender.reserve())) {
                Ok(Ok(permit)) => {
                    permit.send(chunk);
                    return true;
                }
                Ok(Err(_)) => return false,
                Err(_) if self.gate.ensure_open().is_err() => return false,
                Err(_) => {}
            }
        }
    }
}

/// The single byte range to send, as inclusive offsets, `None` for the whole blob, or `Err` when
/// the range can't be satisfied. Anything but one valid range for the current blob gets the whole
/// blob: no `Range`, an `If-Range` naming another version, several ranges, or a malformed header.
fn requested_range(headers: &HeaderMap, etag: &str, total: u64) -> Result<Option<(u64, u64)>, ()> {
    let Some(range) = headers.get(header::RANGE).and_then(|range| range.to_str().ok()) else {
        return Ok(None);
    };
    if headers.get(header::IF_RANGE).is_some_and(|if_range| if_range.as_bytes() != etag.as_bytes()) {
        return Ok(None);
    }
    let Ok(parsed) = http_range_header::parse_range_header(range) else {
        return Ok(None);
    };
    if parsed.len() != 1 {
        return Ok(None);
    }
    match parsed.validate(total) {
        Ok(ranges) => Ok(ranges.first().map(|range| (*range.start(), *range.end()))),
        Err(RangeUnsatisfiableError::Unsatisfiable) => Err(()),
        Err(_) => Ok(None),
    }
}

/// `inline` or `attachment`, with the file name both as plain ASCII and percent-encoded UTF-8 for
/// browsers that read it.
fn disposition(inline: bool, filename: &str) -> HeaderValue {
    let kind = if inline {
        "inline"
    } else {
        "attachment"
    };
    if filename.is_empty() {
        return HeaderValue::from_static(kind);
    }
    let ascii: String = filename
        .chars()
        .map(|c| {
            if c == ' ' || (c.is_ascii_graphic() && c != '"' && c != '\\') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let mut encoded = String::new();
    for byte in filename.bytes() {
        if byte.is_ascii_alphanumeric() || b"!#$&+-.^_`|~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    HeaderValue::from_str(&format!("{kind}; filename=\"{ascii}\"; filename*=UTF-8''{encoded}"))
        .unwrap_or(HeaderValue::from_static(kind))
}

/// A `Content-Range` value, which is only ever ASCII.
fn content_range(value: &str) -> HeaderValue {
    HeaderValue::from_str(value).unwrap_or(HeaderValue::from_static("bytes */0"))
}

/// `GET /dl/{ticket}`, which needs no grant, since the ticket is the authorization.
pub(crate) async fn download(State(provider): State<Provider>, Path(ticket): Path<String>, headers: HeaderMap) -> Response {
    let result = async {
        let overseer = current(&provider)?;
        let admitted = overseer.admit()?;
        let (download, entry) = blocking(move || {
            let download = admitted.prepare_download(&ticket, &headers)?;
            Ok((download, admitted.into_entry()))
        })
        .await?;
        Ok::<_, ApiError>(download.respond(overseer.gate.clone(), entry))
    };
    result.await.unwrap_or_else(IntoResponse::into_response)
}
