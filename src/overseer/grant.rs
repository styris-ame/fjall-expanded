//! Who's asking, as the app's middleware decides. The types are prefixed for the app's shared
//! bindings namespace, and re-exported under their short names.

use zerompk::ToMessagePack;

/// How much a grant allows, each level including the ones before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub enum OverseerAccess {
    /// Rows, blob downloads and stats
    Read,
    /// Inserts, replaces and deletes too
    Write,
    /// Maintenance too: flush, compact and rotate
    Admin,
}

/// Who a grant belongs to, for the audit trail.
#[derive(Clone, Debug, PartialEq, Eq, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerPrincipal {
    pub id: String,
    pub label: String,
}

/// What the app's middleware inserts into a request's extensions to let it through. Every route
/// answers 401 without one, except ticket downloads.
#[derive(Clone, Debug, PartialEq, Eq, ToMessagePack, specta::Type)]
#[msgpack(map)]
pub struct OverseerGrant {
    pub principal: OverseerPrincipal,
    pub access: OverseerAccess,
}

impl OverseerGrant {
    pub fn new(id: impl ToString, label: impl Into<String>, access: OverseerAccess) -> Self {
        Self {
            principal: OverseerPrincipal {
                id: id.to_string(),
                label: label.into(),
            },
            access,
        }
    }
}
