//! What Overseer tells the app after every write and maintenance request that passed auth, and when
//! a background compaction finishes.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use fjall::Slice;

use crate::overseer::Principal;

/// Called with every [`AuditEvent`], from a blocking thread, after the change has committed.
pub(crate) type AuditFn = Arc<dyn Fn(&AuditEvent) + Send + Sync>;

/// A request's event as its work fills it in, and what has to wait until the app has been told.
pub(crate) struct Audit {
    pub(crate) event: AuditEvent,
    after: Option<Box<dyn FnOnce() + Send>>,
}

impl Audit {
    pub(crate) fn new(event: AuditEvent) -> Self {
        Self {
            event,
            after: None,
        }
    }

    /// Runs `after` once the request's own event has gone to the app, or when the request fails
    /// to get that far.
    pub(crate) fn after_notify(&mut self, after: impl FnOnce() + Send + 'static) {
        self.after = Some(Box::new(after));
    }

    /// Hands the event to the app, then runs what was waiting on it.
    pub(crate) fn finish(self, audit: Option<&AuditFn>) {
        notify(audit, &self.event);
        if let Some(after) = self.after {
            after();
        }
    }
}

/// Hands `event` to the app. A panic in its callback is only logged, since the change it reports
/// has already committed and the request must still say so.
pub(crate) fn notify(audit: Option<&AuditFn>, event: &AuditEvent) {
    let Some(audit) = audit else {
        return;
    };
    if catch_unwind(AssertUnwindSafe(|| audit(event))).is_err() {
        log::error!("Overseer's audit callback panicked on a {:?} event", event.action);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuditAction {
    Insert,
    Replace,
    Delete,
    Flush,
    Rotate,
    Compact,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuditOutcome {
    /// The row was written, or the maintenance done
    Done,
    /// A compaction started in the background. It's audited again when it finishes.
    Started,
    /// Refused or failed with the error the request answered, so its edit never committed. A
    /// compaction's second event has `internal` here when the compaction itself failed.
    Failed {
        status: u16,
        code: String,
        message: String,
    },
}

/// A row as stored before or after a write: its etag and its stored bytes. For a blob that's its
/// manifest, with the blob id as the etag.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditRow {
    pub etag: [u8; 16],
    pub stored: Slice,
}

/// One audited request. It's also the app's change notification: once a write is done, any cached
/// copy of the row under `space` and `key` is stale, and writing it back would undo the edit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuditEvent {
    pub principal: Principal,
    pub action: AuditAction,
    /// The space a row route named, as `namespace/name`
    pub space: Option<String>,
    /// The keyspace a maintenance route named
    pub keyspace: Option<String>,
    /// The row's full stored key, once the request got far enough to know it
    pub key: Option<Vec<u8>>,
    /// The row before a done replace or delete
    pub before: Option<AuditRow>,
    /// The row after a done insert or replace
    pub after: Option<AuditRow>,
    pub outcome: AuditOutcome,
}

impl AuditEvent {
    pub(crate) fn new(principal: Principal, action: AuditAction, space: Option<String>) -> Self {
        Self {
            principal,
            action,
            space,
            keyspace: None,
            key: None,
            before: None,
            after: None,
            outcome: AuditOutcome::Done,
        }
    }
}
