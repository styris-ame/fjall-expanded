//! Stats and maintenance over every keyspace, sealed spaces, search indexes, held blob internals
//! and fjall-expanded's own keyspaces included.

use std::collections::HashSet;
use std::mem::DropGuard;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{MutexGuard, PoisonError, mpsc};

use anyhow::anyhow;
use axum::extract::{Extension, Request, State};
use axum::http::StatusCode;
use axum::response::Response;
use fjall::{AbstractTree, KeyspaceCreateOptions};

use crate::managed_database::Work;
use crate::overseer::audit::{Audit, notify};
use crate::overseer::{
    Access, Admitted, ApiError, AuditAction, AuditOutcome, Grant, Live, OverseerKeyspaceStats, OverseerMaintenanceRequest,
    OverseerMaintenanceResponse, OverseerStats, Provider, audited, call, decode,
};

pub(crate) async fn stats(State(provider): State<Provider>, grant: Option<Extension<Grant>>) -> Response {
    call(provider, grant, Access::Read, Live::stats).await
}

pub(crate) async fn flush(State(provider): State<Provider>, grant: Option<Extension<Grant>>, request: Request) -> Response {
    maintenance(provider, grant, request, Task::Flush).await
}

pub(crate) async fn rotate(State(provider): State<Provider>, grant: Option<Extension<Grant>>, request: Request) -> Response {
    maintenance(provider, grant, request, Task::Rotate).await
}

/// Answers 202 once the compaction has started.
pub(crate) async fn compact(State(provider): State<Provider>, grant: Option<Extension<Grant>>, request: Request) -> Response {
    let mut response = maintenance(provider, grant, request, Task::Compact).await;
    if response.status() == StatusCode::OK {
        *response.status_mut() = StatusCode::ACCEPTED;
    }
    response
}

#[derive(Clone, Copy)]
enum Task {
    /// Rotates the memtable and waits until it's written out as a disk table
    Flush,
    /// Rotates the memtable without waiting
    Rotate,
    /// A major compaction, in the background
    Compact,
}

async fn maintenance(provider: Provider, grant: Option<Extension<Grant>>, request: Request, task: Task) -> Response {
    let action = match task {
        Task::Flush => AuditAction::Flush,
        Task::Rotate => AuditAction::Rotate,
        Task::Compact => AuditAction::Compact,
    };
    audited(provider, grant, action, None, request, move |admitted, body, audit| {
        let request: OverseerMaintenanceRequest = decode(body)?;
        audit.event.keyspace = Some(request.keyspace.clone());
        maintain(admitted, task, &request.keyspace, audit)
    })
    .await
}

/// Runs `task` on the keyspace `name`. Flushes and rotations write through the closing gate, so
/// none starts once the database has closed.
fn maintain(admitted: &Admitted, task: Task, name: &str, audit: &mut Audit) -> Result<OverseerMaintenanceResponse, ApiError> {
    // Checked first, since opening a keyspace that isn't there would create it. Keyspaces are only
    // deleted while a database opens, so it's still there below.
    if !admitted.database.keyspace_exists(name) {
        return Err(ApiError::no_such_keyspace(name));
    }
    let background = match task {
        Task::Flush | Task::Rotate => {
            let keyspace = admitted.database.keyspace(name, KeyspaceCreateOptions::default)?;
            let keyspace = keyspace.inner();
            let done = admitted.gate.write(|| match task {
                Task::Flush => keyspace.rotate_memtable_and_wait(),
                _ => keyspace.rotate_memtable().map(drop),
            });
            done.map_err(|_| ApiError::unavailable())??;
            false
        }
        Task::Compact => {
            start_compaction(admitted, name, audit)?;
            true
        }
    };
    Ok(OverseerMaintenanceResponse {
        keyspace: name.to_owned(),
        background,
    })
}

/// A compaction's own share of the handles and its gate entry, which keeps closing the database
/// waiting for it. Dropping it clears the keyspace's running flag, however the compaction ends.
type Compaction = DropGuard<(Admitted, String), fn((Admitted, String))>;

/// Starts a major compaction on its own thread, one per keyspace at a time, and audits it again
/// when it finishes, never before the request's own event.
fn start_compaction(admitted: &Admitted, name: &str, audit: &mut Audit) -> Result<(), ApiError> {
    let job = admitted.background(Work::OverseerCompaction)?;
    if !job.compacting().insert(name.to_owned()) {
        return Err(ApiError::busy(name));
    }
    let compaction = Compaction::new((job, name.to_owned()), |(job, name)| {
        job.compacting().remove(&name);
    });

    let mut finished = audit.event.clone();
    let callback = admitted.audit.clone();
    let (request_told, told) = mpsc::channel::<()>();
    std::thread::Builder::new()
        .name("overseer-compaction".to_owned())
        .spawn(move || {
            let (job, name) = &*compaction;
            let result = catch_unwind(AssertUnwindSafe(|| {
                // A local, so the handle is gone before the compaction's gate entry
                let keyspace = job.database.keyspace(name, KeyspaceCreateOptions::default)?;
                keyspace.inner().major_compact()
            }));
            drop(compaction);

            finished.outcome = match result {
                Ok(Ok(())) => AuditOutcome::Done,
                Ok(Err(error)) => failed(&anyhow!(error)),
                Err(_) => failed(&anyhow!("The compaction panicked")),
            };
            // Ends once the request's event has gone out, when its sender drops
            let _ = told.recv();
            notify(callback.as_ref(), &finished);
        })
        .map_err(anyhow::Error::from)?;
    audit.event.outcome = AuditOutcome::Started;
    audit.after_notify(move || drop(request_told));
    Ok(())
}

fn failed(error: &anyhow::Error) -> AuditOutcome {
    log::error!("Overseer compaction failed: {error:#}");
    AuditOutcome::Failed {
        status: StatusCode::INTERNAL_SERVER_ERROR.as_u16(),
        code: "internal".to_owned(),
        message: format!("{error:#}"),
    }
}

/// Stats show sealed spaces, search indexes and system keyspaces by name and size only, never
/// what's in them.
impl Live {
    fn compacting(&self) -> MutexGuard<'_, HashSet<String>> {
        self.compacting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stats(&self) -> Result<OverseerStats, ApiError> {
        let database = self.database.inner();
        let mut names = self.database.list_keyspace_names();
        names.sort();

        let mut keyspaces = Vec::with_capacity(names.len());
        for name in names {
            // Listed, so it exists, and the options are never used
            let keyspace = self.database.keyspace(&name, KeyspaceCreateOptions::default)?;
            let keyspace = keyspace.inner();
            let name = name.to_string();
            let owner = self.catalog.owner(&name);
            keyspaces.push(OverseerKeyspaceStats {
                space: owner.and_then(|(space, _)| space).map(ToString::to_string),
                kind: owner.map(|(_, kind)| kind.to_owned()),
                disk_space: keyspace.disk_space(),
                memtable_size: keyspace.tree.active_memtable().size(),
                approximate_len: keyspace.approximate_len() as u64,
                table_count: keyspace.table_count() as u64,
                blob_file_count: keyspace.blob_file_count() as u64,
                running: self.compacting().contains(&name).then(|| "compact".to_owned()),
                name,
            });
        }

        Ok(OverseerStats {
            disk_space: database.disk_space()?,
            write_buffer_size: database.write_buffer_size(),
            outstanding_flushes: database.outstanding_flushes() as u64,
            active_compactions: database.active_compactions() as u64,
            journal_count: database.journal_count() as u64,
            journal_disk_space: database.journal_disk_space()?,
            cache_capacity: database.cache_capacity(),
            cache_size: database.cache_size(),
            keyspaces,
        })
    }
}
