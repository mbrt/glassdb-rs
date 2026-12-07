//! A [`Backend`] decorator that logs every operation at debug level. Ported
//! from the Go `middleware.BackendLogger` (using `tracing` instead of `slog`).

use std::sync::Arc;

use async_trait::async_trait;
use glassdb_concurr::rt;

use crate::{Backend, BackendError, ListCursor, ListLimit, ListPage, ReadReply, Revision};

/// A [`Backend`] decorator that emits a `tracing` debug event on the
/// `glassdb::backend` target for every operation, tagged with the configured
/// backend id and with the model time that the operation took.
pub struct BackendLogger {
    inner: Arc<dyn Backend>,
    id: String,
}

impl BackendLogger {
    /// Wraps `inner`, labelling each logged operation with `id`.
    pub fn new(inner: Arc<dyn Backend>, id: impl Into<String>) -> Self {
        BackendLogger {
            inner,
            id: id.into(),
        }
    }
}

fn read_reply_summary(r: &Result<ReadReply, BackendError>) -> String {
    match r {
        Ok(r) => format!("{{cont[size]={}, v={:?}}}", r.contents.len(), r.revision),
        Err(e) => format!("err={e}"),
    }
}

fn revision_summary(r: &Result<Revision, BackendError>) -> String {
    match r {
        Ok(v) => format!("{v:?}"),
        Err(e) => format!("err={e}"),
    }
}

#[async_trait]
impl Backend for BackendLogger {
    async fn read(&self, path: &str) -> Result<ReadReply, BackendError> {
        let started = rt::Instant::now();
        let r = self.inner.read(path).await;
        tracing::debug!(
            target: "glassdb::backend",
            backend_id = %self.id,
            took = ?started.elapsed(),
            path,
            res = %read_reply_summary(&r),
            "Read"
        );
        r
    }

    async fn read_if_modified(
        &self,
        path: &str,
        expected: &Revision,
    ) -> Result<ReadReply, BackendError> {
        let started = rt::Instant::now();
        let r = self.inner.read_if_modified(path, expected).await;
        tracing::debug!(
            target: "glassdb::backend",
            backend_id = %self.id,
            took = ?started.elapsed(),
            path,
            expv = %format!("{expected:?}"),
            res = %read_reply_summary(&r),
            "ReadIfModified"
        );
        r
    }

    async fn write_if(
        &self,
        path: &str,
        value: Vec<u8>,
        expected: &Revision,
    ) -> Result<Revision, BackendError> {
        let size = value.len();
        let started = rt::Instant::now();
        let r = self.inner.write_if(path, value, expected).await;
        tracing::debug!(
            target: "glassdb::backend",
            backend_id = %self.id,
            took = ?started.elapsed(),
            path,
            args = %format!("val[size]:{size};expv:{expected:?}"),
            res = %revision_summary(&r),
            "WriteIf"
        );
        r
    }

    async fn write_if_not_exists(
        &self,
        path: &str,
        value: Vec<u8>,
    ) -> Result<Revision, BackendError> {
        let size = value.len();
        let started = rt::Instant::now();
        let r = self.inner.write_if_not_exists(path, value).await;
        tracing::debug!(
            target: "glassdb::backend",
            backend_id = %self.id,
            took = ?started.elapsed(),
            path,
            args = %format!("val[size]:{size}"),
            res = %revision_summary(&r),
            "WriteIfNotExists"
        );
        r
    }

    async fn delete_if(&self, path: &str, expected: &Revision) -> Result<(), BackendError> {
        let started = rt::Instant::now();
        let r = self.inner.delete_if(path, expected).await;
        tracing::debug!(
            target: "glassdb::backend",
            backend_id = %self.id,
            took = ?started.elapsed(),
            path,
            expv = %format!("{expected:?}"),
            err = ?r.as_ref().err(),
            "DeleteIf"
        );
        r
    }

    async fn list(
        &self,
        prefix: &str,
        cursor: Option<&ListCursor>,
        limit: ListLimit,
    ) -> Result<ListPage, BackendError> {
        let started = rt::Instant::now();
        let r = self.inner.list(prefix, cursor, limit).await;
        tracing::debug!(
            target: "glassdb::backend",
            backend_id = %self.id,
            took = ?started.elapsed(),
            path = prefix,
            cursor = ?cursor,
            limit = limit.get(),
            err = ?r.as_ref().err(),
            "List"
        );
        r
    }
}
