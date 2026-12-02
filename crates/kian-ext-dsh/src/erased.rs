//! The dsh driver erased behind the out-of-tree loop port (ADR-119).
//!
//! The driver owns a narrow [`DshCtx`] port; this module adapts it onto the
//! engine drain handle ([`DrainAccess`]) and exposes the driver through
//! [`ExtensionLoopDriver`], so the kernel holds a handle and names no adapter
//! type.

use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::BoxStream;
use kian_abi::events::{Event, EventKind};
use kian_abi::model::{Epoch, InputRow, SessionId};
use kian_abi::seams::{
    DrainAccess, DrainAccessError, ExtensionLoopDriver, LoopDriver, LoopOutcome,
};
use serde_json::Value;

use crate::{DshCtx, DshCtxError, DshDriver};

/// The dsh driver port over an engine drain handle.
struct DshCtxAdapter(Arc<dyn DrainAccess>);

impl DshCtx for DshCtxAdapter {
    fn session(&self) -> SessionId {
        self.0.session()
    }

    fn epoch(&self) -> Epoch {
        self.0.epoch()
    }

    fn in_turn(&self) -> bool {
        self.0.in_turn()
    }

    fn events(&self) -> BoxFuture<'_, Result<Vec<Event>, DshCtxError>> {
        let fut = self.0.events();
        Box::pin(async move {
            fut.await
                .map(|events| (*events).clone())
                .map_err(dsh_ctx_error)
        })
    }

    fn append(&self, kind: EventKind, bytes: Value) -> BoxFuture<'_, Result<Event, DshCtxError>> {
        let fut = self.0.append(kind, bytes);
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }

    fn begin_turn(&self, bytes: Value) -> BoxFuture<'_, Result<Event, DshCtxError>> {
        let fut = self.0.begin_turn(bytes);
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }

    fn end_turn(&self, bytes: Value) -> BoxFuture<'_, Result<Event, DshCtxError>> {
        let fut = self.0.end_turn(bytes);
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }

    fn take_eligible_inputs(&self) -> BoxFuture<'_, Result<Vec<InputRow>, DshCtxError>> {
        let fut = self.0.take_eligible_inputs();
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }

    fn has_eligible_inputs(&self) -> BoxFuture<'_, Result<bool, DshCtxError>> {
        let fut = self.0.has_eligible_inputs();
        Box::pin(async move { fut.await.map_err(dsh_ctx_error) })
    }
}

fn dsh_ctx_error(err: DrainAccessError) -> DshCtxError {
    match err {
        DrainAccessError::NotAtSafeBoundary { .. } => DshCtxError::NotAtSafeBoundary,
        other => DshCtxError::Failure(other.to_string()),
    }
}

/// The dsh driver erased behind the out-of-tree loop port.
pub struct ErasedDshDriver(Arc<DshDriver>);

impl ErasedDshDriver {
    #[must_use]
    pub fn new(driver: Arc<DshDriver>) -> Self {
        Self(driver)
    }
}

impl ExtensionLoopDriver for ErasedDshDriver {
    fn drive(&self, drain: Arc<dyn DrainAccess>) -> BoxStream<'static, LoopOutcome> {
        self.0
            .drive(Arc::new(DshCtxAdapter(drain)) as Arc<dyn DshCtx>)
    }
}
