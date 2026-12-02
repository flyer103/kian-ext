//! The drain-context port the bridge skeleton drives against.
//!
//! The skeleton owns a narrow [`BridgeCtx`] port. This module adapts it onto
//! the object-safe out-of-tree port [`ExtensionLoopDriver`] input
//! ([`DrainAccess`]) and erases the concrete driver behind that port, so the
//! kernel holds one table of handles and names no adapter type (ADR-119).
//! Fencing and the end write stay in the engine: this port never reaches the
//! store.

use std::sync::Arc;

use futures::future::BoxFuture;
use futures::stream::BoxStream;
use kian_abi::events::{Event, EventKind};
use kian_abi::model::{Epoch, InputRow, SessionId};
use kian_abi::seams::{
    DrainAccess, DrainAccessError, ExtensionLoopDriver, LoopDriver, LoopOutcome,
};
use serde_json::Value;

use crate::{BridgeCtx, BridgeCtxError, BridgeDriver};

/// The bridge skeleton port over an engine drain handle.
struct BridgeCtxAdapter(Arc<dyn DrainAccess>);

impl BridgeCtx for BridgeCtxAdapter {
    fn session(&self) -> SessionId {
        self.0.session()
    }

    fn epoch(&self) -> Epoch {
        self.0.epoch()
    }

    fn in_turn(&self) -> bool {
        self.0.in_turn()
    }

    fn events(&self) -> BoxFuture<'_, Result<Vec<Event>, BridgeCtxError>> {
        let fut = self.0.events();
        Box::pin(async move {
            fut.await
                .map(|events| (*events).clone())
                .map_err(bridge_ctx_error)
        })
    }

    fn append(
        &self,
        kind: EventKind,
        bytes: Value,
    ) -> BoxFuture<'_, Result<Event, BridgeCtxError>> {
        let fut = self.0.append(kind, bytes);
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    fn begin_turn(&self, bytes: Value) -> BoxFuture<'_, Result<Event, BridgeCtxError>> {
        let fut = self.0.begin_turn(bytes);
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    fn end_turn(&self, bytes: Value) -> BoxFuture<'_, Result<Event, BridgeCtxError>> {
        let fut = self.0.end_turn(bytes);
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    fn take_eligible_inputs(&self) -> BoxFuture<'_, Result<Vec<InputRow>, BridgeCtxError>> {
        let fut = self.0.take_eligible_inputs();
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    fn has_eligible_inputs(&self) -> BoxFuture<'_, Result<bool, BridgeCtxError>> {
        let fut = self.0.has_eligible_inputs();
        Box::pin(async move { fut.await.map_err(bridge_ctx_error) })
    }

    // v1 keeps the historical false: the mounted bridge does not forward an
    // interrupt control frame mid-episode; the engine honors its own flag at
    // outcome boundaries.
}

fn bridge_ctx_error(err: DrainAccessError) -> BridgeCtxError {
    match err {
        DrainAccessError::NotAtSafeBoundary { .. } => BridgeCtxError::NotAtSafeBoundary,
        other => BridgeCtxError::Failure(other.to_string()),
    }
}

/// The shared bridge driver erased behind the out-of-tree loop port.
pub struct ErasedBridgeDriver(Arc<BridgeDriver>);

impl ErasedBridgeDriver {
    #[must_use]
    pub fn new(driver: Arc<BridgeDriver>) -> Self {
        Self(driver)
    }
}

impl ExtensionLoopDriver for ErasedBridgeDriver {
    fn drive(&self, drain: Arc<dyn DrainAccess>) -> BoxStream<'static, LoopOutcome> {
        self.0
            .drive(Arc::new(BridgeCtxAdapter(drain)) as Arc<dyn BridgeCtx>)
    }
}
