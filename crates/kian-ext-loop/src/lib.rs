//! Out-of-tree loop drivers (ADR-105 in the runtime repository).
//!
//! The engine owns the durable half of a drain: the claim, the fencing epoch,
//! the single end write and the recovery policy. This crate shows that the
//! other half — the control flow inside the drain — can live outside the
//! kernel: a [`ExtensionLoopDriver`] names only the object-safe [`DrainAccess`]
//! port, reads the committed stream, appends through the fenced path and
//! returns a [`LoopOutcome`] the engine maps onto a session end.
//!
//! The driver never sees `DrainCtx`, the orchestrator, the store or the event
//! envelope's storage: it sees the port and nothing else. That is the whole
//! contract (and why `kian-abi` re-exports [`kian_abi::seams`]).

use std::sync::Arc;

use futures::stream::BoxStream;
use kian_abi::events::EventKind;
use kian_abi::seams::{DrainAccess, DrainAccessError, ExtensionLoopDriver, LoopOutcome};

/// A minimal driver: one recorded turn, then settle.
///
/// A real out-of-tree driver (a router, a plan conductor) keeps its own state
/// machine here. What this demonstrates is the shape every such driver has:
/// begin a turn, read the stream it is working from, append its events, end
/// the turn, and let the engine write the end.
#[derive(Debug, Default, Clone, Copy)]
pub struct TurnProbeDriver;

impl ExtensionLoopDriver for TurnProbeDriver {
    fn drive(&self, drain: Arc<dyn DrainAccess>) -> BoxStream<'static, LoopOutcome> {
        Box::pin(futures::stream::once(async move {
            match drive_one_turn(drain).await {
                Ok(()) => LoopOutcome::Settled,
                // A port refusal is a soft failure: the recovery policy table
                // (owned by the caller, not by this driver) decides what
                // happens next — this crate never retries unboundedly.
                Err(error) => LoopOutcome::SoftFailed {
                    reason: error.to_string(),
                },
            }
        }))
    }
}

async fn drive_one_turn(drain: Arc<dyn DrainAccess>) -> Result<(), DrainAccessError> {
    drain
        .begin_turn(serde_json::json!({"driver": "kian-ext-loop"}))
        .await?;
    let events = drain.events().await?;
    let admitted = events
        .iter()
        .filter(|event| event.kind == EventKind::InputAdmitted)
        .count();
    drain
        .end_turn(serde_json::json!({"driver": "kian-ext-loop", "admitted": admitted}))
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use futures::StreamExt;
    use futures::future::BoxFuture;
    use kian_abi::events::{Event, EventKind};
    use kian_abi::model::{Epoch, InputRow, SessionId};

    use super::*;

    /// One committed input row the fake stream hands the driver: the driver
    /// must be able to read the stream it is working from through the port.
    fn admitted_event(session: SessionId) -> Event {
        Event {
            seq: 1,
            session,
            epoch: Epoch::GENESIS,
            ts: 0,
            kind: EventKind::InputAdmitted,
            bytes: serde_json::json!({"input": "hello"}),
            version: Event::current_version(),
        }
    }

    struct FakeDrain {
        session: SessionId,
        ops: Mutex<Vec<String>>,
    }

    impl FakeDrain {
        fn new(session: SessionId) -> Self {
            Self {
                session,
                ops: Mutex::new(Vec::new()),
            }
        }

        fn record(&self, op: &str, bytes: &serde_json::Value) {
            self.ops
                .lock()
                .expect("ops lock")
                .push(format!("{op}:{bytes}"));
        }
    }

    impl DrainAccess for FakeDrain {
        fn session(&self) -> SessionId {
            self.session
        }

        fn epoch(&self) -> Epoch {
            Epoch::GENESIS
        }

        fn in_turn(&self) -> bool {
            false
        }

        fn interrupt_requested(&self) -> bool {
            false
        }

        fn events(&self) -> BoxFuture<'static, Result<Arc<Vec<Event>>, DrainAccessError>> {
            let events = vec![admitted_event(self.session)];
            Box::pin(async move { Ok(Arc::new(events)) })
        }

        fn append(
            &self,
            kind: EventKind,
            bytes: serde_json::Value,
        ) -> BoxFuture<'static, Result<Event, DrainAccessError>> {
            self.record(&format!("append:{kind:?}"), &bytes);
            let session = self.session;
            Box::pin(async move {
                Ok(Event {
                    seq: 2,
                    session,
                    epoch: Epoch::GENESIS,
                    ts: 0,
                    kind: EventKind::AssistantMessage,
                    bytes,
                    version: Event::current_version(),
                })
            })
        }

        fn begin_turn(
            &self,
            bytes: serde_json::Value,
        ) -> BoxFuture<'static, Result<Event, DrainAccessError>> {
            self.record("begin_turn", &bytes);
            let session = self.session;
            Box::pin(async move {
                Ok(Event {
                    seq: 2,
                    session,
                    epoch: Epoch::GENESIS,
                    ts: 0,
                    kind: EventKind::TurnStart,
                    bytes,
                    version: Event::current_version(),
                })
            })
        }

        fn end_turn(
            &self,
            bytes: serde_json::Value,
        ) -> BoxFuture<'static, Result<Event, DrainAccessError>> {
            self.record("end_turn", &bytes);
            let session = self.session;
            Box::pin(async move {
                Ok(Event {
                    seq: 3,
                    session,
                    epoch: Epoch::GENESIS,
                    ts: 0,
                    kind: EventKind::TurnEnd,
                    bytes,
                    version: Event::current_version(),
                })
            })
        }

        fn take_eligible_inputs(
            &self,
        ) -> BoxFuture<'static, Result<Vec<InputRow>, DrainAccessError>> {
            Box::pin(async { Ok(Vec::new()) })
        }

        fn has_eligible_inputs(&self) -> BoxFuture<'static, Result<bool, DrainAccessError>> {
            Box::pin(async { Ok(false) })
        }

        fn artifact_bytes(&self, _artifact_id: String) -> BoxFuture<'static, Option<Vec<u8>>> {
            Box::pin(async { None })
        }
    }

    #[test]
    fn the_out_of_tree_driver_reads_the_stream_and_settles_through_the_port() {
        let session = SessionId::new();
        let drain = Arc::new(FakeDrain::new(session));
        let outcome = futures::executor::block_on(async {
            TurnProbeDriver.drive(drain.clone()).next().await
        });
        assert_eq!(outcome, Some(LoopOutcome::Settled));

        let ops = drain.ops.lock().expect("ops lock").clone();
        assert_eq!(ops.len(), 2, "one begin and one end, no end write: {ops:?}");
        assert!(
            ops[0].starts_with("begin_turn:") && ops[0].contains("kian-ext-loop"),
            "{ops:?}"
        );
        assert!(
            ops[1].starts_with("end_turn:") && ops[1].contains("\"admitted\":1"),
            "the driver must read the admitted input through the port: {ops:?}"
        );
    }

    #[test]
    fn a_degenerate_driver_names_only_the_port_types() {
        // The compile-time proof: the driver implementation above names
        // `DrainAccess`, its error and the outcome — never a store, an
        // engine, an orchestrator type or a concrete drain context.
        fn assert_object_safe<T: ExtensionLoopDriver + ?Sized>() {}
        assert_object_safe::<dyn ExtensionLoopDriver>();
        assert_object_safe::<TurnProbeDriver>();
    }
}
