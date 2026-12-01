//! Out-of-tree capability extensions for the kian runtime.
//!
//! This repository holds the capabilities that are deliberately *not* the
//! kernel's business: channels, declarative scheduling, the serving/read
//! surface and the operator conveniences built on top of them. Everything
//! here reaches the runtime through one edge, `kian-abi` — the facade that
//! re-exports the narrow waist (`kian-core`) and the frozen wire client
//! (`kian-sdk`). The dependency is one-way: kian never depends on this
//! repository, and this repository never depends on an internal kian crate.
//!
//! A capability in this repository must always degrade to "runtime with no
//! extension": the kernel keeps its promises (durable execution, byte-exact
//! replay, cost-stable caching) whether or not this code is deployed.
//!
//! This crate is the shared substrate for those capabilities. Phase 0 ships
//! the contract wiring and a null implementation; later phases add one
//! module per externalized capability.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use kian_abi::hook::{
    AdmitDraft, AdmitVerdict, HookPorts, RecoveryView, RequestMeta, ResponseView, SettleCtl,
    SettleVerdict, SettleView, ToolCallView, ToolPostView, ToolVerdict,
};

/// The boxed future shape a port future has: `BoxFuture<'static, T>` spelled
/// over `std` so an extension needs no `futures` dependency to implement a
/// port.
type Boxed<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// A hook bus that observes nothing and permits everything.
///
/// It exists to prove the contract is implementable from outside the runtime
/// and to be the default when an extension has no interception policy for a
/// session. A future phase replaces it with a bus that carries real policies.
#[derive(Debug, Default, Clone, Copy)]
pub struct NullHookBus;

impl HookPorts for NullHookBus {
    fn admit(&self, _draft: &AdmitDraft) -> Boxed<AdmitVerdict> {
        Box::pin(async { AdmitVerdict::Next })
    }

    fn request(&self, _meta: &RequestMeta) -> Boxed<()> {
        Box::pin(async {})
    }

    fn response(&self, _view: &ResponseView) -> Boxed<()> {
        Box::pin(async {})
    }

    fn tool_pre(&self, _call: &ToolCallView) -> Boxed<ToolVerdict> {
        Box::pin(async { ToolVerdict::Allow })
    }

    fn tool_post(&self, _view: &ToolPostView) -> Boxed<()> {
        Box::pin(async {})
    }

    fn recover(&self, _view: &RecoveryView) -> Boxed<()> {
        Box::pin(async {})
    }

    fn settle(&self, _view: &SettleView, _ctl: Arc<dyn SettleCtl>) -> Boxed<SettleVerdict> {
        Box::pin(async { SettleVerdict::Allow })
    }
}

/// A settle control that refuses every synthetic admission.
///
/// The settle gate is the one port that needs an effect: a vetoing plugin
/// asks the caller to admit one synthetic input. An extension that has no
/// inbox handle of its own refuses rather than pretending to admit.
pub struct ClosedSettleCtl;

impl SettleCtl for ClosedSettleCtl {
    fn admit_synthetic(&self, _content: String) -> Boxed<Result<(), String>> {
        Box::pin(async { Err("kian-ext: synthetic admission is disabled".to_owned()) })
    }

    fn veto_count(&self, _plugin: &str) -> u64 {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_narrow_waist_contract_is_implementable_from_outside() {
        // The coercion is the assertion: the facade's types are enough to
        // build a hook bus, and every port method compiles against it.
        let _bus: Arc<dyn HookPorts> = Arc::new(NullHookBus);
    }

    #[test]
    fn a_closed_settle_control_refuses_synthetic_admission() {
        let ctl: Arc<dyn SettleCtl> = Arc::new(ClosedSettleCtl);
        assert_eq!(ctl.veto_count("ext"), 0);
        assert!(block_on(ctl.admit_synthetic("x".to_owned())).is_err());
    }

    /// A minimal poll loop for the tests: an extension does not need a
    /// runtime to drive an always-ready future.
    fn block_on<F: Future>(future: F) -> F::Output {
        use std::sync::Arc as StdArc;
        use std::task::{Context, Poll, Wake, Waker};

        struct NoopWake;
        impl Wake for NoopWake {
            fn wake(self: StdArc<Self>) {}
        }

        let waker = Waker::from(StdArc::new(NoopWake));
        let mut cx = Context::from_waker(&waker);
        let mut pinned = std::pin::pin!(future);
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(value) => value,
            Poll::Pending => panic!("the extension futures never pend"),
        }
    }
}
