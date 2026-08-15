#![allow(clippy::expect_used)]
#![allow(missing_docs)]

use core::future::pending;

use futures_lite::future::block_on;
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

use super::{
    Component, ComponentError, ComponentFuture, RegisterContext, RunContext, UnregisterContext,
};
use crate::rpc::{
    RpcError, RpcFrame, RpcLaneStorage, RpcMethod, RpcRegistry, RpcRegistryApi, Unary,
};

#[repr(C)]
#[derive(Clone, Copy, Debug, Immutable, IntoBytes, KnownLayout, PartialEq, Eq, TryFromBytes)]
struct Number(u32);

struct Increment;

#[derive(Debug, thiserror::Error)]
#[error("increment RPC returned a method error")]
struct IncrementFailed;

impl RpcMethod for Increment {
    const ADDRESS: &'static str = "component.increment";
    type Request = Number;
    type Response = Number;
    type Error = Number;
    type Input = Unary;
    type Output = Unary;
}

struct IncrementComponent {
    last_response: Option<Number>,
}

impl Component<256> for IncrementComponent {
    fn register(&mut self, context: &mut RegisterContext<'_, 256>) -> Result<(), ComponentError> {
        context.register_rpc::<Increment, _>(|_context, request: RpcFrame<Number>| async move {
            Ok(Ok(Number(request.view()?.0.saturating_add(1))))
        })
    }

    fn run<'a>(&'a mut self, context: RunContext) -> ComponentFuture<'a> {
        Box::pin(async move {
            let response = context
                .rpc()
                .call::<Increment>(Number(41))?
                .await?
                .map_err(|_| ComponentError::lifecycle(IncrementFailed))?;
            self.last_response = Some(*response.view()?);
            Ok(())
        })
    }

    fn unregister(&mut self, _context: &mut UnregisterContext<'_>) -> Result<(), ComponentError> {
        Ok(())
    }
}

fn registry<const N: usize, const M: usize, const Q: usize>() -> RpcRegistry<N, M, Q> {
    let lanes = Box::leak(Box::new(RpcLaneStorage::new()));
    RpcRegistry::new(lanes)
}

#[test]
fn contexts_retain_only_frame_capacity_from_the_registry_type() {
    let registry = registry::<2, 256, 2>();
    let registry_api: &dyn RpcRegistryApi<256> = &registry;
    let mut registrations = Vec::new();
    let mut component = IncrementComponent {
        last_response: None,
    };

    let component_api: &mut dyn Component<256> = &mut component;
    component_api
        .register(&mut RegisterContext::new(registry_api, &mut registrations))
        .expect("register component");
    block_on(component_api.run(RunContext::new(registry_api.client()))).expect("run component");

    component_api
        .unregister(&mut UnregisterContext::new())
        .expect("unregister component");
    assert_eq!(component.last_response, Some(Number(42)));
    for registration in registrations.drain(..).rev() {
        registry_api
            .unregister(&registration)
            .expect("remove component RPC");
    }
    assert!(matches!(
        registry.client().call::<Increment>(Number(1)),
        Err(RpcError::NotFound(_))
    ));
}

struct PassiveComponent;

impl Component<64> for PassiveComponent {
    fn register(&mut self, _context: &mut RegisterContext<'_, 64>) -> Result<(), ComponentError> {
        Ok(())
    }

    fn run<'a>(&'a mut self, _context: RunContext) -> ComponentFuture<'a> {
        Box::pin(pending())
    }

    fn unregister(&mut self, _context: &mut UnregisterContext<'_>) -> Result<(), ComponentError> {
        Ok(())
    }
}

#[test]
fn dropping_run_future_releases_component_for_unregister() {
    let registry = registry::<1, 64, 1>();
    let registry_api: &dyn RpcRegistryApi<64> = &registry;
    let mut component = PassiveComponent;
    let run = component.run(RunContext::new(registry_api.client()));

    drop(run);
    component
        .unregister(&mut UnregisterContext::new())
        .expect("unregister after run cancellation");
}
