//! Component lifecycle interface.

use core::error::Error;
use core::future::Future;
use core::marker::PhantomData;
use core::pin::Pin;

use crate::rpc::{RpcClient, RpcError, RpcHandler, RpcMethod, RpcRegistration, RpcRegistryApi};

/// Result returned by Component lifecycle operations.
pub type ComponentResult<T> = Result<T, ComponentError>;

/// Cooperative future returned by [`Component::run`].
pub type ComponentFuture<'a> = Pin<Box<dyn Future<Output = ComponentResult<()>> + 'a>>;

/// Error returned by a Component lifecycle operation.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ComponentError {
    /// RPC registration or invocation failed.
    #[error(transparent)]
    Rpc(#[from] RpcError),
    /// The Component's own lifecycle logic failed.
    #[error("Component lifecycle failed: {0}")]
    Lifecycle(#[source] Box<dyn Error>),
}

impl ComponentError {
    /// Wraps a Component-specific lifecycle error.
    #[must_use]
    pub fn lifecycle(error: impl Error + 'static) -> Self {
        Self::Lifecycle(Box::new(error))
    }
}

/// Context provided while a Component registers its RPC endpoints.
pub struct RegisterContext<'a, const M: usize> {
    registry: &'a dyn RpcRegistryApi<M>,
    registrations: &'a mut Vec<RpcRegistration>,
}

impl<'a, const M: usize> RegisterContext<'a, M> {
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "constructed by the upcoming EventRouter runtime")
    )]
    pub(crate) fn new(
        registry: &'a dyn RpcRegistryApi<M>,
        registrations: &'a mut Vec<RpcRegistration>,
    ) -> Self {
        Self {
            registry,
            registrations,
        }
    }

    /// Registers one typed RPC handler owned by the Component.
    ///
    /// The registration is recorded so Event Router can remove it
    /// automatically when registration is rolled back or the Component is
    /// unloaded.
    ///
    /// # Errors
    ///
    /// Returns an RPC error when the method is invalid, its address is already
    /// occupied, or registration otherwise fails.
    ///
    /// # Compile-time layout checks
    ///
    /// A method whose fixed-layout message exceeds `M` does not compile:
    ///
    /// ```compile_fail
    /// use claw_event_router::component::{ComponentResult, RegisterContext};
    /// use claw_event_router::rpc::{RpcFrame, RpcMethod, Unary};
    ///
    /// struct TooLarge;
    ///
    /// impl RpcMethod for TooLarge {
    ///     const ADDRESS: &'static str = "component.too_large";
    ///     type Request = [u8; 65];
    ///     type Response = [u8; 1];
    ///     type Error = [u8; 1];
    ///     type Input = Unary;
    ///     type Output = Unary;
    /// }
    ///
    /// fn register(context: &mut RegisterContext<'_, 64>) -> ComponentResult<()> {
    ///     context.register_rpc::<TooLarge, _>(
    ///         |_context, _request: RpcFrame<[u8; 65]>| async move { Ok(Ok([0])) },
    ///     )
    /// }
    ///
    /// fn context() -> &'static mut RegisterContext<'static, 64> {
    ///     loop {}
    /// }
    ///
    /// fn main() {
    ///     let _ = register(context());
    /// }
    /// ```
    pub fn register_rpc<Method, H>(&mut self, handler: H) -> ComponentResult<()>
    where
        Method: RpcMethod,
        H: RpcHandler<Method> + 'static,
    {
        let registration = self.registry.register_rpc::<Method, H>(handler)?;
        self.registrations.push(registration);
        Ok(())
    }
}

/// Context owned by a Component for the duration of [`Component::run`].
pub struct RunContext {
    rpc: RpcClient,
}

impl RunContext {
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "constructed by the upcoming EventRouter runtime")
    )]
    pub(crate) fn new(rpc: RpcClient) -> Self {
        Self { rpc }
    }

    /// Returns the client used to call RPC endpoints.
    #[must_use]
    pub fn rpc(&self) -> &RpcClient {
        &self.rpc
    }
}

/// Context provided while a Component performs synchronous teardown.
pub struct UnregisterContext<'a> {
    marker: PhantomData<&'a mut ()>,
}

impl UnregisterContext<'_> {
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "constructed by the upcoming EventRouter runtime")
    )]
    pub(crate) fn new() -> Self {
        Self {
            marker: PhantomData,
        }
    }
}

/// Interface implemented by one Event Router runtime Component.
///
/// `M` is the RPC lane frame capacity. Keeping it in the interface lets
/// [`RegisterContext::register_rpc`] reject oversized method frames at compile
/// time while the lane count and waiter capacity remain hidden.
pub trait Component<const M: usize> {
    /// Registers the Component's interfaces and initializes local resources.
    ///
    /// # Errors
    ///
    /// Returns an error when registration or synchronous initialization fails.
    fn register(&mut self, context: &mut RegisterContext<'_, M>) -> ComponentResult<()>;

    /// Returns the Component's single cooperative running future.
    ///
    /// Dropping the future cancels the current run and releases its mutable
    /// borrow before [`unregister`](Self::unregister) is called.
    fn run<'a>(&'a mut self, context: RunContext) -> ComponentFuture<'a>;

    /// Performs synchronous teardown after the running future has ended.
    ///
    /// RPC registrations are removed by Event Router after this hook returns.
    ///
    /// # Errors
    ///
    /// Returns an error when synchronous teardown fails.
    fn unregister(&mut self, context: &mut UnregisterContext<'_>) -> ComponentResult<()>;
}

#[cfg(test)]
#[path = "../../tests/unit/component.rs"]
mod tests;
