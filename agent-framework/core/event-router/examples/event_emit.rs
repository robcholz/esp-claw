//! Emit one typed Event and route its opaque payload to two Workflow ingresses.

use std::cell::RefCell;
use std::error::Error;
use std::rc::Rc;

use claw_event_router::event::{Event, EventEmitter, InternalEmit, InternalEmitRequest};
use claw_event_router::rpc::{
    RpcAddress, RpcContext, RpcFrame, RpcLaneStorage, RpcMethod, RpcRegistry, Unary,
};
use claw_event_router::workflow::Rule;
use static_cell::ConstStaticCell;

static RPC_LANES: ConstStaticCell<RpcLaneStorage<3, 256, 3>> =
    ConstStaticCell::new(RpcLaneStorage::new());

struct GatewayMessageReceived;

impl Event for GatewayMessageReceived {
    const ID: &'static str = "gateway.message.received";
    type Message = [u8; 4];
    type Input = Unary;
}

struct AlphaIngress;

impl RpcMethod for AlphaIngress {
    const ADDRESS: &'static str = "workflow.alpha";
    type Request = [u8; 4];
    type Response = ();
    type Error = [u8; 1];
    type Input = Unary;
    type Output = Unary;
}

struct BetaIngress;

impl RpcMethod for BetaIngress {
    const ADDRESS: &'static str = "workflow.beta";
    type Request = [u8; 4];
    type Response = ();
    type Error = [u8; 1];
    type Input = Unary;
    type Output = Unary;
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let registry = RpcRegistry::new(RPC_LANES.take());
    let received = Rc::new(RefCell::new(Vec::new()));

    let alpha_received = Rc::clone(&received);
    registry.register::<AlphaIngress, _>(move |_context, request: RpcFrame<[u8; 4]>| {
        let received = Rc::clone(&alpha_received);
        async move {
            received.borrow_mut().push(("alpha", *request.view()?));
            Ok(Ok(()))
        }
    })?;

    let beta_received = Rc::clone(&received);
    registry.register::<BetaIngress, _>(move |_context, request: RpcFrame<[u8; 4]>| {
        let received = Rc::clone(&beta_received);
        async move {
            received.borrow_mut().push(("beta", *request.view()?));
            Ok(Ok(()))
        }
    })?;

    let routes = Rc::new([
        (
            Rule::try_from("gateway.*")?,
            RpcAddress::try_from(AlphaIngress::ADDRESS)?,
        ),
        (
            Rule::try_from("gateway.message.received")?,
            RpcAddress::try_from(BetaIngress::ADDRESS)?,
        ),
    ]);
    registry.register::<InternalEmit<256>, _>(move |context: RpcContext, frames| {
        let routes = Rc::clone(&routes);
        async move {
            let request = match InternalEmitRequest::accept(frames).await? {
                Ok(request) => request,
                Err(rejection) => return Ok(Err(rejection)),
            };
            let addresses: Vec<_> = routes
                .iter()
                .filter(|(rule, _address)| rule.matches(request.header().event_id()))
                .map(|(_rule, address)| address.clone())
                .collect();
            if addresses.is_empty() {
                return request.discard().await;
            }
            let (mut writer, branches) = context.client().multicast_payload(&addresses)?;
            let outcome = request.forward_to(&mut writer).await?;
            // WorkflowRuntime keeps these branches with their executions. This
            // compact example has no later steps, so it can release them here.
            drop(branches);
            Ok(outcome)
        }
    })?;

    EventEmitter::<256>::new(registry.client())
        .emit::<GatewayMessageReceived>([1, 2, 3, 4])
        .await?;

    for (workflow, message) in received.borrow().iter() {
        println!("{workflow} received {message:?}");
    }
    Ok(())
}
