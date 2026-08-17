//! Drive the complete Event Router and observe an unmatched Event ingress.

use std::cell::Cell;
use std::future::{pending, poll_fn, Future};
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use claw_event_router::{
    Component, ComponentError, ComponentFuture, ComponentResult, EventRouter, RegisterContext,
    RunContext, UnregisterContext, WorkflowInfo,
};
use claw_rpc::{RpcLaneStorage, Unary};
use claw_workflow::{Event, EventEmitter};
use static_cell::ConstStaticCell;

const FRAME_SIZE: usize = 256;

static RPC_LANES: ConstStaticCell<RpcLaneStorage<1, FRAME_SIZE, 2>> =
    ConstStaticCell::new(RpcLaneStorage::new());

struct GatewayMessageReceived;

impl Event for GatewayMessageReceived {
    const ID: &'static str = "gateway.message.received";
    type Message = [u8; 4];
    type Input = Unary;
}

#[derive(Default)]
struct GatewayState {
    event_accepted: Cell<bool>,
    unregistered: Cell<bool>,
}

struct Gateway {
    state: Rc<GatewayState>,
}

impl Component<FRAME_SIZE> for Gateway {
    fn register(&mut self, _context: &mut RegisterContext<'_, FRAME_SIZE>) -> ComponentResult<()> {
        Ok(())
    }

    fn run<'a>(&'a mut self, context: RunContext<FRAME_SIZE>) -> ComponentFuture<'a> {
        Box::pin(async move {
            EventEmitter::<FRAME_SIZE>::new(context.rpc().clone())
                .emit::<GatewayMessageReceived>([1, 2, 3, 4])
                .await
                .map_err(ComponentError::lifecycle)?;
            self.state.event_accepted.set(true);
            pending().await
        })
    }

    fn unregister(&mut self, _context: &mut UnregisterContext<'_>) -> ComponentResult<()> {
        self.state.unregistered.set(true);
        Ok(())
    }
}

fn assert_idle(info: &WorkflowInfo) {
    assert_eq!(info.completed_count, 0);
    assert_eq!(info.failed_count, 0);
    assert_eq!(info.cancelled_count, 0);
    assert!(info.last_failure.is_none());
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let state = Rc::new(GatewayState::default());
    let mut event_router = EventRouter::new(RPC_LANES.take())?;

    // Workflow control RPC is the next layer. Until it is implemented, the
    // public composition starts with an empty definition catalog.
    assert!(event_router.workflow_definitions().is_empty());
    assert_idle(&event_router.workflow_info());

    let gateway = event_router.load(Box::new(Gateway {
        state: Rc::clone(&state),
    }))?;

    poll_fn(|context| {
        if let Poll::Ready(result) = Pin::new(&mut event_router).poll(context) {
            return Poll::Ready(result);
        }
        if state.event_accepted.get() {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    })
    .await?;

    // An unmatched Event is consumed successfully and creates no execution.
    assert!(event_router.workflow_definitions().is_empty());
    assert_idle(&event_router.workflow_info());

    event_router.unload(gateway)?;
    assert!(state.unregistered.get());
    println!("unmatched Event accepted; no Workflow execution was created");
    Ok(())
}
