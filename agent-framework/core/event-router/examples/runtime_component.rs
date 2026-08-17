//! Category: EventRouter component lifecycle and explicit runtime polling.

use core::future::pending;

use claw_event_router::component::{
    Component, ComponentFuture, ComponentResult, RegisterContext, RunContext, UnregisterContext,
};
use claw_event_router::event_router::EventRouter;
use claw_event_router::rpc::RpcLaneStorage;
use futures_util::future::{select, Either};
use static_cell::ConstStaticCell;

static RPC_LANES: ConstStaticCell<RpcLaneStorage<2, 256, 4>> =
    ConstStaticCell::new(RpcLaneStorage::new());

struct PassiveComponent;

impl Component<256> for PassiveComponent {
    fn register(&mut self, _context: &mut RegisterContext<'_, 256>) -> ComponentResult<()> {
        Ok(())
    }

    fn run<'a>(&'a mut self, _context: RunContext<256>) -> ComponentFuture<'a> {
        Box::pin(pending())
    }

    fn unregister(&mut self, _context: &mut UnregisterContext<'_>) -> ComponentResult<()> {
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn core::error::Error>> {
    let mut router = EventRouter::new(RPC_LANES.take());
    let component = router.load(Box::new(PassiveComponent))?;

    // An application explicitly drives EventRouter alongside its own control
    // sources. When the control branch wins, select drops its temporary
    // `&mut router` future before lifecycle mutation continues.
    let control = async {};
    futures_util::pin_mut!(control);
    match select(&mut router, control).await {
        Either::Left((result, _control)) => result?,
        Either::Right(((), _router_wait)) => {}
    }

    router.unload(component)?;
    Ok(())
}
