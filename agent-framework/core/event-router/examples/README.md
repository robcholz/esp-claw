# Event Router examples

`event_ingress` exposes the currently reviewable composition boundary:

1. `EventRouter::new` installs its internal Workflow Runtime.
2. A loaded Gateway Component emits a typed Event through `RunContext::rpc`.
3. The Event is accepted with an empty Workflow catalog, so no execution is created.
4. Immutable Workflow state is inspected before and after ingress.
5. The Gateway is unloaded and synchronous teardown is verified.

Workflow load/unload is intentionally absent until the control RPC is implemented;
the example does not reach into hidden runtime APIs to fake that layer.

```console
cargo run -p claw-event-router --example event_ingress
```

Lower-level examples live with the crate that owns their API:

- `core/rpc/examples/`
- `core/router/examples/`
- `core/workflow/examples/`
