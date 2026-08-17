# Event Router examples

Examples are organized by public API category. Each file should teach one
coherent workflow; transport edge cases and error matrices belong in tests.

## RPC calls

| Example | Purpose |
| --- | --- |
| `rpc_typed` | Typed unary/streaming calls, all input/output cardinality combinations, registry discovery, and zero-copy `RpcFrame<T>` views |
| `rpc_payload` | Calling a typed endpoint by runtime address through `RpcPayloadWriter` and `RpcPayloadReader` |
| `rpc_multicast` | Typed and runtime-addressed request-side multicast, heterogeneous outputs, independent response branches, shared request frames, and backpressure |
| `rpc_nested` | Nested calls through `RpcContext`, call-chain identity, self-call rejection, and endpoint registration lifetime |

Start with `rpc_typed`, then choose `rpc_payload` or `rpc_multicast` when the
caller has runtime addresses or multiple targets. `rpc_nested` covers handler-
to-handler calls and lifecycle details rather than ordinary client usage.

## EventRouter runtime

| Example | Purpose |
| --- | --- |
| `runtime_component` | Explicitly polling `EventRouter` alongside application control and calling synchronous `load`/`unload` between polls |

## Events

| Example | Purpose |
| --- | --- |
| `event_emit` | Typed `EventEmitter` input, the unique `internal.emit` ingress, Event ID-only matching, and opaque request-side multicast into matched Workflow ingress RPCs |

## Run

Run examples from the `agent-framework` workspace root:

```console
cargo run -p claw-event-router --example rpc_typed
cargo run -p claw-event-router --example rpc_payload
cargo run -p claw-event-router --example rpc_multicast
cargo run -p claw-event-router --example rpc_nested
cargo run -p claw-event-router --example runtime_component
cargo run -p claw-event-router --example event_emit
```

Compile every example without running it:

```console
cargo test -p claw-event-router --examples
```

The examples use Tokio's current-thread runtime so task-local `Rc` handlers do
not need to implement `Send`. Tokio is a development-only dependency and is not
linked into normal `claw-event-router` library or firmware builds.

Every registry receives application-lifetime `RpcLaneStorage<N, M, Q>`. `N`
bounds active calls, each lane owns one `M`-byte request frame and one `M`-byte
response frame, and `Q` bounds queued root calls. Examples place this storage in
static memory with `ConstStaticCell`, matching the intended firmware placement.

Typed request, response, and method-error structs derive Zerocopy's
`TryFromBytes`, `IntoBytes`, `KnownLayout`, and `Immutable` traits. A retained
`RpcFrame<T>` or `RpcPayloadFrame` retains its lane, so copy values that must
outlive the frame and drop the frame before starting work that may need another
lane.
