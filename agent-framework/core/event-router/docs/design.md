我觉得我们这一路讨论下来，整个模型已经收敛得比较干净了。最大的变化是：

> **EventRouter 不是传统 Event Bus，而是 `Router + WorkflowRuntime` 的组合。**

它统一管理 Component 生命周期、RPC 注册与调用，以及由 Event 驱动的数据化 Workflow。

---

# 1. 整体层级

```text
                Application
                     │
          Components (Gateway/Agent/...)
                     │
               EventEmitter
                     │
                 EventRouter
          ┌──────────┴──────────┐
          │                     │
        Router           WorkflowRuntime
          │                     │
 RpcRegistry + Components   Workflow JSON
```

RPC 是最底层的调用协议。

这里必须区分两个公开概念：

```text
Router = RpcRegistry + Component lifecycle/poll
EventRouter = Router + WorkflowRuntime
```

其中：

* `Router` 管理 RpcRegistry、Component 生命周期和 cooperative poll；
* `WorkflowRuntime` 管理并解释执行 Workflow JSON；
* `EventRouter` 把二者组合成完整的 Event 路由运行时；
* `EventEmitter` 将 typed Event 编码到唯一的 `internal.emit` RPC；
* EventRouter 用私有 `WorkflowComponent` adapter 聚合 `WorkflowRuntime`，并作为第一个
  Component 注册唯一的 `internal.emit` RPC。

## Rust crate 边界

实现按单向依赖拆成四个 `no_std` library crate：

```text
             claw-rpc
              ↑    ↑
   claw-router      claw-workflow
              ↑    ↑
          claw-event-router
```

`claw-rpc` 提供 typed RPC、runtime wire calls、registry 和 static lanes。
`claw-router` 提供 Component interface、三个 lifecycle Context 和低层 Router。
`claw-workflow` 提供 Event、EventEmitter、Workflow definition、匹配与执行。
`claw-event-router` 只负责组合 `Router + WorkflowRuntime`，并且不重导出 WorkflowRuntime。

`claw-workflow` 内部继续按语义边界拆分：`event.rs` 提供 typed Event 声明与
`EventEmitter`；`ingress.rs` 实现 `internal.emit` 的 frame 编解码和接收请求；
`runtime.rs` 负责 Workflow 匹配、multicast 和执行。跨 crate adapter 所需的类型由
`claw-workflow::integration` 提供，但 `claw-event-router` 不把它们重导出给 application。

`claw-router` 和 `claw-workflow` 互不依赖。WorkflowRuntime 是纯 Workflow/RPC Future；
`claw-event-router` 内部的私有 `WorkflowComponent` 才实现 Component，将 runtime 的 ingress、
poll 和 teardown 接到 Router lifecycle。`RunContext` 只提供 `rpc()`，EventEmitter 在
workflow 边界用这个 client 构造。

当前已实现的 RPC API 位于：

```rust
use claw_rpc::{RpcMethod, RpcRegistry};
```

Registry 必须显式接收 application-lifetime lane storage：

```rust
use claw_rpc::{RpcLaneStorage, RpcRegistry};
use static_cell::ConstStaticCell;

static RPC_LANES: ConstStaticCell<RpcLaneStorage<4, 4096, 8>> =
    ConstStaticCell::new(RpcLaneStorage::new());

fn build_registry() -> RpcRegistry<4, 4096, 8> {
    let lanes = RPC_LANES.take();
    RpcRegistry::new(lanes)
}
```

`RpcRegistry` 由 Router 普通拥有；它在内部用一个 task-local `Rc` 保存非泛型
registry core，`RpcClient` 只持有对应的 `Weak`。因此 client 不携带 lane const generic，
也不会延长 Router/registry 的生命周期，调用方不需要手动给 `RpcRegistry` 包一层
`Rc`。

---

# 2. RPC

RPC 只负责通信与调用。

输入和输出分别、独立地支持 Unary 和 Stream，因此同一个 typed `call` 可以表达四种组合：

```text
Unary  → Unary
Unary  → Stream
Stream → Unary
Stream → Stream
```

Rust 组件通常不直接处理这些 bytes，而使用 typed RPC layer：

```text
fixed-layout Request struct
    ↓ IntoBytes，直接写入 request lane
RPC Handler
    ↓ RpcFrame<Response>，直接借用 response lane
&Response
```

`RpcMethod` 同时声明 address、request/response struct 和两侧 cardinality。`RpcRegistry` 不提供 `call_unary` / `call_stream` 两套分发接口；所有 typed 调用统一写成 `client.call::<Method>(input)`，其返回类型由 Method 的 output cardinality 决定。

## Typed method

概念接口：

```rust
use claw_rpc::{RpcFrame, RpcMethod, Streaming, Unary};
use zerocopy::{Immutable, IntoBytes, KnownLayout, TryFromBytes};

#[repr(C)]
#[derive(Immutable, IntoBytes, KnownLayout, TryFromBytes)]
struct SearchRequest {
    query_len: u16,
    query: [u8; 126],
}

#[repr(C)]
#[derive(Immutable, IntoBytes, KnownLayout, TryFromBytes)]
struct SearchResult {
    title_len: u16,
    title: [u8; 126],
}

#[repr(C)]
#[derive(Immutable, IntoBytes, KnownLayout, TryFromBytes)]
struct SearchError {
    code: u16,
}

struct Search;

impl RpcMethod for Search {
    const ADDRESS: &'static str = "search.query";

    type Request = SearchRequest;
    type Response = SearchResult;
    type Error = SearchError;
    type Input = Unary;
    type Output = Streaming;
}
```

Typed message 必须是固定布局，不能包含 `String`、`Vec`、指针或引用。`IntoBytes` derive 同时保证没有未初始化 padding；`TryFromBytes` 负责校验并建立借用 view。跨架构协议应使用明确的 byte-order field，而不是假设 native integer endian。

Handler 收到 `RpcFrame<Request>`，业务代码通过 `view()` 借用 request。外层 `RpcResult` 表示 transport/runtime 错误；内层 `Result<Response, Error>` 表示 Method 自己的 typed 业务结果。Streaming output 是零个或多个成功 response，或以一个 method error 终止：

```rust
registry.register::<Search, _>(|_context, request: RpcFrame<SearchRequest>| async move {
    let request: &SearchRequest = request.view()?;
    Ok(results)
})?;

let mut results = client.call::<Search>(request)?;
while let Some(outcome) = results.next().await {
    match outcome? {
        Ok(frame) => consume(frame.view()?),
        Err(error) => handle_search_error(error.view()?),
    }
}
```

四种组合仍然通过同一个 `call` 表达：

| Input | Output | Handler input | Handler output | Client result |
| --- | --- | --- | --- | --- |
| Unary | Unary | `RpcFrame<Request>` | `Result<Response, Error>` | `RpcUnaryCall<Response, Error>` → `RpcResult<Result<RpcFrame<Response>, RpcFrame<Error>>>` |
| Unary | Stream | `RpcFrame<Request>` | `RpcStream<Result<Response, Error>>` | `RpcStream<Result<RpcFrame<Response>, RpcFrame<Error>>>` |
| Stream | Unary | `RpcStream<RpcFrame<Request>>` | `Result<Response, Error>` | `RpcUnaryCall<Response, Error>` → `RpcResult<Result<RpcFrame<Response>, RpcFrame<Error>>>` |
| Stream | Stream | `RpcStream<RpcFrame<Request>>` | `RpcStream<Result<Response, Error>>` | `RpcStream<Result<RpcFrame<Response>, RpcFrame<Error>>>` |

Typed call 是 self-driving 的。poll 返回的 future/stream 时，会公平推进公共 wire call、request encoder 和 response decoder，不要求调用者额外 spawn 或 `join!` 一个 call future。

## Runtime-addressed writer/reader call

所有 RPC 都必须由 `RpcMethod` 静态定义并通过 `register::<Method, _>()` 注册。Workflow
只有运行时的 `address + args`，没有可用于 `call::<Method>()` 的编译期 Method 类型，
因此通过同一个 `RpcClient` 的 wire-level 入口调用已经注册的 typed endpoint：

```rust
let (mut writer, mut reader) = registry.client().call_payload(&address)?;

let written = writer.write(bytes).await?;
writer.write_all(&bytes[written..]).await?;
writer.close().await?;

while let Some(outcome) = reader.read().await? {
    match outcome {
        Ok(frame) => consume(frame.as_ref()),
        Err(error) => consume_method_error(error.as_ref()),
    }
}
```

`call_payload()` 返回独立的异步 writer/reader，可以在同一 executor 上并发推进
full-duplex RPC。`write().await` 等待 request lane 可写，一次最多发布一个 Method
request frame，并返回实际写入长度；输入更大时 caller 可以继续传入剩余 slice，或直接
使用 `write_all().await` 自动分帧。调用者不声明 limit：每帧容量来自已注册 Method 的
固定 `Request` wire size，而它在编译期保证不超过 lane 的 `M`。`close().await` 发布
request EOF。

不知道输入大小、需要让文件或设备直接填充 lane 时，caller 可以使用
`reserve().await`，通过 `AsMut<[u8]>` 得到完整 request frame，最后
`commit(actual_size)`；未 commit 的 reservation 在 drop 时自动取消且不发布数据。
`RpcPayloadReader::read().await` 等待 response，并返回持有 response lane lease 的
`RpcPayloadFrame`；frame 通过 `AsRef<[u8]>` 原地借用 `Response` 或 `Error` wire bytes：

```text
caller RpcPayloadWriter.write().await / reserve().await
    → request lane backpressure
    → RpcFrame<Method::Request> 校验
    → typed handler

typed Method::Response / Method::Error
    → 直接写入 response lane
    → caller RpcPayloadReader.read().await
    → RpcPayloadFrame.as_ref() 得到 &[u8]
```

Runtime caller 可以根据 catalog/schema 将动态参数直接编码进 lane，不需要先构造中间
`Vec<u8>`。文件、图片等大数据由 Streaming Method 定义固定布局的 chunk frame（通常
包含有效长度和 fixed byte array），caller 并发执行 write/read；整个文件不需要进入
内存。`write(&[u8])` 只发生一次 bytes-to-lane copy；`reserve()` 允许数据源直接填充
lane。成功 response 使用普通 frame，typed method error 使用 pipe metadata 标记并终止
response stream，payload 内不增加 header。

## Request-side multicast

当同一份 request 需要交给多个 address 时，RPC 提供 request-side multicast。所有目标只要求
`Request` 类型和 `Input` cardinality 相同；它们的 `Response`、`Error` 和 `Output` 可以各不
相同：

```rust
let branches = client.multicast::<EventFrame, Streaming>(&addresses, input)?;

let (mut writer, branches) = client.multicast_payload(&addresses)?;
```

typed `multicast::<Request, Input>()` 只对共享输入做 typed 编码。因为目标输出类型可以不同，
返回值是按输入 address 顺序排列的 `Vec<RpcMulticastBranch>`；每个 branch 保存自己的 address
和普通 `RpcPayloadReader`。poll 任意 branch 都会协同推进共享 request encoder 和所有 handler，
不需要 implicit executor。`multicast_payload()` 则直接返回一个普通 `RpcPayloadWriter` 和这些
独立 response branches。

multicast 不是把 request 复制进 N 个 lane。一个 call set 只建立一个 request pipe 和 N 个
reader lease；所有 handler 借用同一块 frame bytes。只有所有仍存活的 request reader 都消费或
释放当前 frame 后，writer 才能复用这块 request storage。每个 target 仍占有自己的 response
pipe，因此 response、method error、EOF 和 caller 读取进度彼此独立：

```text
one RpcPayloadWriter
        │
one shared request pipe/frame
    ┌───┴───────────┐
handler A        handler B
    │                 │
response A         response B
    │                 │
branch A           branch B
```

Registry 在任何 payload IO 前解析全部 address，并校验输入 contract。N 个 call lane 必须原子
取得：root multicast 在资源不足时以一个 waiter 等待，nested multicast 立即返回
`NestedLaneExhausted`，单次请求超过 storage 的 lane 总数则返回 `LaneBatchTooLarge`。这避免
多个 multicast 各持有部分 lane 后互相等待。普通 `call()` / `call_payload()` 复用同一个 call
set、batch acquire 和 payload state machine，只是 target 数量为 1。

Registry 只保存 typed endpoint，不存在 payload registration、payload handler 或第二种
endpoint kind。`call::<Method>()` 在 IO 前严格校验完整 Method descriptor；
`call_payload()` 只按 address 解析同一个 endpoint，wire bytes 随后仍由 typed handler 的
`RpcFrame<Request>` 校验。两种入口先创建同一对内部 `RpcPayloadWriter` / `RpcPayloadReader`，
并共用唯一的 wire call 状态机、`RpcClient`、`RpcContext`、call ID、lane acquisition、
公平等待、取消和嵌套死锁保护。`call_payload()` 直接返回这对 handle；`call::<Method>()`
只在其上增加固定布局 request encoder 与 response decoder，不再维护第二套 call driver。

## Static lanes、framing 和限制

`RpcLaneStorage<N, M, Q>` 在初始化时确定 RPC transport 的 payload 上限：

```text
N lanes
└── each lane
    ├── request:  align(16) [u8; M]
    └── response: align(16) [u8; M]

Q fixed root-call waiter slots
```

`N` 是同时 active 的 call/retained response 数量；每个 lane 有独立的 request/response buffer，所以 payload 静态占用约为 `N * 2 * M`，再加 lane metadata 和 `Q` 个 waiter slot。`M` 是 typed frame 和 wire-level writer 的共同硬上限；runtime writer 的可写 frame 进一步收敛为目标 Method 的 `Request` wire size。`write()` 遇到更大的输入只写一帧并返回实际长度；`reserve().commit()` 的长度超过该 Method frame 时返回 `FrameTooLarge`。Streaming 不会占用更大的 buffer，而是逐 frame 复用同一个 lane，并通过 `Pending` 提供 backpressure。

根调用在 `N` 个 lane 全部占用时进入固定 waiter table，按 ticket 顺序等待；超过 `Q` 返回 `LaneWaiterCapacityExceeded`。嵌套调用不能在持有外层 lane 时无限等待：若没有空 lane，立即返回 `NestedLaneExhausted`，避免 `N` 条调用链互相持有 lane 形成死锁。取消 active call 会释放 lane；取消 waiter（包括已经获得 reservation、尚未再次 poll 的 waiter）会把 reservation 交给下一个 waiter。

Lane-backed typed request 通过 `IntoBytes::as_bytes()` 直接复制到 request lane；接收端和 response 端不反序列化，而是由 `RpcFrame<T>` 持有 frame lease，并通过 `TryFromBytes::try_ref_from_bytes()` 返回指向 lane 的 `&T`。response pipe metadata 标记当前 frame 是成功 Response 还是 Method Error，payload 本身仍从 aligned buffer 的 offset 0 开始，不增加 header、不破坏 alignment，也不创建中间 `Vec<u8>`。

`RpcFrame<T>` drop 前，对应 pipe 不会被覆盖；drop 时 frame 才被消费并唤醒等待的 writer/reader。Unary response frame 还会保留整个 lane，因此调用者应在用完 view 后尽快 drop frame。若需要跨越后续调用长期保存结果，应把所需字段复制到自己的 fixed-layout storage，再释放 frame。Streaming 同样要求消费并释放当前 frame 后，下一帧才能复用该方向的 buffer。

Unary 必须恰好包含一个成功或错误 frame。Streaming 包含零个或多个成功 frame，并可用一个 Method Error frame 终止；error 后的 handler stream items 不再发送。Request/Response/Error 都是固定布局，frame size 直接等于对应消息的 `size_of`。`RpcRegistry<N, M, Q>` 和 Method descriptor 在 Method 单态化时通过 const assertion 验证三种消息均能放入 lane 的 `M` bytes 且 alignment 不大于 lane frame 的实际 alignment；不满足时编译失败，不产生运行时 Method layout 容量或 alignment 错误分支。

Typed message 和 transport payload 已经完全固定布局：消息不能携带 `String`、`Vec` 等动态字段，response view 直接借用 lane。Registry entries、boxed handler/future 等 RPC 控制对象目前仍会使用 heap；若固件 profile 要求整个 RPC runtime 完全无 heap，还需要继续把这些控制对象放入 object pool。

Registry 在注册 handler 时保存 method descriptor。Typed client 会在开始任何 payload IO 前校验 method marker、request/response/error type 和两侧 cardinality，防止同一 address 上发生错误解析。

Zerocopy fixed layout 是 RPC endpoint 的 wire contract；alignment、padding、bit validity 和 frame lease 都是公开契约的一部分。`call_payload()` 不改变这个协议，只允许在没有 Rust Method 类型时直接写入和读取相同的 wire frames。

RPC 不关心：

* Event
* Workflow
* Scheduler
* Gateway
* Agent
* Component 的具体类型

RPC 是系统中 Component 之间唯一的主动调用协议。

例如：

```text
Agent → Search
Search → HTTP
Agent → Lua
Agent → Scheduler
WorkflowRuntime → Agent
```

这些全部都是 RPC。

## Unary

一次请求对应一次响应：

```text
Agent → scheduler.create → ScheduleId
Search → http.request → HttpResponse
Agent → lua.execute → LuaResult
```

## Stream

用于持续产生数据或传输流式内容：

```text
Agent stream
HTTP response body
文件
音频
视频
大段文本
实时数据流
```

Unary 与 Stream 不属于不同的调用入口，而是由 `RpcMethod` 的输入输出 cardinality 决定。

Stream 不只是“大对象传输”，也可以用于小块但持续产生的数据，例如 LLM token、日志和实时消息。

---

# 3. Component

整个系统只有一种运行对象：

```text
Component
```

例如：

```text
Gateway
Agent
Scheduler
WorkflowRuntime
Search
HTTP
Lua
Storage
```

代码模型中不存在：

```text
ActiveComponent
PassiveComponent
```

所谓 active 和 passive，只是 Component 在行为上的区别，不进入类型系统。

例如：

* Scheduler 的 `run()` 会持续等待 timer；
* Gateway 的 `run()` 会持续等待外部消息；
* HTTP 可能只在收到 RPC 调用时执行；
* WorkflowRuntime 主要在收到 Event 或 workflow RPC 调用时执行。

它们依然都实现同一个 Component 生命周期。

---

# 4. Component 生命周期

所有 Component 都遵循统一生命周期：

```text
register
    ↓
run
    ↓
unregister
```

概念接口：

```rust
use core::{future::Future, pin::Pin};

pub type ComponentFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), ComponentError>> + 'a>>;

trait Component<const M: usize> {
    fn register(
        &mut self,
        ctx: &mut RegisterContext<'_, M>,
    ) -> Result<(), ComponentError>;

    fn run<'a>(
        &'a mut self,
        ctx: RunContext<M>,
    ) -> ComponentFuture<'a>;

    fn unregister(
        &mut self,
        ctx: &mut UnregisterContext<'_>,
    ) -> Result<(), ComponentError>;
}
```

这里的设计原则是：

* `register()` 和 `unregister()` 是同步、短小、不可阻塞的装配操作；
* `run()` 是 Component 唯一的顶层异步生命周期；
* Router 以 Component 为生命周期管理单位，而不是管理 Component 内部零散的 task；
* Component 内部如果需要多个并发循环，应当在 `run()` 中使用 `select!`、`join!` 等结构化并发自行组织。

## register

负责：

* 注册 RPC；
* 初始化内存中的资源和状态；
* 检查名称、schema 和 visibility 冲突；
* 建立 RPC facade、EventEmitter、mailbox sender 等对外句柄。

`register()` 不进入长期运行循环，也不执行网络连接、异步设备初始化等需要等待的工作。这类异步启动逻辑应当放进 `run()`。

Router 应记录 Component 在注册阶段创建的所有 registration，并在卸载时自动清理，避免 Component 自己逐个注销导致遗漏。

## run

`run()` 负责 Component 的完整异步运行期，例如：

```text
等待 timer
等待 socket
等待外部消息
处理 mailbox command
emit typed Event
调用 RPC
推进内部状态
响应 shutdown
```

Component 可以自然使用：

```rust
timer.await;
socket.read(...).await;
ctx.rpc().call::<SomeMethod>(request)?.await?;
ctx.emitter().emit::<SomeEvent>(input).await?;
```

`RpcClient` 和 `EventEmitter` 面向不同语义：前者调用一个明确的 RPC，后者把一个 typed
Event 编码为 `internal.emit` 的 binary request。`EventEmitter` 内部仍复用同一个
`RpcClient`，不建立第二套 transport。

对于没有持续后台逻辑的 Component，`run()` 可以只等待 Router shutdown。这个长期 Pending future 只产生很小的运行时开销，但换来了统一、清晰的生命周期模型。

`run()` 持有 `&mut self`，因此在运行期间它是 Component 可变状态的唯一 owner。对于也需要访问同一份状态的 RPC，推荐使用 mailbox：

```text
RPC Handler
    ↓ send command
Component::run()
    ↓ receive command
    ↓ mutate component state
```

mailbox 只是有状态 Component 的内部实现模式，不是 EventRouter 的全局要求。无状态 RPC 或持有独立 cloneable handle 的 RPC handler 可以直接执行。

## unregister

`unregister()` 只负责同步拆除：

* 清理本地资源；
* 移除残余 registration metadata；
* 完成不需要等待的最终收尾。

动态卸载采用 hard cancellation。Router 可以在任意 suspension point drop
`run()` future，因此 Component 的 run future 必须 cancellation-safe，不能依赖 future
尾部代码一定执行。必须完成的最终资源释放放在同步 `unregister()` 或 Component 自身的
`Drop` 中。

`unregister()` 返回错误时，EventRouter 保留处于 cleanup-only 状态的 Component；调用方
可以使用同一个 ComponentId 重试 `unload()`。因此失败的 unregister 操作必须 retry-safe。

---

# 5. RpcRegistry

`RpcRegistry` 管理：

```text
RPC Address
    ↓
RPC Handler
```

职责包括：

* 注册；
* 注销；
* RPC 地址解析；
* typed 与 runtime-addressed call 的统一 frame dispatch；
* 分组；
* visibility；
* schema；
* catalog；
* 调用上下文传播；
* 直接自调用检查。

Registry 的 catalog discovery 是同步只读快照：

```rust
for group in registry.groups() {
    for address in registry.rpcs(&group) {
        println!("{group}: {address}");
    }
}
```

`groups()` 返回包含 typed endpoint 的非空 group，`rpcs(&group)` 返回该 group 当前
注册的完整 `RpcAddress`；两者均按字典序排列。后续 register/unregister 不会修改已经
返回的 snapshot，调用方需要重新查询以观察新状态。

例如：

```text
RpcRegistry
├── agent
├── search
├── http
├── lua
├── scheduler
└── workflow
```

对 RpcRegistry 来说，它不关心 RPC 背后的实现到底是：

* Agent；
* WorkflowRuntime；
* Lua；
* HTTP；
* Scheduler。

它只知道：

```text
RpcAddress → RpcHandler
```

---

# 6. Workflow 和 WorkflowRuntime

这里必须严格区分两个概念。

## Workflow

Workflow 不是 Rust 对象，也不是 Component。

Workflow 是纯数据定义：

```text
Workflow = JSON
```

例如：

```json
{
  "id": "gateway_to_agent",
  "match": {
    "event": "gateway.message.received"
  },
  "steps": [
    {
      "call": "adapter.gateway_message_to_agent"
    },
    {
      "call": "agent.run"
    }
  ]
}
```

Workflow JSON 可以描述：

* Event ID 匹配；
* RPC 调用；
* 顺序执行；
* 条件分支；
* 循环；
* 后续可能支持的并行和 join。

Workflow 本身不执行任何东西，它只是数据。

Workflow JSON 只表达调用流，不表达具体参数，也不提供 `$event.payload`、JSONPath 或字段
映射。execution 的初始值是 Event 的 opaque payload；一个 RPC step 的 response 原样成为
下一个 step 的 request。相邻类型不一致时，Workflow 必须显式调用 typed Adapter RPC：

```text
Event payload
    ↓
Adapter RPC: EventMessage → TargetRequest
    ↓
Target RPC
```

WorkflowRuntime 不执行业务数据转换。

## WorkflowRuntime

`WorkflowRuntime` 本身不是 Component。它是只依赖 `claw-rpc` 的 Workflow Future。
EventRouter 内部的私有 `WorkflowComponent` adapter 才实现 Component。

它负责：

* 加载和管理 Workflow JSON；
* 接收 Event；
* 匹配符合条件的 Workflow；
* 创建 Workflow execution；
* 解释执行 Workflow JSON；
* 维护 execution context；
* 通过 RpcRegistry 的 runtime-addressed call 原样转发 opaque payload；
* 将一个 step 的 output 作为下一个 step 的 input。

结构：

```text
WorkflowRuntime
├── Workflow JSON definitions
├── Event ID matcher
├── Workflow interpreter
├── Execution state
└── RPC step executor
```

当前第一阶段实现使用已经验证过的 `WorkflowDefinition` 作为内存表示：

```rust
WorkflowDefinition {
    id: WorkflowId,
    event: Rule,
    steps: Vec<RpcAddress>,
}
```

Workflow control RPC 修改之后新 Event 使用的 definition 集合，并保持 load 顺序进行匹配；
已经 running 的 execution 持有自己的 step snapshot，不会被 definition unload 中途改写。
WorkflowRuntime 不从 application 面向的 `claw-event-router` facade 重导出，外部 Component
不能通过 Event Router 取得 handle 或直接调用它的可变方法。
`workflow.load` 使用 streaming request 承载完整 Workflow JSON，因此 JSON 长度不受单个 RPC
frame capacity 限制；`workflow.unload` 同样使用 streaming JSON request。条件和循环尚未进入
这一阶段。

每个匹配结果的第一个 step 由一次 request-side multicast 启动。每个独立 response branch
随后成为一个 running Workflow execution。`WorkflowRuntime::poll()` 以 round-robin 方式每轮
最多 poll 每个 execution 一次；execution 内部并发 poll 相邻 step 间的 response-to-request
driver，因此 streaming step 不需要完整缓存，也不依赖 implicit executor：

```text
first branch response ──→ step 2 request
step 2 response       ──→ step 3 request
...
last step response    ──→ drain until EOF
```

正常 EOF 记为 completed；transport error、Method error 或相邻 frame size 不匹配记为 failed。
这些 fire-and-forget 结果由 Runtime 记录，不会终止 WorkflowRuntime，也不会返回给已经完成
ownership transfer 的 EventEmitter。

---

# 7. WorkflowRuntime 与 RpcRegistry 的关系

`RpcRegistry` 和 `WorkflowRuntime` 是由 EventRouter 聚合的两个独立 runtime。

```text
EventRouter
├── RpcRegistry
└── WorkflowRuntime
```

但它们在运行时双向连接。

## WorkflowRuntime 注册到 RpcRegistry

EventRouter 的私有 `WorkflowComponent` adapter 被 load 进 Router 时，将 WorkflowRuntime
提供的统一 Event ingress handler 以及后续 control handlers 注册到 RpcRegistry：

```text
WorkflowRuntime
    │ provides ingress/control handlers
    ▼
WorkflowComponent (inside claw-event-router)
    │ registers internal.emit once
    ▼
RpcRegistry
```

每一种 Event 不单独注册 endpoint，也不存在
`register_event::<GatewayMessageReceived>()`。所有 Event 都通过唯一的 `internal.emit` 进入
WorkflowRuntime。除 Event ingress 外，Workflow definition 的加载、卸载都只能通过
`workflow.load` / `workflow.unload` 与外部 Component 交互；EventRouter 不公开可变 Runtime
handle。两个 control RPC 的 request 都是 streaming JSON：

```text
Agent
    ↓ call workflow RPC
RpcRegistry
    ↓
WorkflowRuntime
    ↓
执行指定 Workflow JSON
```

## WorkflowRuntime 通过 RpcRegistry 调用其他 RPC

执行 Workflow JSON 时，WorkflowRuntime 只有运行时的 RPC address 和 opaque binary
payload，因此使用 `call_payload()` 调用已经注册的 typed endpoint：

```text
WorkflowRuntime
    ↓
RpcRegistry.call_payload("adapter.gateway_message_to_agent")
RpcRegistry.call_payload("agent.run")
RpcRegistry.call_payload("lua.execute")
RpcRegistry.call_payload("scheduler.create")
```

因此形成：

```text
               ┌───────────────┐
               │  RpcRegistry  │
               └──────▲───┬────┘
                      │   │
       register as RPC│   │call RPCs
                      │   ▼
               ┌─────────────────┐
               │ WorkflowRuntime │
               └─────────────────┘
```

这不是层级依赖错误，而是 EventRouter 在构造阶段建立的运行时组合关系。

---

# 8. Event 和 EventEmitter

Event 不是传统 Pub/Sub 消息，也不是 JSON object。每一种 Event 是一个 typed 描述，声明
稳定的 Event ID、message 类型和 input cardinality：

```rust
pub trait Event {
    const ID: &'static str;

    type Message: RpcMessage;
    type Input: EventInputMode<Self::Message>;
}
```

例如：

```rust
struct GatewayMessageReceived;

impl Event for GatewayMessageReceived {
    const ID: &'static str = "gateway.message.received";
    type Message = GatewayMessageFrame;
    type Input = Streaming;
}

struct SchedulerTriggered;

impl Event for SchedulerTriggered {
    const ID: &'static str = "scheduler.triggered";
    type Message = SchedulerTrigger;
    type Input = Unary;
}
```

Caller 通过 typed `EventEmitter` 产生 Event：

```rust
emitter
    .emit::<GatewayMessageReceived>(message_stream)
    .await?;

emitter
    .emit::<SchedulerTriggered>(trigger)
    .await?;
```

`EventEmitter` 是唯一 `internal.emit` RPC 的 caller facade。它根据 `E::ID`、
`E::Message` 和 `E::Input` 检查 typed input，然后将 Event ID 与 message wire bytes 编码成
`InternalEmitFrame<M>` stream：

```text
typed Event input
    ↓ EventEmitter
Streaming<InternalEmitFrame<M>>
    ↓ RpcClient.call::<InternalEmit<M>>()
internal.emit
```

这里的 `InternalEmitFrame`、`InternalEmitRequest` 和 `EmitErrorFrame` 都位于私有
`workflow::ingress` 实现中。Component 只能通过 `EventEmitter` 产生 Event，不能直接注册、
构造或解析这套内部协议。

在这次 RPC 中，`EventEmitter` 是 caller，WorkflowRuntime 是 handler。WorkflowRuntime
接收到的 Event 位于 `InternalEmit` 的 request/input 方向；`RpcMethod::Output` 只可能返回给
EventEmitter，不能用来表示“交给 WorkflowRuntime 的 payload”。

`InternalEmit` 的 request side 固定使用 Streaming，因为外层 frame stream 需要同时承载
Unary Event 和 Streaming Event。inner cardinality 仍由具体 Event 类型决定：

```text
InternalEmitFrame<M> stream
├── header
│   ├── Event ID
│   ├── message wire/framing metadata
│   └── inner Unary or Streaming
└── opaque payload bytes
```

一个 `internal.emit` RPC call 只承载一个 Event。`InternalEmitFrame<M>` 的大小直接等于
EventRouter 的 RPC frame capacity `M`；header 大小通过 `size_of::<InternalEmitHeader>()`
计算，剩余的 `M - header size` bytes 同时作为 Event ID 与 Payload frame 的容量。它使用
固定布局的 tagged frame：第一帧必须是 Header，后续帧必须是 Payload，request EOF 同时
表示 Event input 结束，不再额外发送 End frame。

```text
Header frame
├── frame kind
├── inner input cardinality: Unary / Streaming
├── Event message wire size
└── Event ID

Payload frame 0..N
├── valid byte length
└── opaque payload chunk

request EOF
```

Frame header 直接使用 Rust enum 和 `usize`，它只在同一个 Rust runtime 内传递，不定义额外
的跨平台 wire 类型。unused data bytes 必须清零。Event ID 是 ASCII dotted identifier，
其上限与 payload chunk 容量都由 `M - size_of::<InternalEmitHeader>()` 自动得到。Event ID
只出现在 Header，不会在每个 payload frame 中重复。

EventEmitter 将连续的 `E::Message` wire bytes 分片到 Payload frame。单个 message 可以跨越
多个 outer frame；WorkflowRuntime 根据 Header 中的 message wire size 机械恢复 inner frame
边界，不解释 message 内容。Unary 必须最终得到恰好一个完整 message；Streaming 可以得到
零个或多个完整 message。Header 缺失或重复、非法 Event ID、零长度 message、非法 frame
length、Unary 数量错误以及 EOF 时存在不完整 message，都通过
`InternalEmit::Error = EmitErrorFrame` 返回。

`InternalEmit` 使用 unary `()` 作为 ownership accepted 的完成信号：

```rust
impl<const M: usize> RpcMethod for InternalEmit<M> {
    type Request = InternalEmitFrame<M>;
    type Response = ();
    type Error = EmitErrorFrame;

    type Input = Streaming;
    type Output = Unary;
}
```

这里没有增加新的 RPC output mode。`Response = ()` 表示没有业务返回值，`Output = Unary`
表示接收方仍明确完成一次调用；成功 response 是现有 RPC 已支持的零字节 typed frame。
Method 失败继续通过 `EmitErrorFrame` typed error 通道返回。

`EventEmitter::emit()` 因此仍然是 async API：

```rust
emitter.emit::<SomeEvent>(input).await?;
```

这次 `await` 会等待 Header 被接收、Event ID 完成匹配，并等待 Event payload 完整移交给匹配
Workflow 的 ingress：Unary Event 的单个 message 已经写入共享 request lane，或者 Streaming
Event 已到 EOF 且所有完整 message 都已移交。它不等待 Workflow execution、Adapter RPC 的
业务处理或任何后续 RPC step 完成。

因此 `emit` 是 fire-and-forget：ownership 移交前的编码、传输、背压或接收失败可以返回给
caller；ownership 移交后发生的 Workflow 失败不能再返回给 emitter，必须由 WorkflowRuntime
自行记录、重试或上报。

Streaming Event 不完整缓存。`internal.emit` handler 通过 `InternalEmitRequest::accept()` 解析
Header、按 Event ID 找出匹配的 Workflow，并把各 Workflow 第一个 step 的 address 交给
`multicast_payload()`。`InternalEmitRequest::forward_to()` 只根据 message size 恢复边界：一个
inner message 即使跨多个 244-byte outer chunk，也会被直接写入一次共享 request frame，不先
收集进临时 `Vec`。所有匹配目标借用同一块完整 message bytes；最慢的 request reader 决定这块
frame 何时可复用，所以背压会沿 multicast writer、`internal.emit` handler、`internal.emit`
request lane 原样传回 EventEmitter。每个 Workflow 的 response branch 独立，并由
WorkflowRuntime 保留以继续驱动各自后续 step。这里不再额外建立 Event-owned bounded pipe。

这个过程完全由现有 RPC call state machine 和 EventRouter 的 cooperative poll 推进，不创建
task，也不依赖 implicit executor。没有匹配 Workflow 时，WorkflowRuntime 调用
`InternalEmitRequest::discard()` 校验并消费 payload；
只有一个匹配时走同一套 target-count = 1 的 call-set 路径。

Streaming Event 的 ownership 按 frame 移交，因此它不是原子的。若 caller 取消、transport
失败或 EOF 时存在不完整 message，Runtime 关闭 multicast request 并取消对应 Workflow
execution；已经完成
的 RPC step 和外部 side effect 不回滚。`emit().await` 在这种情况下返回接收阶段错误。正常
EOF 且所有 frame 都已被匹配目标接管后，`emit().await` 返回成功，而 Workflow 可以继续处理
已经接收的数据和独立 response branches。

Streaming Event 必须是有限流。需要“完整接收后才执行”的大 payload 应先保存到外部存储，
再通过 Unary Event 发送对应 handle；无限连接、长期订阅和连续媒体会话应使用普通 Streaming
RPC，Event 只负责携带启动或定位该 stream 的 handle。

WorkflowRuntime 只解码 Event ID 进行匹配。它不把 payload 解码成
`GatewayMessageFrame`、`SchedulerTrigger` 或其他业务类型，也不读取 payload 字段。必要的
message boundary 和 cardinality 只作为 transport metadata 被保留。

`internal.emit` 不向 emitter caller 暴露下游 Workflow 的业务结果。下游 response 只在
Workflow execution 内部作为后续 RPC step 的 input 流动。

实际路径是：

```text
typed Event
    ↓ EventEmitter
internal.emit typed RPC carrying opaque binary
    ↓ WorkflowRuntime matches Event ID only
opaque payload
    ↓ call_payload(Adapter RPC)
typed Adapter handler decodes Event message
    ↓
target RPC
```

---

# 9. Event 与 Workflow 的关联方式

Event 和 Workflow 之间不存在静态绑定。

不是：

```text
Event Type → 固定 Workflow
```

也不是由 Rust 代码写：

```rust
workflow!(
    trigger = GatewayMessageReceived,
)
```

Workflow 是 JSON，匹配规则也属于 Workflow JSON 数据。

例如：

```json
{
  "id": "gateway_to_agent",
  "match": {
    "event": "gateway.message.received"
  },
  "steps": [
    {
      "call": "adapter.gateway_message_to_agent"
    },
    {
      "call": "agent.run"
    }
  ]
}
```

运行时：

```text
EventEmitter emits typed Event through internal.emit
    ↓
WorkflowRuntime 查询候选 Workflow JSON
    ↓
只根据 Event ID 匹配
    ↓
将 opaque payload 原样写入第一个 Adapter RPC
```

这样：

* Event 不知道 Workflow；
* Workflow 不知道 Event producer；
* Gateway 不知道 Agent；
* EventRouter 不需要维护独立的 Event-to-Workflow 映射表；
* WorkflowRuntime 不理解 Event payload；
* Workflow JSON 不构造 RPC 参数；
* Workflow 可以动态增加、删除和修改；
* 一个 Workflow 可以匹配多种 Event；
* 一个 Event 也可以匹配一个或多个 Workflow。

所以 Event 与 Workflow 只通过数据化的 Event ID matcher 解耦关联。业务 payload 的类型转换
属于显式 Adapter RPC，而不是 matcher 或 Workflow JSON。

---

# 10. EventRouter

EventRouter 是整个 Runtime 的组合根。

内部结构：

```text
EventRouter
├── Router
│   ├── RpcRegistry
│   │   └── internal.emit
│   └── Components
│       ├── WorkflowComponent
│       └── Other Components
└── WorkflowComponent owns mandatory WorkflowRuntime
```

底层 `Router` 负责：

* 构造 RpcRegistry；
* 为 Component 提供复用 `RpcClient` 的 typed EventEmitter；
* 动态注册 Components；
* 管理 Component 生命周期；
* 驱动 Component 的 `register/run/unregister`；
* 作为一个 `Future` 被外部 Executor poll；
* 允许在两次 poll 之间同步 load/unload Component。

`EventRouter` 内部创建 WorkflowRuntime，用私有 WorkflowComponent 包装后作为第一个
Component 装入 Router；application 不能构造、替换或取得 Runtime handle。EventRouter 将后续 Component lifecycle 和
`Future::poll` 委托给 Router。运行观察面由 `workflow_info()` 返回聚合 execution counters 和
last failure 的 immutable `WorkflowInfo` snapshot；较重的 definition catalog 由单独的
`workflow_definitions()` 按需复制。这样查询运行状态不会复制所有 Workflow，同时裸 Router
不会被误认为已经具备 Event matching 和 Workflow 执行能力，也不会绕过 RPC 修改
WorkflowRuntime。

构造过程：

```text
EventRouter::new(rpc_lanes, static_claw_fs, persistence_directory)
├── Router::new(rpc_lanes)
├── WorkflowRuntime::new()                  # internal
├── restore indexed Workflow JSON files from ClawFs
├── Router::load(workflow_component)        # internal
│   ├── register internal.emit / workflow.load / workflow.unload
│   └── receive RpcClient in RunContext
├── retain immutable WorkflowRuntime view
└── accept additional Components
```

---

# 11. 执行模型

Router 和 EventRouter 都不是 Platform Executor。

它不负责：

* 创建线程；
* 创建 OS task；
* 跨核调度；
* 平台 reactor；
* 通用 task spawning。

Router 实现 `Future`；EventRouter 也实现 `Future` 并直接委托给内部 Router。二者都不额外
提供含义重复的 `run()` 方法：

```rust
let mut event_router = EventRouter::new(rpc_lanes, filesystem, workflow_directory)?;
event_router.load(Box::new(component))?;
(&mut event_router).await?;
```

它由外部 Executor 驱动：

```text
Embassy
Tokio
Custom Executor
FreeRTOS-backed executor
WASM executor
        ↓ poll
EventRouter Future
```

所以结构是：

```text
External Executor
    ↓
EventRouter Runtime
    ↓
Components + WorkflowRuntime + RpcRegistry
```

---

# 12. Component 驱动

Router 以“一份 Component 对应一个持久化顶层 `run()` future”为基本模型：

```text
ComponentId
    ↔ one Component
    ↔ one run future
```

Router 只管理 Component 的顶层生命周期，不向 Component 暴露 `attach_task/unattach_task` 作为一等 API。

Component future 保存在 Router 的 Component entry 中，而不是保存在一次临时的
`run()` 调用栈上。因此外层等待被 `select` 取消后，下一次 poll 会继续原 Component
future，不会重新创建或丢失其异步状态。

如果一个 Component 内部同时需要处理多个异步来源，应当在自己的 `run()` 内组织：

```rust
Box::pin(async move {
    loop {
        select! {
            command = self.commands.next() => {
                self.handle_command(command?).await?;
            }

            _ = self.next_timer() => {
                self.trigger_due(&ctx).await?;
            }

        }
    }
})
```

这保持了清晰的职责边界：

```text
Router 管理 Component 生命周期
Component 管理自己的内部并发
```

Router 不需要理解 Component 内部具体在等待 timer、socket、mailbox 还是其他异步源。

如果 Component 需要执行：

```text
CPU-heavy computation
blocking filesystem operation
blocking C API
compression
large parsing task
```

如何 offload、使用什么 worker、如何设置队列和背压，都是该 Component 自己的职责。

Router 只要求：

> Component 的 `run()` 必须是 cooperative 的，不能长时间阻塞负责驱动 Router 的线程。

---

# 13. 动态加载、卸载与异步驱动

Caller 可以直接使用 Router 的动态 Component 管理 API；EventRouter 对其他 Component 委托
同样的 API：

```rust
let id = router.load(Box::new(component))?;
router.unload(id)?;
```

`Router::load()` / `Router::unload()` 以及 EventRouter 的委托方法都接收 `&mut self`，并同步
完成生命周期变更。它们只能在一次 `Future::poll` 返回之后、下一次 poll 开始之前调用。
Rust 的独占借用保证它们不会与同一个 Router 的一次 poll 同时执行。

## 动态加载

```text
load(component)
    ↓
分配 ComponentId
    ↓
Component::register()
    ↓
提交 RPC registrations
    ↓
创建并插入 Component::run() future
    ↓
标记 Running
    ↓
返回 ComponentId
```

注册过程应使用 transaction/registration token。若中途失败，EventRouter 自动回滚已经创建的 RPC、schema 和其他 registration。

## 动态卸载

```text
unload(component_id)
    ↓
revoke Component RPC registrations，拒绝新调用并取消在途 handler 的后续 poll
    ↓
drop Component::run() future，硬取消运行并释放 Component 借用
    ↓
Component::unregister()
    ↓
自动移除 RPC registrations
    ↓
删除 Component entry
```

如果 RPC revoke 或 `unregister()` 失败，entry 保留为 cleanup-only 状态，后续
`unload(component_id)` 从未完成的清理步骤继续重试。该状态不再拥有 run future。

普通 `RpcRegistry::unregister()` 仍允许已经准备好的调用完成；Component unload 使用更强的
内部 revoke 语义。revoke 后，在途调用下一次被 poll 时返回 `EndpointRevoked`，不会再次
poll handler。

当任一 Component 意外结束、EventRouter 即将返回 `Ready` 时，终止清理按全局三阶段执行：

```text
revoke all Component RPC registrations
    ↓
drop all Component run futures
    ↓
unregister all Components
```

终止阶段的清理失败与原始退出原因一起返回。直接 drop EventRouter 时也执行相同的
best-effort 清理，但 Drop 无法向调用者传播错误，因此 Component 自身的 Drop 仍是底层
资源释放的最后保障。

EventRouter 不使用 command queue，也不在内部 spawn task。运行期控制由应用显式地把
EventRouter Future 与自己的命令来源组合；命令分支胜出时，当前 EventRouter 的临时
poll 借用已经释放，可以直接调用 `load/unload`，然后继续 poll 同一个 EventRouter：

```text
Caller
    ↓ poll EventRouter → Pending
    ↓ receive application command
    ↓ load/unload with &mut EventRouter
    ↓ poll EventRouter again
```

## 动态异构 Future

不同 Component 的 `run()` 会产生不同的 Future 类型，因此 EventRouter 内部需要类型擦除后的动态 task set。

V1 采用架构优雅优先的实现：

```rust
pub type ComponentFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), ComponentError>> + 'a>>;
```

外部 Executor 始终只驱动一个根 Future：

```text
EventRouter
```

EventRouter 内部的动态 task set 是 Component 生命周期的调度实现细节，不向 Component 暴露通用 spawn/attach API，也不负责线程或平台级调度。

---

# 14. RPC 调用规则

RPC 允许间接形成环：

```text
A
↓
B
↓
A
```

禁止直接自调用：

```text
A
↓
A
```

也就是：

> 一个 RPC endpoint instance 不能同步地通过 RpcRegistry 再调用自身。

但是：

```text
workflow
    ↓
agent
    ↓
workflow
```

是允许的。

因为 Workflow 调用关系来自显式的 Workflow JSON，是否形成循环、循环多少次、什么时候退出，都属于 WorkflowRuntime 的执行语义。

RpcRegistry 不负责：

* 全局 cycle detection；
* 强制 DAG；
* 检查完整调用栈是否重复。

它只禁止直接 self-call。

---

# 15. Gateway

Gateway 是一个普通 Component。

它负责：

```text
外部消息协议
    ↓
构造 typed GatewayMessageReceived input
    ↓
emitter.emit::<GatewayMessageReceived>(input)
```

Gateway 不认识 Agent，也不硬编码：

```text
收到消息 → 调用 Agent
```

它只产生一个 typed Event：

```text
GatewayMessageReceived
├── Event ID = gateway.message.received
├── Message = GatewayMessageFrame
└── Input = Unary or Streaming，由 Event 定义
```

WorkflowRuntime 匹配对应 Workflow JSON：

```json
{
  "id": "gateway_to_agent",
  "match": {
    "event": "gateway.message.received"
  },
  "steps": [
    {
      "call": "adapter.gateway_message_to_agent"
    },
    {
      "call": "agent.run"
    }
  ]
}
```

因此：

```text
Gateway
    ↓ EventEmitter → internal.emit
WorkflowRuntime
    ↓ match Event ID only
Adapter RPC
    ↓ typed conversion
Agent RPC
```

Gateway 与 Agent 完全解耦。

---

# 16. Scheduler

Scheduler也是普通 Component 和 RPC Handler。

它的职责是：

```text
Time Condition
    ↓
Trigger One Action
```

例如：

```text
到达某个时间
    ↓
call workflow RPC
```

或者：

```text
到达某个时间
    ↓
emitter.emit::<SchedulerTriggered>(trigger)
```

Scheduler 不负责：

* DAG；
* 多步骤执行；
* 条件分支；
* Workflow 状态；
* 多节点编排。

这些全部属于 WorkflowRuntime。

Scheduler 只负责“什么时候触发一个目标”。

---

# 17. 最终调用关系

Gateway 消息场景：

```text
Gateway
    │
    │ emit::<GatewayMessageReceived>()
    ▼
internal.emit
    │ opaque payload
    ▼
WorkflowRuntime
    │
    │ match Event ID only
    ▼
Workflow Execution
    │
    │ call Adapter RPC with opaque payload
    ▼
Adapter
    │ typed Event message → Agent request
    ▼
Agent
    │
    ├────► Search
    │         │
    │         └────► HTTP
    │
    ├────► Lua
    │
    └────► Scheduler
```

Scheduler 到期：

```text
Scheduler
    │
    │ timer expires
    ▼
emit::<SchedulerTriggered>() / call workflow control RPC
    │
    ▼
internal.emit / WorkflowRuntime RPC
    │
    ▼
WorkflowRuntime
    │
    ▼
RPC calls
```

直接调用场景：

```text
Agent → RpcRegistry → Search
Search → RpcRegistry → HTTP
Agent → RpcRegistry → Lua
Agent → RpcRegistry → Scheduler
Agent → RpcRegistry → WorkflowRuntime
```

---


# 18. Component Runtime 的最终决策

Component Runtime 采用以下明确约束：

```text
一份 Component
    ↓
一个顶层 run Future
    ↓
Router 负责加载、停止和卸载
```

不采用 `attach_task/unattach_task` 作为公开 Component API。原因是它会把 Component 内部并发和 task supervision 泄漏给 EventRouter，使一个 Component 对应 0..N 个独立生命周期，增加失败、退出、卸载和资源共享语义。

对于有状态 Component：

```text
RPC facade → mailbox → Component::run() → mutable state
```

对于无状态或具有独立 handle 的 Component，RPC 可以直接执行，不必强制经过 mailbox。

V1 接受 boxed future、动态分发和 mailbox hop 的成本，以换取：

* 清晰的所有权；
* 统一的生命周期；
* 动态加载和卸载；
* 自然的 async 编程；
* 较少的 unsafe 和 executor 定制。

---

# 19. 最终概念定义

## RPC

系统底层统一的 unary / stream 调用协议。

## RpcRegistry

负责 RPC 的注册、注销、寻址、dispatch、visibility、schema 和 catalog。

## Component

系统中唯一的运行对象，遵循：

```text
register → run → unregister
```

`register/unregister` 是同步装配与拆除；`run()` 返回 boxed `ComponentFuture`，代表 Component 唯一的顶层异步生命周期。Component 可以提供 RPC，也可以通过 typed EventEmitter 产生 Event；有状态 RPC 可以通过 mailbox 与 `run()` 中独占的状态交互。

## Workflow

只描述 Event ID 匹配和 RPC 调用流的 JSON 数据，不描述具体参数或 payload 字段映射。

Workflow 本身不是 Component，也不是 Rust handler。

## WorkflowRuntime

EventRouter 内部的必选 Component，负责管理和解释 Workflow JSON、只按 Event ID 匹配，并通过 RpcRegistry 的 runtime-addressed call 原样转发 opaque payload 和执行 RPC steps。它不是公共 Rust handle；外部可变交互只能走其 RPC，观察则统一读取 `EventRouter::workflow_info()` 返回的 `WorkflowInfo` snapshot。

## Event

由 Event ID、typed message 和 Unary/Streaming input cardinality 定义的 WorkflowRuntime 外部输入。Caller 侧保持 typed；进入 `internal.emit` 后 payload 被视为 opaque binary。Event 不绑定 Workflow，也不是传统 Pub/Sub 消息。

## EventEmitter

Workflow Event ingress 的公开 typed producer。`EventEmitter<M>` 从 EventRouter 的 RPC frame capacity 继承 `M`；`emit::<E>(input)` 检查具体 Event 的 message 和 cardinality。内部仍通过唯一的 `internal.emit` endpoint 传输 Event ID 与 opaque payload，但其 frame、header 和 request parser 不属于公共 API。每一种 Event 不单独注册 RPC endpoint。

## Adapter RPC

Workflow 中显式的 typed 转换节点。它是第一个解释 Event payload 的位置，负责将 Event message 转换成目标 RPC Request；WorkflowRuntime 和 Workflow JSON 都不执行这种业务转换。

## EventRouter

完整 Event 路由运行时的组合根，定义为 `Router + WorkflowRuntime`。

## Router

底层 Component 路由器，拥有 RpcRegistry，负责 Component 的注册、生命周期和 cooperative
poll，但自身不匹配 Event，也不解释 Workflow。

最终可以浓缩成一句话：

> **Router 负责 RPC、Component 生命周期和 poll；EventRouter = Router + WorkflowRuntime。Component 通过 typed EventEmitter 将 Event 编码进唯一的 `internal.emit` RPC；WorkflowRuntime 只按 Event ID 选择 Workflow，并将 opaque payload 原样转发给 typed Adapter RPC，再解释执行后续 RPC 调用流。**
