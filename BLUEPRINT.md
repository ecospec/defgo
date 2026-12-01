# `github.com/defjs/defgo` 架构与演进开发蓝图（Go 1.27+ · 标准库优先 + 全协议适配器）

> 本文档综合《现代 Golang HTTP 请求库全景分析与声明式契约层构建评估》与仓库现有 **`defgo` v0.1.0 源码基线**（commits `5ee90bf..9029399`），确立 **`defgo` 的核心双支柱架构**：
> 1. **开箱即用的默认底层 100% 立足 Go 1.27 标准库（根模块严格零外部依赖）**：HTTP、SSE、WebSocket、JSON、UUID、错误处理、日志/追踪钩子与测试门禁全部由 Go 标准库驱动；
> 2. **HTTP / SSE / WS 全协议采用统一适配器模式（1:1 延续 `defjs` 的 `withHTTPHandle` / `withSSEHandle` / `withWebSocketHandle` 思想）**：默认跑在纯标准库引擎上，同时允许随时按客户端级或单次调用级无缝替换成**自研高性能引擎**（如 `fasthttp`、`gws`、自研 RFC 6455 实现）或**第三方生态库**（如 `imroc/req/v3`、`resty.dev/v3`、`coder/websocket`、`gorilla/websocket`），且业务契约代码 **一行不改**。

---

## 一、核心支柱：标准库优先默认底座 + 全协议可插拔适配器

### 1.1 Go 1.27 标准库默认底座盘点（本地 `go1.27.4` 实测确认）

在 Go 中，绝大多数普通微服务与 SDK 根本不需要引入沉重的第三方传输栈；Go 1.27 标准库已足以支撑完整的高性能零依赖默认实现：

| 领域 | Go 1.27 标准库原语 | `defgo` 默认如何实现（0 外部依赖） |
| :--- | :--- | :--- |
| **HTTP** | `net/http` (`*http.Transport`, `Protocols`, `http.RoundTripper`)、`net/http/httptest`、`net/http/httptrace`、`net/http/cookiejar` | `defgo.NewClient(...)` 默认绑定 `http.DefaultTransport`；标准 `http.RoundTripper` 本身就是 Go 生态最通用的 HTTP 适配器接口 |
| **SSE** | `net/http.Response.Body`（自动 chunked 解码与连接复用）、`iter.Seq2[Event, error]`、`bufio`/`bytes` | `github.com/defjs/defgo/sse` 已经 **100% 纯标准库**实现 WHATWG 状态机、`EventMux`、`Last-Event-ID` 与断线重连拦截器刷新 |
| **WebSocket** | `net/http.Response.Body` 在 HTTP/1.1 `101 Switching Protocols` 下原生实现 **`io.ReadWriteCloser`**、`http.Transport.Protocols.SetHTTP1(true)`、`crypto/rand`、`crypto/sha1`、`encoding/base64`、`unicode/utf8` | 利用标准库 `*http.Transport` 完成 `101` 握手升级（自动继承 TLS/代理/超时/`httptrace`）+ **~400 行纯标准库 RFC 6455 帧引擎**，将 `ws/` 收编回零外部依赖的根模块 `github.com/defjs/defgo` |
| **JSON 与数值精度** | `encoding/json/v2` (`MarshalWrite`/`UnmarshalRead`/`Options`)、`encoding/json/jsontext` (`Decoder`/`Encoder`/`Value`) | 流式零 `io.ReadAll` 解码、严格大小写与重复键拒绝、`SyntacticError` vs `SemanticError` 区分、三态 `Patch[T]`、`json:",string"` 精度保护 |
| **错误、空值与标识** | `errors.AsType[E]`、`errors.Join`、内置 **`new(expr)`**、`uuid`（Go 1.27 标准库内置） | `StatusFault[Err]` 窄化、二态可选 `*T + new("...") + omitzero`、全链路 `uuid.New()` 关联 ID |
| **观测与测试门禁** | `log/slog`、`net/http/httptrace`、`go/ast`、`go/format`、`go test -json`、`go tool cover`/`covdata` | 零依赖结构化日志与阶段耗时追踪；CI 使用纯标准 `go test -json`（禁 `t.Skip`）+ `go tool cover -func` 100% 核心覆盖率卡点 |

### 1.2 全协议统一适配器抽象矩阵（对标 `defjs` Handle 设计）

无论是想用零依赖标准库，还是在极端压测、HTTP/3 指纹伪装、自定义零拷贝内存池场景下切换到自研/第三方引擎，`defgo` 在 **HTTP、SSE、WS** 三条传输线上均提供 **客户端级（`Client` 全局配置） + 单次调用级（Call/Connect 覆写）** 两层适配器注入：

| 协议 | 核心适配器接口 | 客户端级注入 | 单次调用级注入 | 内置默认实现（0 外部依赖） | 可选独立适配器（自研或三方） |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **HTTP** | 标准 **`http.RoundTripper`**（+ `RoundTripperFunc`） | `defgo.WithTransport(rt)` / `WithTransportFunc(fn)` | `defgo.WithCallTransport(rt)` *(E1 可补齐)* | `http.DefaultTransport` (`net/http`) | `adapter/req`（`imroc/req/v3` HTTP/3、TLS 指纹）、`adapter/resty`（`resty.dev/v3`）、`defgotest`、`fasthttp` 桥接、自研 `RoundTripper` |
| **SSE** | 标准 **`http.RoundTripper`**（支持按协议独立覆写） | `sse.WithClientTransport(rt)` *(E1 基于通用扩展槽实现)*，未设时自动回落 `Client.HTTPTransport()` | `sse.WithTransport(rt)` *(E1 可补齐)* | `http.DefaultTransport` + `sse.Reader` | 同上（例如单独为长连接流关闭 HTTP/2 多路复用或挂载 `defgotest.SSEResponse`） |
| **WebSocket** | **`ws.WSDialer`** + **`ws.WSConn`** | `ws.WithClientDialer(d)` *(E2 基于通用扩展槽实现)* | `ws.WithDialer(d)`（[ws/ws.go:178](file:///Users/munmunmiao/Documents/web/defgo/ws/ws.go#L178) 已有） | **纯标准库 `net/http 101` + `ws/rfc6455.go`** *(E2)* | `adapter/ws-coder`（`coder/websocket`，需 `permessage-deflate` 时选用）、`gorilla/websocket`、`lxzan/gws`、或自研 `WSConn` 引擎 |

> [!TIP]
> **零循环依赖的客户端级适配器槽机制（E1 核心扩展设计）**
> 因为 `sse`、`ws` 是独立子包（用户可能基于它们接入独立 Go Module），根包 `defgo` 不能 `import "github.com/defjs/defgo/ws"`。
> 解决方案只需在 [client.go](file:///Users/munmunmiao/Documents/web/defgo/client.go) 新增 **10 行通用类型安全适配器槽**：
> - `defgo.WithAdapter[T any](adapter T) ClientOption` 与 `defgo.AdapterOf[T any](c *Client) (T, bool)`（底层以 `reflect.TypeFor[T]()` 为键保存在不可变 `*Client` 的私有只读 Map 中）；
> - 子包只需提供一行语义化包装：`ws.WithClientDialer(d ws.WSDialer)` 调用 `defgo.WithAdapter[ws.WSDialer](d)`；`sse.WithClientTransport(rt http.RoundTripper)` 通过定义具名适配器类型 `sse.TransportAdapter` 复用同一套机制——**零循环依赖、100% 写时复制不可变、0 外部依赖**！

### 1.3 三层正交架构图（契约层 × 韧性管道层 × 可插拔适配器层）

```mermaid
flowchart TB
    subgraph L1["顶层：纯静态端点契约层 (Endpoint Contract — 零运行时状态)"]
        C_Exp["显式 Builder: defgo.GET / sse.POST / ws.DefineWebSocket"]
        C_Tag["Struct-Tag 预编译 (E3): bind.GET / POST / SSEPost / WSConnect"]
        C_Gen["OpenAPI 生成: cmd/defgo 同包生成 *_gen.go 无状态描述符"]
    end

    subgraph L2["中层：Go 1.27 编解码、韧性与观测管道 (业务代码与底层引擎彻底隔离)"]
        Pipe["先验 Content-Type + ByteCountReader + encoding/json/v2 流式编解码"]
        Res["P2C Peak-EWMA + gRFC A50 Outlier + RetryBudget + 429 Retry-After"]
        Hooks["双层拦截器 · 401 单飞刷新 · slog/httptrace (0 依赖) · 可选 oteldefgo"]
        DI["消费入口: op.Do / client.Do / defgo.Bind 函数式 DI / client.With 写时复制"]
    end

    subgraph L3["底层：全协议可插拔适配器层 (默认纯标准库 · 随时替换为自研或三方引擎)"]
        DefStd["内置零依赖默认: net/http (HTTP & SSE) + net/http 101 RFC 6455 (WS) + defgotest"]
        OptHTTP["HTTP/SSE 适配器 (http.RoundTripper): adapter/req · adapter/resty · fasthttp/自研"]
        OptWS["WS 适配器 (ws.WSDialer / ws.WSConn): adapter/ws-coder · gorilla · gws · 自研"]
    end

    C_Exp --> Pipe
    C_Tag -->|"init 期预编译为标准 Placement 闭包"| Pipe
    C_Gen -->|"生成同一套描述符类型"| Pipe
    Pipe --> Res --> Hooks --> DI
    DI -->|"默认零三方依赖"| DefStd
    DI -.->|"WithTransport / WithClientTransport"| OptHTTP
    DI -.->|"WithClientDialer / WithDialer"| OptWS
```

---

## 二、现有 v0.1.0 代码基线与演进增量审计

### 2.1 当前已落地基线资产（`5ee90bf..9029399`）

当前仓库共有 **78 个 Go 文件**（生产代码 **10,566 行** + 测试/Fuzz/压测/示例 **9,534 行**）：

| 模块路径 | 包含包 | 外部依赖 | 实测覆盖率 / 关键验证 |
| :--- | :--- | :---: | :--- |
| `github.com/defjs/defgo`（根模块） | `defgo`, `balancer`, `middleware`, `sse`, `defgotest`, `internal/{resilience,testutil}` | **0（严格零外部依赖）** | `defgo` **92.1%** · `balancer` **98.0%** · `defgotest` **100.0%** · `resilience` **100.0%** · `middleware` **99.4%** · `sse` **92.2%**；4 个 Fuzz 目标 5s 共约 **147.5 万次执行 0 崩溃** |
| `github.com/defjs/defgo/ws` | `ws` | `coder/websocket v1.8.15` *(E2 将切换为纯标准库 RFC 6455 并并入根模块；`coder/websocket` 退居可选 `adapter/ws-coder`)* | **94.8%**（实测 `httptest` + JSON 心跳 ACK 过滤 + 故障转移 + 有界队列 `-race` 通过） |
| `github.com/defjs/defgo/oteldefgo` | `oteldefgo` | OpenTelemetry SDK `v1.47.0` | **95.6%**（双层 Span、故障转移后 `server.address` 更新、W3C 传播与脱敏） |
| `github.com/defjs/defgo/cmd/defgo` | `cmd/defgo`, `openapi`, `internal/{diag,loader,ir,scc,params,emitter,fssync}` | `pb33f/libopenapi v0.45.1`（仅开发期 CLI） | **95.7%**（`diag`/`scc` **100%**；E2E 生成 Swagger 2.0 / OAS 3.0–3.2 真机通过 `go vet` + `go test -race`） |
| `github.com/defjs/defgo/bench` | `bench`（不发布） | **0** | 3 节点混沌压测：朴素基线成功率 `73.00%`（`p95=302.56ms`）→ `defgo` **`100.00%`（`p95=680.42µs`，`1.015x` 重试放大）** |

### 2.2 基线差距与蓝图演进点（Gap Matrix）

| 维度 | 当前基线状态（精确文件与行号） | 缺口 / 改进空间 | 目标演进方案 |
| :--- | :--- | :--- | :--- |
| **1. `ws` 默认引擎回归标准库 + 客户端级适配器** | [ws/go.mod](file:///Users/munmunmiao/Documents/web/defgo/ws/go.mod) 强制绑定 `coder/websocket`；[ws/ws.go:178](file:///Users/munmunmiao/Documents/web/defgo/ws/ws.go#L178) 仅支持每次连接 `ws.WithDialer`，不支持 `*defgo.Client` 级默认 `WSDialer` 注入 | 默认使用 WS 仍必须拖入第三方模块，且无法像 `defgo.WithTransport` 一样在 `NewClient(...)` 层统一装配 WS 适配器 | **E2**：内置纯标准库 `ws/rfc6455.go`（`net/http 101` + RFC 6455）并删除 `ws/go.mod` 并入零依赖根模块；新增 `ws.WithClientDialer(...)`；原 `coder/websocket` 封装可移入可选独立模块 **`adapter/ws-coder`** |
| **2. 泛型契约编译器防膨胀伪字段** | [http.go:52-59](file:///Users/munmunmiao/Documents/web/defgo/http.go#L52-L59)、[sse/sse.go:138-149](file:///Users/munmunmiao/Documents/web/defgo/sse/sse.go#L138-L149)、[ws/ws.go:122-130](file:///Users/munmunmiao/Documents/web/defgo/ws/ws.go#L122-L130) | 缺乏最前端零字节伪字段：`Out`/`Err` 未出现在字段中，大型注册表存在编译器生成巨型 `type:.eq.` 与类型误转隐患 | **E1**：在 6 个泛型契约结构体最前端注入 `_ [0]func()`、`_ [0]*In`、`_ [0]*Out`、`_ [0]*Err`、`_ struct{}` |
| **3. 通用适配器槽 + `With` 派生 + `Bind` DI** | [client.go:112-139](file:///Users/munmunmiao/Documents/web/defgo/client.go#L112-L139) 仅有 `NewClient` | 缺少跨包零循环依赖的通用适配器槽（`WithAdapter[T]`/`AdapterOf[T]`）；缺少写时复制 `client.With(...)`；缺少 `dn-ioc` 风格纯函数绑定 `defgo.Bind` | **E1**：在 [client.go](file:///Users/munmunmiao/Documents/web/defgo/client.go) 新增 `WithAdapter[T]`、`AdapterOf[T]`、`(*Client).With(...)` 与 `Bind`/`Bind0`/`BindMeta`；在 `sse` 新增 `WithClientTransport`；在 `http`/`sse` 支持单次调用级 `WithCallTransport` |
| **4. Go 1.27 `errors.AsType` 与 `slog`/`httptrace`** | [fault.go:154-164](file:///Users/munmunmiao/Documents/web/defgo/fault.go#L154-L164) 使用旧式 `errors.As`；缺少零依赖结构化观测选项 | 未直接采用标准库 `errors.AsType`；仅使用日志与耗时诊断时缺少纯标准库 `log/slog` + `httptrace` 开箱选项 | **E1**：升级 `errors.AsType`；增加零依赖 `SlogOperation` + `httptrace` 阶段追踪中间件 |
| **5. 路径占位符双语法 `{id}` / `:id`** | [url.go:48-79](file:///Users/munmunmiao/Documents/web/defgo/url.go#L48-L79) 仅识别 `:param` | Go 1.22+ `net/http.ServeMux` 与 OpenAPI 标准路径统一使用 `{id}` 语法 | **E1**：扩展 `CompilePathTemplate` 同时支持 `{id}` 与 `:id` |
| **6. 可 Seek / `GetBody` 流式重试安全** | [http.go:365-370](file:///Users/munmunmiao/Documents/web/defgo/http.go#L365-L370) `StreamBody` 硬编码 `replayable = false` | 未探测 `io.Seeker`/`GetBody`，对不可重放流也缺少明确哨兵错误区分 | **E1**：支持 `StreamBody.GetBody` 与自动 `io.Seeker` 探测回退；显式触发不可回放重试时返回 `ErrStreamNotSeekable` |
| **7. 零代码生成 Struct-Tag 契约（`bind`）** | 目前手写必须写显式 `Builder` 闭包 | 手写高频端点的团队希望用 `path`/`query`/`header`/`cookie`/`Body` 标签声明契约并在启动期验证闭合 | **E3**：新增零依赖 `github.com/defjs/defgo/bind`，启动期一次反射校验并预编译字段偏移，输出标准 `Builder` 闭包 |
| **8. 可选隔离第三方传输适配器** | 当前仅暴露裸接口，尚未提供主流库的官方桥接包 | 需要 `imroc/req/v3`（HTTP/3、TLS 指纹）、`resty.dev/v3`（既有策略复用）或 `coder/websocket`（`permessage-deflate`）的团队仍需自己手写 ~30 行桥接 | **E3（独立子模块，严格按需引入）**：提供轻量 `adapter/req`、`adapter/resty`、`adapter/ws-coder`（与自研引擎同样实现标准 `http.RoundTripper` / `ws.WSDialer`） |
| **9. 反向导出与纯标准库 100% CI 门禁** | `cmd/defgo` 目前单向生成；CI 尚未拦截 `t.Skip` 与覆盖率下限 | 需打通 `Go -> OpenAPI 3.1 -> defjs` 双向闭环，并用零三方工具锁定核心包 100% 覆盖率 | **E4 + E5**：`openapiexport`（0 依赖）+ `cmd/defgo openapi export`；CI 增加 `go test -json` `NoSkip` 与 `go tool cover -func` 100% 门禁 |

---

## 三、Go 1.27 核心设计规范与四大底层陷阱防护

### 3.1 默认纯标准库 + 适配器无缝切换示范

```go
package main

import (
	"context"
	"errors"
	"net/http"

	"github.com/defjs/defgo"
	"github.com/defjs/defgo/bind"
	"github.com/defjs/defgo/sse"
	"github.com/defjs/defgo/ws"
	// 可选适配器模块，按需引入，绝不进入根模块依赖：
	// reqadapter "github.com/defjs/defgo/adapter/req"
	// wscoder "github.com/defjs/defgo/adapter/ws-coder"
)

type GetOrderInput struct {
	ID     string `path:"id"`
	Detail bool   `query:"detail,omitzero"`
}

var (
	GetOrder  = bind.GET[GetOrderInput, Order, APIError]("orders.get", "/v1/orders/{id}")
	Feed      = sse.POST("orders.feed", sse.BodySpec[FeedIn, FeedEv, APIError]{Path: "/v1/feed", Events: feedMux})
	OrderBook = ws.DefineWebSocket("orders.book", ws.Spec[BookIn, BookTick, BookCmd]{Path: "/v1/book"})
)

func Run(ctx context.Context) error {
	// 1. 默认：100% Go 1.27 标准库（HTTP + SSE + 纯标准库 RFC 6455 WS），0 外部依赖
	stdClient := defgo.NewClient(defgo.WithEndpoint("https://api.example.com"))

	// 2. 适配器无缝切换：无论是第三方（req/resty/coder）还是你自研的 RoundTripper / WSDialer，业务契约代码零修改
	customClient := stdClient.With(
		defgo.WithTransport(myFastHTTPOrReqRoundTripper), // 替换 HTTP 底层
		sse.WithClientTransport(mySSETransport),          // 单独替换 SSE 底层
		ws.WithClientDialer(myCustomOrCoderWSDialer),     // 替换 WS 底层（如 gorilla / gws / coder / 自研引擎）
	)

	// Go 1.27 具体类型泛型方法 + errors.AsType + 函数式 Bind
	order, err := customClient.Do(ctx, GetOrder, GetOrderInput{ID: "42", Detail: true})
	if err != nil {
		if apiErr, ok := errors.AsType[*defgo.StatusFault[APIError]](err); ok {
			_ = apiErr.Data
		}
		return err
	}
	_ = order

	// 函数即依赖：单测传入一行匿名函数即可，彻底避开 Go 1.27 泛型方法无法实现 interface 的限制
	fetchOrder := defgo.Bind(customClient, GetOrder)
	_, err = fetchOrder(ctx, GetOrderInput{ID: "42"})
	return err
}
```

### 3.2 四大 Go 1.27 底层陷阱硬性防护规范

1. **陷阱一（泛型方法无法满足 `interface`）**：绝不设计 `type Caller interface { Do[In, Out, Err](...) }`；领域层通过 `defgo.Bind(client, op)` 依赖一等函数类型，集成层通过标准非泛型 `http.RoundTripper` / `ws.WSDialer` 做适配器拦截与录制回放。
2. **陷阱二（路径模板失配）**：`bind` 子包在包初始化/声明期执行一次反射，强制校验 `{id}`/`:id` 与 `path:"id"` 双向闭合，并提供 `Must*`（启动 `panic`）与 `Try*`（返回 `error`）双构造器；请求热路径仅用预编译字段索引路径读取。
3. **陷阱三（并发竞态 CVE-2026-21697 & 巨型表 `type:.eq.` 编译膨胀）**：`*Client` 所有衍生（`With`）必须严格写时复制；所有 6 个泛型操作结构体最前端放置 `_ [0]func()`、`_ [0]*In`、`_ [0]*Out`、`_ [0]*Err`、`_ struct{}` 零字节伪字段，零内存开销阻断 `type:.eq.` 生成与跨类型误转。
4. **陷阱四（连接池排空、不可 Seek 流重试与 JSON 精度）**：常规响应强制先验 `Content-Type` 与有界 `DrainAndClose`；`iter.Seq2` 内部 `defer Close()` 杜绝句柄泄漏；`StreamBody` 自动检测 `io.Seeker` / `GetBody` 并在不可重放时返回显式受控错误；`WithJSONOptions` 透传 `json/v2` 选项守护大数精度。

### 3.3 修正后的七条“零重复设计”红线

1. **绝不造运行时 Schema DSL**（`defgo.Object`/`String`）。
2. **绝不新增 `defgo/concurrent` 包**（交还 `sync.WaitGroup` / 应用侧 `errgroup`）。
3. **绝不造二态 `Opt[T]` 或 `DiscriminatedRegistry`**（全面使用 Go 1.27 `new(expr)` + `*T` + `omitzero`、三态 `Patch[T]` 与 `json/v2` `UnmarshalerFrom`）。
4. **绝不引入 `encoding/json` v1 或默认 `io.ReadAll` 全量缓冲**。
5. **绝不使用 `json:",format:..."` 结构体标签**。
6. **全协议传输适配器必须严格标准化并保持依赖隔离**：HTTP/SSE 统一契约为标准库 **`http.RoundTripper`**，WS 统一契约为 **`ws.WSDialer` / `ws.WSConn`**；默认实现全部使用 Go 1.27 标准库，任何第三方传输库适配器（如 `adapter/req`、`adapter/resty`、`adapter/ws-coder`）必须以独立 `go.mod` 隔离，**严禁污染根模块**。
7. **根模块 `github.com/defjs/defgo/go.mod`（涵括 `defgo`、`balancer`、`middleware`、`sse`、`ws`、`bind`、`defgotest`、`openapiexport`）永远保持严格 0 外部 `require` 依赖**。

---

## 四、模块拓扑与全栈闭环

### 4.1 仓库目录布局（标准库零依赖内核 + 独立按需模块）

```text
github.com/defjs/defgo/                # Go 1.27 工作区根路径
├── go.work                            # 联合管理所有子模块
├── go.mod                             # [根模块 · 0 外部依赖] 覆盖全部核心与默认协议引擎
│   ├── fault.go / types.go / url.go   # 15 类 FaultCode(errors.AsType)、Patch[T]、{id}/:id、StreamBody Seek/GetBody
│   ├── client.go / http.go / interceptors.go # 不可变 *Client(With/Bind/WithAdapter)、0 字节伪字段、json/v2、slog/httptrace
│   ├── balancer/                      # PickFirst, 原子 RR, Peak-EWMA P2C, gRFC A50 Outlier, [10]bucket Budget
│   ├── middleware/                    # BasicAuth, FIFO Bulkhead, IdempotencyKey, 单飞 401 刷新, SlogOperation
│   ├── sse/                           # 纯标准库 WHATWG SSE 解析、EventMux.OnJSON、iter.Seq2、重连刷新
│   ├── ws/                            # [E2 并入根模块] 纯标准库 net/http 101 + RFC 6455 默认引擎 + WSDialer 扩展点
│   ├── bind/                          # [E3 新增] Init 期双向验证 + 预编译零反射 Struct-Tag 契约
│   ├── defgotest/                     # 纯标准库 RoundTripper/SSE/WS 离线测试桩
│   └── openapiexport/                 # [E4 新增] 纯标准库 reflect + json/v2 导出 OpenAPI 3.1 JSON
├── adapter/                           # [E3 新增 · 可选独立 go.mod 隔离区，默认零需引入]
│   ├── ws-coder/                      # 独立 go.mod: github.com/coder/websocket 适配器
│   ├── req/                           # 独立 go.mod: github.com/imroc/req/v3 HTTP/3 & TLS 指纹适配器
│   └── resty/                         # 独立 go.mod: resty.dev/v3 适配器
├── oteldefgo/                         # [独立 go.mod] OpenTelemetry 双层 Span、指标与脱敏
├── cmd/defgo/                         # [独立 go.mod · 开发期 CLI] libopenapi 解析 OAS 2.0-3.2 + export 桥接
├── bench/                             # [内部压测] 混沌故障压测与吞吐基准（不发布）
└── .github/workflows/ci.yml           # 纯标准库门禁：0 依赖 + 红线 + go test -json NoSkip + 核心 100% 覆盖率
```

### 4.2 零循环依赖拓扑图（DAG）

```mermaid
flowchart LR
    subgraph RootMod["根模块 github.com/defjs/defgo (go 1.27 · 0 外部依赖)"]
        Bal["balancer"]
        Res["internal/resilience"]
        Core["defgo (root + WithAdapter)"]
        MW["middleware"]
        SSE["sse (stdlib net/http)"]
        WS["ws (E2 并入: stdlib 101 + RFC 6455 + WSDialer)"]
        BindPkg["bind (E3)"]
        TestKit["defgotest"]
        ExpPkg["openapiexport (E4)"]

        Res --> Bal
        Core --> Bal
        Core --> Res
        MW --> Core
        SSE --> Core
        SSE --> Bal
        SSE --> Res
        WS --> Core
        WS --> Bal
        BindPkg --> Core
        BindPkg --> SSE
        BindPkg --> WS
        TestKit --> Core
        ExpPkg --> Core
        ExpPkg --> BindPkg
        ExpPkg --> SSE
        ExpPkg --> WS
    end

    subgraph OptMods["可选隔离扩展模块 (各自独立 go.mod · 互不干扰)"]
        AdpWS["adapter/ws-coder (coder/websocket -> ws.WSDialer)"]
        AdpReq["adapter/req (imroc/req/v3 -> http.RoundTripper)"]
        AdpResty["adapter/resty (resty.dev/v3 -> http.RoundTripper)"]
        OTel["oteldefgo (OTel SDK)"]
        CLI["cmd/defgo (开发期 libopenapi)"]
        Bench["bench (内部压测)"]

        AdpWS --> WS
        AdpReq --> Core
        AdpResty --> Core
        OTel --> Core
        CLI --> ExpPkg
        Bench --> Core
        Bench --> BindPkg
    end
```

---

## 五、分阶段演进路线图与验收门禁（E1 → E6）

### 5.1 演进依赖流图

```mermaid
flowchart TD
    E1["E1: 内核加固 (0字节伪字段 · errors.AsType · With/Bind · WithAdapter · 花括号路径 · Seek流 · slog)"]
    E2["E2: ws 纯标准库 RFC 6455 重写并入根模块 (删 ws/go.mod · ws.WithClientDialer · FuzzWSFrame)"]
    E3A["E3a: bind 子包 (0依赖 · Init期路由闭合校验 + 预编译 Struct-Tag)"]
    E3B["E3b: 可选隔离适配器 (adapter/ws-coder · adapter/req · adapter/resty)"]
    E4["E4: openapiexport (0依赖) + cmd/defgo openapi export -> defjs 跨端闭环"]
    E5["E5: 纯标准库 CI 门禁 (核心全包 100% 覆盖率 + go test -json NoSkip)"]
    E6["E6: v0.2.0 文档、示例与多模块协同发版"]

    E1 --> E2
    E1 --> E3A
    E1 --> E3B
    E2 --> E3B
    E2 --> E4
    E3A --> E4
    E2 --> E5
    E3A --> E5
    E3B --> E5
    E4 --> E5
    E5 --> E6
```

### 5.2 阶段交付清单与量化验收门禁

| 阶段 | 交付内容与涉及文件 | 预估规模 | 可并行性 | 硬性验收门禁（Definition of Done） |
| :--- | :--- | :---: | :---: | :--- |
| **E1 · 内核与适配器底座加固** | • [http.go](file:///Users/munmunmiao/Documents/web/defgo/http.go)、[sse/sse.go](file:///Users/munmunmiao/Documents/web/defgo/sse/sse.go)、[ws/ws.go](file:///Users/munmunmiao/Documents/web/defgo/ws/ws.go) 前置 0 字节伪字段<br>• [fault.go](file:///Users/munmunmiao/Documents/web/defgo/fault.go) 升级 `errors.AsType`<br>• [client.go](file:///Users/munmunmiao/Documents/web/defgo/client.go) 新增 `(*Client).With`、`defgo.Bind`/`Bind0`/`BindMeta`、`defgo.WithAdapter[T]`/`AdapterOf[T]`；`http`/`sse` 补齐 `sse.WithClientTransport` 与 `WithCallTransport`<br>• [url.go](file:///Users/munmunmiao/Documents/web/defgo/url.go) 兼容 `{id}` 与 `:id`<br>• [types.go](file:///Users/munmunmiao/Documents/web/defgo/types.go)/[http.go](file:///Users/munmunmiao/Documents/web/defgo/http.go) `StreamBody.GetBody`/`io.Seeker` 重试安全<br>• `middleware/` 新增零依赖 `SlogOperation` + `httptrace` 钩子 | ~550 LOC | 起点基石（解锁 E2/E3） | 1. 200 端点泛型注册表编译回归：无 `type:.eq.` 体积膨胀；<br>2. 高并发 `-race` 下验证 `client.With(...)` 与 `WithAdapter[T]` 零数据竞争；<br>3. `{id}` 与 `:id` 全量穿越向量测试通过；<br>4. `GOWORK=off go list -m all` 仍仅输出 `github.com/defjs/defgo`。 |
| **E2 · `ws` 纯标准库 RFC 6455 并入根模块** | • 新增 `ws/rfc6455.go`（`net/http` `101` `io.ReadWriteCloser` + 完整 RFC 6455 客户端帧引擎）与 `ws/fuzz_test.go` (`FuzzWSFrame`)<br>• 新增 `ws.WithClientDialer(...)`（基于 `defgo.WithAdapter[WSDialer]`），保持 `ws.WithDialer` 与 `WSDialer`/`WSConn` 契约完全向后兼容<br>• **删除 `ws/go.mod` 与 `ws/go.sum`**，将 `ws` 正式收编回零依赖根模块（更新 [go.work](file:///Users/munmunmiao/Documents/web/defgo/go.work)） | ~550 LOC | E1 后与 E3a 并行 | 1. **在根目录 `GOWORK=off go list -m all ./ws/...` 输出严格为 `github.com/defjs/defgo`（默认 WS 彻底零外部依赖）**；<br>2. 对真实 `httptest.Server` 验证客户端握手掩码、大/分片帧、Ping-Pong、非法服务器掩码/RSV 拒收、Close 状态码校验、心跳超时 P2C 切换与 `-race`；<br>3. `FuzzWSFrame` `-fuzztime=10s` 零崩溃。 |
| **E3a · `bind` 预编译 Struct-Tag 契约** | • 新增零依赖 `bind/{bind.go,compiler.go,sse.go,ws.go,bind_test.go}`<br>• 支持 `path`/`query`/`header`/`cookie` 与 `Body`/`RawBody`<br>• 启动期 `{id}`/`:id` ↔ `path:"id"` 双向闭合校验 + `Must*`/`Try*` | ~750 LOC | 与 E2、E3b 并行 | 1. 缺失、多余或未导出 `path` 标签在 `Try*` 返回错误、`Must*` 启动即 `panic`；<br>2. Benchmark 验证热路径无标签解析反射开销；<br>3. `bind` 语句覆盖率 **100.0%**，根模块 **0 外部依赖**。 |
| **E3b · 可选隔离第三方适配器** | • 新增独立模块 `adapter/ws-coder`（保留 `coder/websocket` 作为 `ws.WSDialer` 可选适配器）<br>• 新增独立模块 `adapter/req`（`imroc/req/v3` → `http.RoundTripper`）与 `adapter/resty`（`resty.dev/v3` → `http.RoundTripper`） | ~650 LOC | 依赖 E1 / E2（可随时分拆推进） | 1. 同一套 `GetOrder`、`sse.POST`、`ws.DefineWebSocket` 契约零修改即可分别在 stdlib 与各 `adapter/*` 间切换跑通 `-race` 集成测试；<br>2. 根目录 `GOWORK=off go list -m all` 严格不含任何第三方库。 |
| **E4 · `openapiexport` 与跨端闭环** | • 新增零依赖 `openapiexport/{export.go,schema.go,export_test.go}`（标准库 `reflect` + `json/v2` 输出 OpenAPI 3.1 JSON）<br>• 扩展 [cmd/defgo](file:///Users/munmunmiao/Documents/web/defgo/cmd/defgo/main.go) 新增 `defgo openapi export` | ~850 LOC | 依赖 E2 + E3a | 1. 导出 OpenAPI 3.1 规范经 `pb33f/libopenapi` 校验 **0 错误**；<br>2. `Go bind 契约 -> openapi export -> cmd/defgo openapi generate` 回环编测通过。 |
| **E5 · 纯标准库 `NoSkip` 与 100% 门禁** | • 补齐 `defgo` / `balancer` / `middleware` / `sse` / `ws` / `bind` / `openapiexport` / `oteldefgo` 剩余未覆盖边界（全部推至 **100.0%**）<br>• 升级 [.github/workflows/ci.yml](file:///Users/munmunmiao/Documents/web/defgo/.github/workflows/ci.yml)：`go test -json` 禁 `"Action":"skip"` + `go tool cover -func` 强制核心全包 **100.0%** + CLI/FS **>= 90.0%** | ~450 LOC | 汇聚阶段 | 1. 注入 `t.Skip()` 或遗漏任意核心语句时 CI 精确拦截失败；<br>2. 全工作区所有模块 `-race` 与红线扫描全绿。 |
| **E6 · `v0.2.0` 文档与协同发版** | • 更新 [README.md](file:///Users/munmunmiao/Documents/web/defgo/README.md) 与各类适配器/标准库 `Example*` 文档<br>• 发布协调 Tag（核心 `v0.2.0` + 可选 `oteldefgo/v0.2.0`、`cmd/defgo/v0.2.0`、`adapter/*/v0.2.0`） | ~300 LOC | 最终收口 | `pkg.go.dev` 文档示例独立可编译运行，默认 0 依赖覆盖 HTTP + SSE + WS 全链路。 |

---

## 六、工程选型边界与适配器使用指南

| 业务与工程场景 | 推荐组合 | 说明 |
| :--- | :--- | :--- |
| **几行脚本或极简单体 HTTP 调用** | `goforj/httpx` 或 `earthboundkid/requests` | 无需建立独立契约包，即席调用链路最短 |
| **普通 DDD 微服务 / AI 流式网关 / 多节点长连 SDK（追求极简零三方依赖）** | **`defgo` 核心零依赖栈**（`defgo` + `bind` + `sse` + 纯标准库 `ws`） | 默认 100% 标准库运行，零供应链膨胀风险，天然具备 P2C/Outlier/RetryBudget 与静态契约约束 |
| **极致吞吐定制 / 需要 HTTP/3、TLS 指纹或复用既有 `req`/`resty`/`coder` 引擎** | **`defgo` 契约 + 注入对应 `RoundTripper` / `WSDialer` 适配器**（内置 `adapter/*` 或自研实现） | 顶层业务契约与测试桩保持 100% 一致，仅在 `NewClient(...)` 初始化入口替换一行适配器 |
| **Go 后端与 TypeScript (`defjs`) 前后端同构协同** | **`defgo`（`bind`） + `cmd/defgo` + `@defjs/cli`** | 通过 `openapiexport` 与 `openapi generate` 打通 Go 与 TS 的单一契约事实来源 |
