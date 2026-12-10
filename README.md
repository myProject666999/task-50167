# cborstream — 分段无关的增量 CBOR 事件解码器

网关按网络块转发推理响应时，CBOR（RFC 8949）的一个不定长数组头与结束标记
落在两个块里，会让后续嵌套层级全部错位、整条连接串位。`cborstream` 提供一个
**逐字节到达、与分包方式无关**的 CBOR 流式事件解码器：一个 `Parser` 对应一条
连接，`Feed(chunk, emit)` 接收任意大小（1 字节～数 MiB）的字节批，同步交出
事件；把同一段字节按任意方式切分，事件序列、数值与错误偏移都与一次收齐后解码
完全一致。纯 Go 标准库实现，无第三方依赖，不启动 goroutine、没有包级可变状态。

- 完整覆盖 RFC 8949 八种主类型；接受 RFC 8742 CBOR 序列（多个数据项首尾相连）。
- 信息不丢失：float16/float32/float64 同时给出**宽度和原始位型**（含全部 NaN
  位型、±0、次正规）；64 位整数两端（`uint64` 最大值与 `-2^64`）完整保留；
  tag 2/3 大整数可用 `Bignum` 取任意精度；非最短编码整数照常接受。
- 事件模型：整数、浮点、字节串/文本串、数组/字典的开始与结束、标签、布尔、
  空值、未定义、其他 simple 值，各为事件；不定长串的每个确定小段各为一个
  `Bytes`/`Text` 事件，另带 `BytesBegin/End`、`TextBegin/End` 结构事件。
- 文本严格校验 UTF-8，汉字被块边界切开也能正确拼回；不定长文本的每一小段
  独立校验。非法 UTF-8 明确报错并指向该文本项首字节。
- 嵌套深度超过 512 层返回带原因的 `*Error`，不崩溃。
- 不按声明长度分配：声称 2^60 长度而只到几个字节时，当前串的常驻内存随**已收到
  字节**约 1.2 倍 + 96 KiB 上限内增长；1 亿元素数组的解码器额外常驻约 33 字节。
- 错误一律带从 0 起算的字节偏移，指向出错数据项的首字节；流中途断开时指向
  最外层未完成数据项的首字节。错误封闭在单个 `Parser` 内，其他连接不受影响。
- 性能（12 核 Xeon Platinum、与约 29 个并行任务共享的本机、`GOMAXPROCS=1`、
  0 次分配/事件）：f64 浮点数组最佳约 **485 MB/s**（规格门槛 400）；字典+短串
  密集在安静窗口约 **184 MB/s**（门槛 180，共享负载下有波动）；单事件交出
  p99 约 **0.1 µs**（门槛 20 µs）；1 亿元素数组首元素事件约 **0.6–1.1 µs**
  （门槛 50 µs），1 亿元素约 2.6 s 流过、`Parser.ResidentBytes()=33 B`
  （门槛 2 MiB）；1000 连接 + 1 个慢消费者时其余连接延迟比约 **0.7–1.1**
  （门槛 1.5）。

## 快速开始

模块名 `cborstream`，包名 `cbor`（仓库即模块根，`go test ./...` 直接可用）：

```go
import "cborstream"

p := cbor.New() // 每条连接一个；可加 cbor.WithBaseOffset(n) 锚定绝对偏移

err := p.Feed(readBuf[:n], func(ev cbor.Event) error {
    switch ev.Kind {
    case cbor.KindUint:
        fmt.Println("uint", ev.Uint)            // 主类型 0
    case cbor.KindNegInt:
        v, ok := ev.Int64()                     // -1-ev.Uint；-2^64 时 ok=false
        _ = v
    case cbor.KindFloat:
        fmt.Printf("float%d bits=%#x value=%v\n", ev.Width, ev.Bits, ev.Float64())
    case cbor.KindText:                         // ev.Data 仅在回调期间有效
        fmt.Println(string(ev.Data))
    case cbor.KindArrayBegin:
        fmt.Println("array", ev.Length, "indef", ev.Indef)
    case cbor.KindMapBegin:
        fmt.Println("map pairs", ev.Length)
    case cbor.KindTag:
        fmt.Println("tag", ev.Tag)
    }
    return nil
})
if err != nil {
    var ce *cbor.Error
    if errors.As(err, &ce) {
        log.Printf("cbor %s at offset %d: %v", ce.Kind, ce.Offset, err)
    }
    return // 该连接应关闭；Parser 已进入终态
}
// 连接正常结束（读到 EOF）时：
if err := p.End(); err != nil { /* KindTruncated：ce.Offset 为最外层未完成项首字节 */ }
```

回调里的 `Event.Data` 是借用内存（指向本次输入块或内部累积缓冲），仅在回调
期间有效；需要保留就 `append([]byte(nil), ev.Data...)`。`cbor.Collect(data)`
与 `cbor.CollectChunks(data, size)` 返回拥有副本的事件切片，适合测试与小响应。

经典 `io.Reader` 拉取式循环用 `cbor.NewDecoder(r)`：

```go
d := cbor.NewDecoder(conn) // 内部 64 KiB 读缓冲，事件 Data 已复制为自有
for {
    ev, err := d.Next()
    if errors.Is(err, io.EOF) { break }          // 干净的序列边界
    if err != nil { /* *cbor.Error 带偏移 */ }
    _ = ev
}
```

## 事件模型

| `Kind` | 主类型 | 关键字段 |
| --- | --- | --- |
| `KindUint` | 0 无符号整数 | `Uint uint64`（全部 8 种编码宽度都归一） |
| `KindNegInt` | 1 负整数 | `Uint` 为幅值 n，值 = `-1-n`；`Int64()` 在可容纳时返回 |
| `KindBytes` | 2 确定长字节串 | `Data []byte`（完整内容，回调期有效） |
| `KindText` | 3 确定长文本串 | `Data []byte`，保证合法 UTF-8 |
| `KindArrayBegin` / `KindArrayEnd` | 4 数组 | `Length`（元素数）、`Indef`（`0x9f…0xff`） |
| `KindMapBegin` / `KindMapEnd` | 5 字典 | `Length`（键值对数）、`Indef` |
| `KindTag` | 6 标签 | `Tag uint64`；随后是被标签项的事件 |
| `KindBool` | 7 simple 20/21（含 `f8 14/15` 非最短） | `Bool` |
| `KindNull` / `KindUndefined` | 7 simple 22/23 | — |
| `KindSimple` | 7 其他 simple（0–19 直编码、`f8 xx`） | `Simple uint8` 原始值 |
| `KindFloat` | 7 浮点 25/26/27 | `Width`（16/32/64）、`Bits` 原始位型；`Float64()` 精确转换 |
| `KindBytesBegin/End` | 2 不定长字节串 `0x5f…0xff` | 中间的确定小段各发一个 `KindBytes` |
| `KindTextBegin/End` | 3 不定长文本串 `0x7f…0xff` | 中间的确定小段各发一个 `KindText`，逐段校验 UTF-8 |

`Event.Offset` 是产生该事件的数据项**首字节**在连接字节流中的绝对偏移
（从 `WithBaseOffset` 锚点起算，默认 0）。确定长容器在计数耗尽时合成的
End 事件偏移取容器头；break 闭合的 End 偏移取 `0xff` 字节。

大整数：`cbor.Bignum(tag, content)` 把 tag 2（正）/3（负，值 `-1-n`）的
字节串内容转成 `*big.Int`，不做 64 位截断。半精度转换 `cbor.HalfToFloat64Bits`
对次正规、±0、无穷和 NaN 载荷都精确。

## 错误与偏移

所有协议错误都是 `*cbor.Error`，可用 `errors.As` 取出 `Kind` 与 `Offset`，
用 `errors.Is(err, cbor.ErrXxx)` 判类别：

| `ErrorKind` | 触发条件 | `Offset` 指向 |
| --- | --- | --- |
| `KindReservedEncoding` | ai=28/29/30（`fc/fd/fe`）；主类型 0/1/6 使用 ai=31（`1f/3f/df`） | 该保留编码的首字节 |
| `KindBadBreak` | `0xff` 出现在顶层、确定长数组/字典内，或闭合后多余的 break | 出错的 `0xff` 首字节 |
| `KindIndefChunkType` | 不定长字节串里混入非确定长字节串（数字/数组/字典/标签/嵌套不定串）；不定长文本同理 | 非法小段的首字节 |
| `KindInvalidUTF8` | 确定文本或不定长文本的某小段不是合法 UTF-8 | 该文本项（段）头首字节 |
| `KindDepthExceeded` | 数组/字典/不定长串嵌套将达到第 513 层 | 第 513 层容器头首字节，`Detail` 说明上限 |
| `KindTruncated` | `End()`/`Decoder` 遇 EOF 时仍有未完成项 | **最外层**未完成项首字节 |

出错后 `Parser` 进入终态，后续 `Feed`/`End` 持续返回同一错误；调用方应关闭
该连接。每个 `Parser` 实例不共享任何可变状态，所以一条连接出错或其调用方
读得很慢，都不会影响同进程其他连接（见 `TestThousandConnectionsOwnState`、
`TestSlowConsumerIsolation` 与验收第 7 节：1000 连接中 1 个慢消费者时，其余
连接每连接 p99 延迟中位数比值约 0.7–1.1）。

## 设计要点

- **单一状态机 + 两级路径**：`loop` 是热循环，完整头部在当前块内时标量/短串
  直接拍平解码、直接回调、内联计数（`tally` 可内联，热路径 0 分配）；只有
  头部或串内容跨块时才把至多 9 字节头部存入固定 `[9]byte`、把串内容增量写入
  约 1.2× 增长的累积缓冲，下一块经 `resumeHead/resumeContent` 接续。
- **偏移与分包无关**：维护已喂字节计数，块内位置换算绝对偏移；跨块接续不
  改变任何偏移。
- **内存边界**：绝不按头部声明长度分配；串缓冲只随实际收到的字节增长
  （`appendGrow` 约 1.2 倍几何增长，摊还拷贝），串交付后即释放。
  `Parser.ResidentBytes()` 暴露解码器自有驻留（栈后备数组 + 串缓冲容量 + 头部），
  验收用它逐条断言 `resident ≤ received*1.2 + 96KiB`，并断言 1 亿元素数组
  `ResidentBytes() ≤ 2MiB`（实测 33 B）。
- **深度边界**：栈深度即嵌套层数，入栈前检查 `MaxDepth=512`，超限在发出
  Begin 事件之前报错。
- **背压模型**：回调在 `Feed` 内同步执行；慢调用方阻塞的是它自己那条连接的
  读循环（TCP 背压），不持有任何跨连接锁。网关推荐每连接一个 goroutine
  驱动 `Parser.Feed`，事件投递到该连接自己的 channel/队列。
- **零拷贝约定**：大块内完整的串内容以视图交给回调；跨块拼装的内容位于
  Parser 缓冲。需要长期持有请复制；`Decoder`/`Collect` 一律返回副本。

## 测试与验收

```bash
make test          # go test -count=1 ./...   （34 个顶层测试 + 示例）
make race          # -race 全量（含 1000 连接与慢消费者）
make bench         # -cpu=1 -benchmem，f64 数组 / f16 / 短串字典 / 逐字节块
make fuzz          # 60s 模糊：任意字节下“整解 vs 逐字节解”结果（错误类/偏移/事件）一致
make verify        # cmd/cborverify：规格全部硬性门槛的端到端验收
make verify-quick  # 小体量快速验收
# 整机被其他任务占满、吞吐测量受调度噪声影响时，可跳过两条吞吐门
# （延迟/内存/并发/正确性门仍运行）：
go run ./cmd/cborverify -skip-perf
```

测试覆盖：

- 全部主类型与边界值（0/23/24/255/65535/2^32/2^64、-1/-2^64、所有 simple、
  f16/f32/f64 特殊位型与 NaN 载荷、tag 2/3 与 >64 位大整数）；
- 每个汉字/Emoji 在**每个**字节切分点下结果一致；随机语料 120 种子 ×
  多种固定/随机切分与整解逐事件 `DeepEqual`（含偏移、原始位型、内容）；
- 事故回归：两条推理响应在同一 `Parser` 上以随机病态分块连续解码，与
  `Collect(A+B)` 完全一致；
- 错误偏移表、截断外层级偏移、512/513 深度、错误粘性、回调错误终止、
  拉取适配器的队列排空与 EOF/读错误透传；
- 并发：64 个 Parser 并发解同一语料（race）、1000 连接各自计数与偏移归属、
  256 连接 + 1 慢消费者隔离。

独立差分对照在嵌套模块 `test/oracle`（依赖 `github.com/fxamacker/cbor/v2`，
不属于主模块、不影响 `go test ./...` 的纯标准库性质）：

```bash
cd test/oracle && go mod tidy && go run .
# oraclecheck: 300 corpus streams, 0 mismatches; fxamacker rejected 9/9 malformed vectors
# ORACLE OK: cborstream agrees with fxamacker/cbor on all generated streams
```

它用自带编码器生成 300 条覆盖全部类型/非最短编码/不定长形式的 CBOR 序列，
把本解码器整解与逐字节解重建的事件树，和 fxamacker 的解码树做规范化逐值
比较；9 个非法向量两方都拒绝。

`cmd/cborverify` 是可重复的规格验收：正确性/分包不变性、18 项错误偏移、
UTF-8 切分、2^60 长度内存信封、单核吞吐门槛（400/180 MB/s，多轮最佳，
共享主机噪声大时追加采样轮）、p99 延迟（20 µs）、1 亿元素数组首事件延迟
（50 µs）与 2 MiB 内存、1000 连接慢消费者 1.5× 比值；任一门槛失败退出码非 0。

## 仓库结构

```
go.mod                 module cborstream（纯标准库，go 1.23）
event.go               Event/Kind、Float64、半精度位转换、Int64
errors.go              ErrorKind、哨兵错误、*Error（Offset）
parser.go              增量状态机 Parser、热循环、栈/深度/内存策略
reader.go              io.Reader 拉取式 Decoder、Collect/CollectChunks
bignum.go              tag 2/3 任意精度大整数
utf8.go                ASCII 快路径 + unicode/utf8 严格校验
*_test.go              单元/分块/错误/并发/基准/示例/模糊测试
internal/cborgen/      测试与验收共用的显式 CBOR 编码器
cmd/cborverify/        规格端到端验收工具
test/oracle/           与 fxamacker/cbor 的差分对照（独立嵌套模块）
Makefile               fmt/vet/test/race/bench/fuzz/verify
```

## 设计约束说明

本包不做 JSON 式的全量物化，也不提供“把整条响应解析成 map”的高层 API——
网关要的是可增量、可背压、内存与元素总数无关的事件能力；上层可在事件回调里
按需组装词元数组、对数概率与字典。所有数值的原始表示都在事件中保留，调用方
不会因解码而丢失半精度位型、极端 64 位整数或大整数精度。
