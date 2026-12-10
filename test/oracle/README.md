# oraclecheck — 与 fxamacker/cbor 的差分对照

这是 `cborstream` 的**开发期交叉验证**，不是主模块的一部分：本目录是独立的
Go 模块（`go.mod` 要求 `github.com/fxamacker/cbor/v2`，并通过
`replace cborstream => ../..` 引用根模块），因此根目录的 `go test ./...`、
`go build ./...` 不会把它纳入，主模块始终保持纯标准库、零第三方依赖。

运行：

```bash
cd test/oracle
go mod tidy
go run .
```

它做三件事：

1. 用自带的显式编码器生成 300 条确定性随机 CBOR 序列，覆盖八种主类型、
   非最短整数编码（强制 1/2/4/8 字节参数）、不定长数组/字典/串、嵌套与
   多数据项序列；
2. 对每条流分别用 `cborstream.Collect`（整解）与 `cborstream.CollectChunks(data,1)`
   （逐字节）重建事件树，并与 `fxamacker/cbor` 的流式解码结果做规范化
   （整数精确十进制、字节串 hex、map 键排序、浮点最短表示）逐值比较；
3. 对 9 个非法向量（保留编码、顶层 break、确定长容器内 break、不定长串
   夹异类、非法 UTF-8）确认两个解码器都拒绝；另检查特殊 NaN 位型浮点
   能被参考实现接受、且本解码器原始位型不丢。

最近一次结果（Go 1.27、fxamacker/cbor v2.9.1）：

```
oraclecheck: 300 corpus streams, 0 mismatches; fxamacker rejected 9/9 malformed vectors
ORACLE OK: cborstream agrees with fxamacker/cbor on all generated streams
```
