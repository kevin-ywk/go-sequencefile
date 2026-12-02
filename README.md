# go-sequencefile

纯 Go 实现的 Apache Hadoop SequenceFile v6（无压缩、`Text`/`Text`）编解码与读写库，**零第三方依赖**，仅操作标准库 `io.Reader` / `io.Writer` / `io.ReadSeeker`，可直接配合本地文件、内存缓冲或 HDFS 客户端使用。

已通过 **Apache Hadoop 3.3.1** 原生 Java `SequenceFile.Reader` / `SequenceFile.Writer`（`CompressionType.NONE`、`org.apache.hadoop.io.Text`、`appendIfExists(true)`）双向逐字节兼容验证。

## 特性

- **零外部依赖**：仅使用 Go 标准库（要求 Go 1.22+）。
- **Hadoop 3.3.1 二进制兼容**：支持标准 78 字节 v6 文件头、可选 Header Metadata、20 字节 sync 标记及 Hadoop VInt 长度编码。
- **通用 `Text/Text` 读写**：支持任意字节/字符串 Key 与流式 Value，不限制仅 UTF-8 或固定长度。
- **顺序扫描与随机偏移定位**：支持 `Reader.Next` 流式遍历（可跳过未读 Value 实现低内存扫描）、`Reader.SeekOffset`、`Reader.ReadAt`（兼容指向记录头或前导 sync 标记的偏移）。
- **安全追加（Append）与尾部校验**：`CheckTail` 在不读取 payload 的前提下校验尾部完整性和末尾 sync 状态；`NewAppender` 按 Hadoop `appendIfExists(true)` 规则自动处理 sync 标记。
- **内置 SHA-256 校验与定位符辅助**：提供 `VerifySHA256` / `VerifySHA256Payload`（适用于按 SHA-256 存样本的场景）以及 `<path>:<offset>` 定位符解析 `FormatLocator` / `ParseLocator`。

## 安装

发布到 GitHub 后，将下方模块路径替换为你的仓库地址即可直接引入：

```sh
go get github.com/yourname/go-sequencefile
```

> 发布前如需修改为你的 GitHub 地址，只需更新 `go.mod` 首行 `module` 以及 `example_test.go` 中的 import 路径即可。

## 快速开始

### 1. 写入与读取（顺序扫描 + 按偏移随机读取）

```go
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"

	sequencefile "github.com/yourname/go-sequencefile"
)

func main() {
	ctx := context.Background()
	var buf bytes.Buffer

	// 1. 创建新 SequenceFile 并写入记录
	w, err := sequencefile.NewWriter(&buf)
	if err != nil {
		panic(err)
	}
	off1, err := w.AppendBytes(ctx, []byte("doc-1"), []byte("hello"))
	if err != nil {
		panic(err)
	}
	off2, err := w.AppendBytes(ctx, []byte("doc-2"), []byte("world"))
	if err != nil {
		panic(err)
	}

	// 2. 顺序扫描
	r, err := sequencefile.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		panic(err)
	}
	for {
		k, v, meta, err := r.NextBytes(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(err)
		}
		fmt.Printf("offset=%d key=%s value=%s\n", meta.RecordOffset, k, v)
	}

	// 3. 按偏移随机读取（支持记录偏移或其前导 sync 偏移）
	k, v, _, err := r.ReadBytesAt(ctx, off2)
	if err != nil {
		panic(err)
	}
	fmt.Printf("ReadAt(%d -> %d): %s=%s\n", off1, off2, k, v)
}
```

### 2. 追加写入既有 SequenceFile（兼容 Hadoop `appendIfExists`）

```go
// 读取文件头并校验尾部，判断是否以 20 字节 sync 结尾
h, err := sequencefile.ReadHeader(rs)
endsInSync, err := sequencefile.CheckTail(ctx, rs, h, h.End, fileSize)

// 打开追加流（如 os.O_WRONLY|os.O_APPEND 或 HDFS Append）
appender, err := sequencefile.NewAppender(appendWriter, h, fileSize, endsInSync)
recordOffset, err := appender.Append(ctx, []byte("new-key"), payloadSize, payloadReader)
```

- 当 `endsInSync == false` 时，首次 `Append` 会自动先写入 20 字节 sync 标记，并返回 sync 之后的精确 `recordOffset`（与 Hadoop Java `writer.getLength()` 一致）。
- 当 `endsInSync == true` 时，自动复用末尾已有的 sync 标记，避免写入重复连续 sync。

### 3. 按偏移校验 SHA-256 样本

```go
// 验证指定偏移处的记录：Key 等于 expectedSHA256，且原始 Value 字节的 SHA-256 与之匹配
nextOffset, err := sequencefile.VerifySHA256(ctx, rs, offset, fileSize, expectedSHA256)

// 如需同时读取或计算其他摘要（如 MD5/SHA-1），可使用 VerifySHA256Payload 边校验边写出
nextOffset, payloadSize, err := sequencefile.VerifySHA256Payload(ctx, rs, offset, fileSize, expectedSHA256, dstWriter)
```

### 4. 定位符格式化与解析

```go
loc := sequencefile.FormatLocator("hdfs://namenode:8020/samples/batch.seq", 98)
path, offset, err := sequencefile.ParseLocator(loc)
```

## API 概览

| 分类 | 主要符号 | 说明 |
| --- | --- | --- |
| 底层格式 | `WriteHeader`、`WriteHeaderWithMetadata`、`ReadHeader`、`WriteRecord`、`AppendRecord`、`WriteSync`、`RecordSize`、`MaxValueSize`、`CheckTail` | 无状态的 SequenceFile v6 二进制编解码与帧校验 |
| 高层写入 | `NewWriter`、`NewAppender`、`WithMetadata`、`WithSyncMarker`、`Writer.Append`、`Writer.AppendBytes`、`Writer.Sync`、`Writer.Offset` | 跟踪字节偏移、自动处理重新打开追加时的 sync 标记 |
| 高层读取 | `NewReader`、`NewFileReader`、`Reader.Next`、`Reader.NextBytes`、`Reader.SeekOffset`、`Reader.ReadAt`、`Reader.ReadBytesAt` | 顺序流式遍历与随机偏移读取 |
| 校验与定位 | `IsValidSHA256`、`VerifySHA256`、`VerifySHA256Payload`、`FormatLocator`、`ParseLocator` | SHA-256 样本读回校验与 `<uri>:<offset>` 解析 |

## 协议范围说明

- 支持格式：Hadoop SequenceFile **v6**（`SEQ\x06`）、`CompressionType.NONE`、Key/Value 类均为 `org.apache.hadoop.io.Text`。
- 暂不支持记录压缩（`RECORD`）或块压缩（`BLOCK`），遇到压缩文件或其他 Writable 类时会返回 `ErrFormat`。

## 测试与验收

```sh
go vet ./...
go test -v -race ./...
```

仓库内置由真实 Apache Hadoop 3.3.1 生成的二进制夹具 `testdata/hadoop-3.3.1-text-none.seq`，测试覆盖 Header Metadata、VInt 边界长度（0 / 1 / 127 / 128 / 255 / 256 / 65535 / 65536 / 65537）、坏帧/重复 sync/截断校验、Context 取消与 SHA-256 校验。
