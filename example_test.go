package sequencefile_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"

	sequencefile "github.com/kevin-ywk/go-sequencefile"
)

func ExampleWriter_andReader() {
	ctx := context.Background()
	var buf bytes.Buffer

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

	r, err := sequencefile.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		panic(err)
	}

	// Sequential scan
	for {
		k, v, _, err := r.NextBytes(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(err)
		}
		fmt.Printf("scan: %s=%s\n", k, v)
	}

	// Random access by offset
	k, v, _, err := r.ReadBytesAt(ctx, off2)
	if err != nil {
		panic(err)
	}
	fmt.Printf("seek(%d->%d): %s=%s\n", off1, off2, k, v)

	// Output:
	// scan: doc-1=hello
	// scan: doc-2=world
	// seek(78->98): doc-2=world
}

func ExampleVerifySHA256() {
	ctx := context.Background()
	var buf bytes.Buffer

	w, err := sequencefile.NewWriter(&buf)
	if err != nil {
		panic(err)
	}
	payload := []byte("sample-bytes")
	sum := sha256.Sum256(payload)
	key := hex.EncodeToString(sum[:])

	offset, err := w.AppendBytes(ctx, []byte(key), payload)
	if err != nil {
		panic(err)
	}

	nextOffset, err := sequencefile.VerifySHA256(ctx, bytes.NewReader(buf.Bytes()), offset, int64(buf.Len()), key)
	if err != nil {
		panic(err)
	}
	fmt.Printf("verified=%v bytes=%d\n", nextOffset == int64(buf.Len()), nextOffset-offset)

	// Output:
	// verified=true bytes=86
}

func ExampleParseLocator() {
	loc := sequencefile.FormatLocator("hdfs://namenode:8020/samples/batch.seq", 98)
	path, offset, err := sequencefile.ParseLocator(loc)
	if err != nil {
		panic(err)
	}
	fmt.Printf("path=%s offset=%d\n", path, offset)

	// Output:
	// path=hdfs://namenode:8020/samples/batch.seq offset=98
}
