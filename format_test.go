package sequencefile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"testing"
)

// Hadoop 3.3.1 generated this fixture using SequenceFile.createWriter on
// RawLocalFileSystem with two Text classes and CompressionType.NONE. The
// second writer reopened with appendIfExists(true). Both writers recorded
// getLength() before append and called hsync before closing.
func TestHadoop331TextSequenceFile(t *testing.T) {
	ctx := context.Background()
	javaBytes, err := os.ReadFile("testdata/hadoop-3.3.1-text-none.seq")
	if err != nil {
		t.Fatal(err)
	}
	reader := bytes.NewReader(javaBytes)
	header, err := ReadHeader(reader)
	if err != nil || header.End != HeaderSize {
		t.Fatalf("Java header: %+v, %v", header, err)
	}

	records := []struct {
		offset, end int64
		data        []byte
	}{
		{78, 157, []byte{0x00, 0xff, 0x80, 0xfe, 0x7f}},
		{177, 380, bytes.Repeat([]byte{0xff, 0x00, 0x33, 0x80}, 32)},
	}

	var encoded bytes.Buffer
	w, err := NewWriter(&encoded, WithSyncMarker(header.Marker))
	if err != nil {
		t.Fatal(err)
	}

	seqReader, err := NewReader(bytes.NewReader(javaBytes), int64(len(javaBytes)))
	if err != nil {
		t.Fatal(err)
	}

	for i, rec := range records {
		sum := sha256.Sum256(rec.data)
		hash := hex.EncodeToString(sum[:])

		end, err := VerifySHA256(ctx, reader, rec.offset, int64(len(javaBytes)), hash)
		if err != nil || end != rec.end {
			t.Fatalf("VerifySHA256 at Java offset %d returned end %d, err %v", rec.offset, end, err)
		}

		gotKey, gotVal, meta, err := seqReader.ReadBytesAt(ctx, rec.offset)
		if err != nil {
			t.Fatalf("ReadBytesAt(%d) failed: %v", rec.offset, err)
		}
		if string(gotKey) != hash || !bytes.Equal(gotVal, rec.data) || meta.NextOffset != rec.end {
			t.Fatalf("record %d mismatch: key=%q valLen=%d next=%d", i, string(gotKey), len(gotVal), meta.NextOffset)
		}

		if i == 0 {
			off, err := w.AppendBytes(ctx, []byte(hash), rec.data)
			if err != nil || off != rec.offset {
				t.Fatalf("first AppendBytes returned offset %d, err %v", off, err)
			}
		} else {
			// Simulate reopening the existing file with appendIfExists(true).
			appender, err := NewAppender(&encoded, header, int64(encoded.Len()), false)
			if err != nil {
				t.Fatal(err)
			}
			off, err := appender.AppendBytes(ctx, []byte(hash), rec.data)
			if err != nil || off != rec.offset {
				t.Fatalf("reopened AppendBytes returned offset %d, err %v", off, err)
			}
		}
	}

	if !bytes.Equal(encoded.Bytes(), javaBytes) {
		t.Fatal("Go encoding differs from Hadoop 3.3.1 fixture")
	}
}

func TestGenericTextKeysAndValues(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		key   []byte
		value []byte
	}{
		{"empty key and value", []byte{}, []byte{}},
		{"short ascii", []byte("user:42"), []byte("hello world")},
		{"utf8 key", []byte("样本/测试/文件.bin"), []byte{0x00, 0x01, 0x02, 0xff}},
		{"127-byte key", bytes.Repeat([]byte{'a'}, 127), []byte("boundary-127")},
		{"128-byte key (multi-byte vint)", bytes.Repeat([]byte{'b'}, 128), []byte("boundary-128")},
		{"300-byte binary key", bytes.Repeat([]byte{0xde, 0xad, 0xbe}, 100), bytes.Repeat([]byte{0xca, 0xfe}, 500)},
	}

	var buf bytes.Buffer
	w, err := NewWriter(&buf, WithMetadata(
		MetadataEntry{Key: "producer", Value: "go-sequencefile"},
		MetadataEntry{Key: "format", Value: "v6"},
	))
	if err != nil {
		t.Fatal(err)
	}

	offsets := make([]int64, len(cases))
	for i, tc := range cases {
		off, err := w.AppendBytes(ctx, tc.key, tc.value)
		if err != nil {
			t.Fatalf("%s: AppendBytes: %v", tc.name, err)
		}
		offsets[i] = off
	}

	r, err := NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Header().Metadata) != 2 || r.Header().Metadata[0].Key != "producer" || r.Header().Metadata[1].Value != "v6" {
		t.Fatalf("unexpected header metadata: %+v", r.Header().Metadata)
	}

	// Sequential scan
	for i, tc := range cases {
		k, v, meta, err := r.NextBytes(ctx)
		if err != nil {
			t.Fatalf("%s: NextBytes: %v", tc.name, err)
		}
		if meta.RecordOffset != offsets[i] {
			t.Fatalf("%s: offset got %d want %d", tc.name, meta.RecordOffset, offsets[i])
		}
		if !bytes.Equal(k, tc.key) || !bytes.Equal(v, tc.value) {
			t.Fatalf("%s: content mismatch", tc.name)
		}
	}
	if _, _, _, err := r.NextBytes(ctx); err != io.EOF {
		t.Fatalf("expected io.EOF after all records, got %v", err)
	}

	// Random access in reverse order
	for i := len(cases) - 1; i >= 0; i-- {
		k, v, _, err := r.ReadBytesAt(ctx, offsets[i])
		if err != nil {
			t.Fatalf("%s: ReadBytesAt(%d): %v", cases[i].name, offsets[i], err)
		}
		if !bytes.Equal(k, cases[i].key) || !bytes.Equal(v, cases[i].value) {
			t.Fatalf("%s: random access content mismatch", cases[i].name)
		}
	}
}
