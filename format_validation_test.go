package sequencefile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"testing/iotest"
)

func TestHeaderMetadataAndValidation(t *testing.T) {
	var out bytes.Buffer
	written, err := WriteHeaderWithMetadata(&out, []MetadataEntry{
		{Key: "key", Value: "val\x00"},
	})
	if err != nil {
		t.Fatal(err)
	}
	withMetadata := out.Bytes()
	h, err := ReadHeader(bytes.NewReader(withMetadata))
	if err != nil || h.End != int64(len(withMetadata)) || h.Marker != written.Marker {
		t.Fatalf("ReadHeader failed: %+v, %v", h, err)
	}
	if len(h.Metadata) != 1 || h.Metadata[0].Key != "key" || h.Metadata[0].Value != "val\x00" {
		t.Fatalf("metadata mismatch: %+v", h.Metadata)
	}

	countAt := HeaderSize - 16 - 4
	metadataLen := len(withMetadata) - HeaderSize
	for _, tc := range []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"magic", func(b []byte) []byte { b[0] = 'X'; return b }},
		{"unsupported version", func(b []byte) []byte { b[3] = 5; return b }},
		{"unsupported class", func(b []byte) []byte { b[5] = 'X'; return b }},
		{"compressed", func(b []byte) []byte { b[countAt-2] = 1; return b }},
		{"block compressed", func(b []byte) []byte { b[countAt-1] = 1; return b }},
		{"missing sync bytes", func(b []byte) []byte { return b[:len(b)-1] }},
		{"negative metadata count", func(b []byte) []byte { binary.BigEndian.PutUint32(b[countAt:], math.MaxUint32); return b }},
		{"excessive metadata count", func(b []byte) []byte { binary.BigEndian.PutUint32(b[countAt:], maxMetadataCount+1); return b }},
		{"negative metadata length", func(b []byte) []byte { b[HeaderSize-16] = 0xff; return b }},
		{"truncated metadata value", func(b []byte) []byte { return b[:HeaderSize-16+metadataLen-1] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadHeader(bytes.NewReader(tc.mutate(bytes.Clone(withMetadata))))
			if !errors.Is(err, ErrFormat) {
				t.Fatalf("invalid header returned %v, want ErrFormat", err)
			}
		})
	}

	tooLarge := append(bytes.Clone(withMetadata[:HeaderSize-16]), vint(math.MaxInt64)...)
	r := io.MultiReader(bytes.NewReader(tooLarge), iotest.ErrReader(errors.New("oversized metadata was read")))
	if _, err := ReadHeader(r); !errors.Is(err, ErrFormat) {
		t.Fatalf("declared metadata exceeds header limit: %v", err)
	}
}

func TestRecordFramingFailuresAndSHA256Verification(t *testing.T) {
	ctx := context.Background()
	var out bytes.Buffer
	h, err := WriteHeader(&out)
	if err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte{0x00, 0xff, 0x80, 0x7f}, 32)
	sum := sha256.Sum256(payload)
	hash := hex.EncodeToString(sum[:])

	if err := AppendRecord(ctx, &out, h, []byte(hash), int64(len(payload)), bytes.NewReader(payload)); err != nil {
		t.Fatal(err)
	}

	const record = HeaderSize + SyncSize
	const keySize = 65 // 1-byte VInt(64) + 64 hex bytes

	// Both sync start and record header offsets must verify cleanly.
	for _, offset := range []int64{HeaderSize, record} {
		end, err := VerifySHA256(ctx, bytes.NewReader(out.Bytes()), offset, int64(out.Len()), hash)
		if end != int64(out.Len()) || err != nil {
			t.Fatalf("valid record at %d returned end %d, err %v", offset, end, err)
		}
	}

	for _, tc := range []struct {
		name   string
		mutate func([]byte) []byte
	}{
		{"bad sync", func(b []byte) []byte { b[HeaderSize+4] ^= 1; return b }},
		{"consecutive syncs", func(b []byte) []byte { return append(bytes.Clone(b[:record]), b[HeaderSize:]...) }},
		{"negative record length", func(b []byte) []byte { binary.BigEndian.PutUint32(b[record:], math.MaxUint32-1); return b }},
		{"bad key length", func(b []byte) []byte { b[record+7]++; return b }},
		{"bad Text key length", func(b []byte) []byte { b[record+8]--; return b }},
		{"negative payload length", func(b []byte) []byte { b[record+8+keySize] = 0xff; return b }},
		{"mismatched payload length", func(b []byte) []byte { b[record+8+keySize+1]++; return b }},
		{"truncated record", func(b []byte) []byte { return b[:len(b)-1] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := tc.mutate(bytes.Clone(out.Bytes()))
			if _, err := CheckTail(ctx, bytes.NewReader(data), h, h.End, int64(len(data))); !errors.Is(err, ErrFormat) {
				t.Fatalf("bad record passed CheckTail: %v", err)
			}
			if _, err := VerifySHA256(ctx, bytes.NewReader(data), h.End, int64(len(data)), hash); !errors.Is(err, ErrFormat) {
				t.Fatalf("bad record passed VerifySHA256: %v", err)
			}
		})
	}

	// Trailing sync marker alone is valid.
	if trailing, err := CheckTail(ctx, bytes.NewReader(out.Bytes()[:record]), h, h.End, record); !trailing || err != nil {
		t.Fatalf("valid trailing sync rejected: trailing=%v err=%v", trailing, err)
	}

	// Wrong expected key returns ErrKeyMismatch.
	if _, err := VerifySHA256(ctx, bytes.NewReader(out.Bytes()), record, int64(out.Len()), strings.Repeat("0", 64)); !errors.Is(err, ErrKeyMismatch) {
		t.Fatalf("wrong key returned %v, want ErrKeyMismatch", err)
	}

	// Corrupted payload returns ErrHashMismatch.
	corrupted := bytes.Clone(out.Bytes())
	corrupted[len(corrupted)-1] ^= 0xff
	if _, err := VerifySHA256(ctx, bytes.NewReader(corrupted), record, int64(len(corrupted)), hash); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("corrupted payload returned %v, want ErrHashMismatch", err)
	}

	// Canceled context is respected.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := CheckTail(canceled, bytes.NewReader(out.Bytes()), h, h.End, int64(out.Len())); !errors.Is(err, context.Canceled) {
		t.Fatalf("CheckTail ignored cancellation: %v", err)
	}
	if _, err := VerifySHA256(canceled, bytes.NewReader(out.Bytes()), record, int64(out.Len()), hash); !errors.Is(err, context.Canceled) {
		t.Fatalf("VerifySHA256 ignored cancellation: %v", err)
	}
}

func TestRecordAtTextLengthBoundaries(t *testing.T) {
	ctx := context.Background()
	var out bytes.Buffer
	if _, err := WriteHeader(&out); err != nil {
		t.Fatal(err)
	}
	sizes := []int{0, 1, 127, 128, 255, 256, 65535, 65536, 65537}
	for _, size := range sizes {
		payload := bytes.Repeat([]byte{0xff}, size)
		sum := sha256.Sum256(payload)
		hash := hex.EncodeToString(sum[:])
		offset := int64(out.Len())
		if err := WriteRecord(ctx, &out, []byte(hash), int64(size), bytes.NewReader(payload)); err != nil {
			t.Fatalf("write %d bytes: %v", size, err)
		}
		end, err := VerifySHA256(ctx, bytes.NewReader(out.Bytes()), offset, int64(out.Len()), hash)
		wantSize := RecordSize(len(hash), int64(size))
		if err != nil || end != int64(out.Len()) || end-offset != wantSize {
			t.Fatalf("verify %d bytes at %d: end=%d wantSize=%d err=%v", size, offset, end, wantSize, err)
		}
	}
}

func TestMaxValueSizeAndRecordSizeLimits(t *testing.T) {
	maxVal := MaxValueSize(64)
	if maxVal <= 0 {
		t.Fatalf("unexpected MaxValueSize(64): %d", maxVal)
	}
	if got := RecordSize(64, maxVal); got <= 0 || got-8 > MaxRecordBytes {
		t.Fatalf("RecordSize(64, maxVal) = %d out of range", got)
	}
	if got := RecordSize(64, maxVal+1); got != -1 {
		t.Fatalf("RecordSize(64, maxVal+1) = %d, want -1", got)
	}
	if got := RecordSize(-1, 0); got != -1 {
		t.Fatalf("negative keyLen returned %d, want -1", got)
	}
	if got := RecordSize(0, -1); got != -1 {
		t.Fatalf("negative valueSize returned %d, want -1", got)
	}
}

func TestLocatorFormatAndParse(t *testing.T) {
	loc := FormatLocator("hdfs://namenode:8020/data/batch.seq", 98)
	if loc != "hdfs://namenode:8020/data/batch.seq:98" {
		t.Fatalf("FormatLocator = %q", loc)
	}
	p, off, err := ParseLocator(loc)
	if err != nil || p != "hdfs://namenode:8020/data/batch.seq" || off != 98 {
		t.Fatalf("ParseLocator(%q) = (%q, %d, %v)", loc, p, off, err)
	}

	for _, bad := range []string{
		"",
		":98",
		"file.seq:",
		"file.seq:77",
		"file.seq:-1",
		"file.seq:notanumber",
		"no-colon",
	} {
		if _, _, err := ParseLocator(bad); !errors.Is(err, ErrInvalidLocator) {
			t.Fatalf("ParseLocator(%q) = %v, want ErrInvalidLocator", bad, err)
		}
	}
}
