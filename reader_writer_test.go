package sequencefile

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestWriterAppenderAndSyncReuse(t *testing.T) {
	ctx := context.Background()
	var buf bytes.Buffer

	w, err := NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	off1, err := w.AppendBytes(ctx, []byte("k1"), []byte("v1"))
	if err != nil || off1 != HeaderSize {
		t.Fatalf("first append: off=%d err=%v", off1, err)
	}
	if err := w.Sync(); err != nil {
		t.Fatal(err)
	}
	// Second consecutive Sync must be a no-op to avoid invalid double syncs.
	afterSync := w.Offset()
	if err := w.Sync(); err != nil || w.Offset() != afterSync {
		t.Fatalf("duplicate sync changed offset from %d to %d (err=%v)", afterSync, w.Offset(), err)
	}

	// Verify CheckTail detects the trailing sync.
	endsInSync, err := CheckTail(ctx, bytes.NewReader(buf.Bytes()), w.Header(), w.Header().End, int64(buf.Len()))
	if err != nil || !endsInSync {
		t.Fatalf("CheckTail: endsInSync=%v err=%v", endsInSync, err)
	}

	// Reopen with endsInSync=true: must reuse existing sync without writing another.
	app1, err := NewAppender(&buf, w.Header(), int64(buf.Len()), endsInSync)
	if err != nil {
		t.Fatal(err)
	}
	off2, err := app1.AppendBytes(ctx, []byte("k2"), []byte("v2"))
	if err != nil || off2 != afterSync {
		t.Fatalf("append after trailing sync: off=%d want=%d err=%v", off2, afterSync, err)
	}

	// Reopen with endsInSync=false: must emit a 20-byte sync marker first.
	beforeApp2 := int64(buf.Len())
	app2, err := NewAppender(&buf, w.Header(), beforeApp2, false)
	if err != nil {
		t.Fatal(err)
	}
	off3, err := app2.AppendBytes(ctx, []byte("k3"), []byte("v3"))
	if err != nil || off3 != beforeApp2+SyncSize {
		t.Fatalf("append without trailing sync: off=%d want=%d err=%v", off3, beforeApp2+SyncSize, err)
	}

	// Scan all 3 records sequentially, skipping value reads on Next().
	r, err := NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	wantKeys := []string{"k1", "k2", "k3"}
	wantOffsets := []int64{off1, off2, off3}
	for i := range wantKeys {
		meta, _, err := r.Next(ctx)
		if err != nil {
			t.Fatalf("Next[%d]: %v", i, err)
		}
		if string(meta.Key) != wantKeys[i] || meta.RecordOffset != wantOffsets[i] {
			t.Fatalf("Next[%d]: got key=%q off=%d, want key=%q off=%d", i, meta.Key, meta.RecordOffset, wantKeys[i], wantOffsets[i])
		}
	}
	if _, _, err := r.Next(ctx); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}

	// Seek to second record and read remaining records.
	if err := r.SeekOffset(off2); err != nil {
		t.Fatal(err)
	}
	k, v, _, err := r.NextBytes(ctx)
	if err != nil || string(k) != "k2" || string(v) != "v2" {
		t.Fatalf("after Seek(off2): k=%q v=%q err=%v", k, v, err)
	}
	k, v, _, err = r.NextBytes(ctx)
	if err != nil || string(k) != "k3" || string(v) != "v3" {
		t.Fatalf("after Seek(off2) next: k=%q v=%q err=%v", k, v, err)
	}
}

func TestFileReaderAndVerifySHA256Payload(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "samples.seq")

	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWriter(f)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	payload := []byte("binary\x00sample\xffcontent")
	sum := sha256.Sum256(payload)
	digest := hex.EncodeToString(sum[:])

	off, err := w.AppendBytes(ctx, []byte(digest), payload)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rf, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()

	r, err := NewFileReader(rf)
	if err != nil {
		t.Fatal(err)
	}
	var copied bytes.Buffer
	nextOff, size, err := VerifySHA256Payload(ctx, rf, off, r.Length(), digest, &copied)
	if err != nil {
		t.Fatalf("VerifySHA256Payload: %v", err)
	}
	if nextOff != r.Length() || size != int64(len(payload)) || !bytes.Equal(copied.Bytes(), payload) {
		t.Fatalf("unexpected verify output: nextOff=%d size=%d copied=%q", nextOff, size, copied.Bytes())
	}
}
