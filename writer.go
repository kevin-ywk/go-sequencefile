package sequencefile

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
)

// WriterOption configures a new Writer created by NewWriter.
type WriterOption func(*writerConfig)

type writerConfig struct {
	metadata     []MetadataEntry
	customMarker bool
	marker       [16]byte
}

// WithMetadata attaches key-value metadata entries to the SequenceFile header.
func WithMetadata(entries ...MetadataEntry) WriterOption {
	return func(c *writerConfig) {
		c.metadata = cloneMetadata(entries)
	}
}

// WithSyncMarker sets a deterministic 16-byte sync marker instead of generating
// a random one. Primarily useful for reproducible tests.
func WithSyncMarker(marker [16]byte) WriterOption {
	return func(c *writerConfig) {
		c.customMarker = true
		c.marker = marker
	}
}

// Writer encodes uncompressed Text/Text SequenceFile v6 records sequentially
// and tracks the exact byte offset of every appended record.
type Writer struct {
	w              io.Writer
	header         Header
	offset         int64
	endsInSync     bool
	needReopenSync bool
}

// NewWriter initializes a new SequenceFile by writing its v6 header to w.
func NewWriter(w io.Writer, opts ...WriterOption) (*Writer, error) {
	if w == nil {
		return nil, ErrFormat
	}
	var cfg writerConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	marker := cfg.marker
	if !cfg.customMarker {
		if _, err := rand.Read(marker[:]); err != nil {
			return nil, err
		}
	}
	h, err := writeHeaderWithMarker(w, cfg.metadata, marker)
	if err != nil {
		return nil, err
	}
	return &Writer{
		w:      w,
		header: h,
		offset: h.End,
	}, nil
}

// NewAppender returns a Writer configured to append records to an existing
// SequenceFile whose parsed header, current byte length, and trailing sync state
// are already known (typically via ReadHeader and CheckTail).
//
// When endsInSync is false, the first Append automatically emits a 20-byte sync
// marker before the record, matching Apache Hadoop's appendIfExists(true) layout.
func NewAppender(w io.Writer, h Header, currentSize int64, endsInSync bool) (*Writer, error) {
	if w == nil || h.End < HeaderSize || currentSize < h.End {
		return nil, ErrFormat
	}
	return &Writer{
		w:              w,
		header:         h,
		offset:         currentSize,
		endsInSync:     endsInSync,
		needReopenSync: !endsInSync,
	}, nil
}

// Header returns the SequenceFile header associated with this Writer.
func (w *Writer) Header() Header {
	return w.header
}

// Offset returns the total number of bytes written so far (or the current EOF
// position when appending to an existing file).
func (w *Writer) Offset() int64 {
	return w.offset
}

// Sync writes a 20-byte sync marker if the stream does not already end with one.
func (w *Writer) Sync() error {
	if w.endsInSync {
		w.needReopenSync = false
		return nil
	}
	if err := WriteSync(w.w, w.header); err != nil {
		return err
	}
	w.offset += SyncSize
	w.endsInSync = true
	w.needReopenSync = false
	return nil
}

// Append writes a single record with key and valueSize bytes streamed from body.
// It returns recordOffset, the exact byte offset of the record header (matching
// Hadoop Writer.getLength() before append).
func (w *Writer) Append(ctx context.Context, key []byte, valueSize int64, body io.Reader) (recordOffset int64, err error) {
	recSize := RecordSize(len(key), valueSize)
	if recSize < 0 {
		return 0, ErrFormat
	}
	if w.needReopenSync {
		recordOffset = w.offset + SyncSize
		if err := AppendRecord(ctx, w.w, w.header, key, valueSize, body); err != nil {
			return 0, err
		}
		w.offset = recordOffset + recSize
		w.needReopenSync = false
		w.endsInSync = false
		return recordOffset, nil
	}
	recordOffset = w.offset
	if err := WriteRecord(ctx, w.w, key, valueSize, body); err != nil {
		return 0, err
	}
	w.offset += recSize
	w.endsInSync = false
	return recordOffset, nil
}

// AppendBytes writes an in-memory key/value record and returns its record offset.
func (w *Writer) AppendBytes(ctx context.Context, key, value []byte) (recordOffset int64, err error) {
	return w.Append(ctx, key, int64(len(value)), bytes.NewReader(value))
}
