package sequencefile

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
)

// Reader supports sequential scanning and random-access offset reading on an
// uncompressed Text/Text SequenceFile v6 stream.
type Reader struct {
	r      io.ReadSeeker
	header Header
	length int64
	offset int64
}

// NewReader parses the SequenceFile header from r (of total byte length) and
// positions the reader at the start of the first record.
func NewReader(r io.ReadSeeker, length int64) (*Reader, error) {
	if r == nil || length < HeaderSize {
		return nil, ErrFormat
	}
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	h, err := ReadHeader(r)
	if err != nil {
		return nil, err
	}
	if h.End > length {
		return nil, ErrFormat
	}
	return &Reader{
		r:      r,
		header: h,
		length: length,
		offset: h.End,
	}, nil
}

// NewFileReader opens a Reader over an existing regular *os.File.
func NewFileReader(f *os.File) (*Reader, error) {
	if f == nil {
		return nil, ErrFormat
	}
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, ErrFormat
	}
	return NewReader(f, info.Size())
}

// Header returns the parsed SequenceFile v6 header.
func (r *Reader) Header() Header {
	return r.header
}

// Length returns the total byte length of the SequenceFile.
func (r *Reader) Length() int64 {
	return r.length
}

// Offset returns the current byte offset of the reader.
func (r *Reader) Offset() int64 {
	return r.offset
}

// SeekOffset moves the reader to offset, which may point either to a record
// header or to its immediately preceding sync marker.
func (r *Reader) SeekOffset(offset int64) error {
	if offset < r.header.End || offset > r.length {
		return ErrFormat
	}
	if _, err := r.r.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	r.offset = offset
	return nil
}

// Next reads the next record's metadata and returns a bounded io.Reader for its
// value payload. Callers do not need to drain the value reader before calling
// Next again; Next automatically seeks to the next record boundary.
// Returns io.EOF when all records have been consumed (including after a valid
// trailing sync marker).
func (r *Reader) Next(ctx context.Context) (RecordMeta, io.Reader, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RecordMeta{}, nil, err
	}
	if r.offset >= r.length {
		return RecordMeta{}, nil, io.EOF
	}
	if _, err := r.r.Seek(r.offset, io.SeekStart); err != nil {
		return RecordMeta{}, nil, err
	}
	meta, err := readRecordHeader(r.r, r.header, r.offset, r.length, true)
	if errors.Is(err, io.EOF) {
		r.offset = r.length
		return RecordMeta{}, nil, io.EOF
	}
	if err != nil {
		return RecordMeta{}, nil, err
	}
	r.offset = meta.NextOffset
	valReader := io.LimitReader(contextReader{ctx: ctx, r: r.r}, meta.ValueSize)
	return meta, valReader, nil
}

// NextBytes reads the next record's key and full value payload into memory.
func (r *Reader) NextBytes(ctx context.Context) (key []byte, value []byte, meta RecordMeta, err error) {
	meta, valReader, err := r.Next(ctx)
	if err != nil {
		return nil, nil, RecordMeta{}, err
	}
	value = make([]byte, meta.ValueSize)
	if _, err := io.ReadFull(valReader, value); err != nil {
		return nil, nil, RecordMeta{}, formatReadError(err)
	}
	return meta.Key, value, meta, nil
}

// ReadAt reads the record at offset (accepting either the record header offset
// or its immediately preceding sync marker offset). If dst is non-nil, the
// value payload is streamed into dst.
func (r *Reader) ReadAt(ctx context.Context, offset int64, dst io.Writer) (RecordMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RecordMeta{}, err
	}
	if offset < r.header.End || offset >= r.length {
		return RecordMeta{}, ErrFormat
	}
	if _, err := r.r.Seek(offset, io.SeekStart); err != nil {
		return RecordMeta{}, err
	}
	meta, err := readRecordHeader(r.r, r.header, offset, r.length, true)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return RecordMeta{}, ErrFormat
		}
		return RecordMeta{}, err
	}
	if dst != nil && meta.ValueSize > 0 {
		if _, err := io.CopyN(dst, contextReader{ctx: ctx, r: r.r}, meta.ValueSize); err != nil {
			return RecordMeta{}, formatReadError(err)
		}
	}
	r.offset = meta.NextOffset
	return meta, nil
}

// ReadBytesAt reads the record at offset and returns its key, value bytes, and metadata.
func (r *Reader) ReadBytesAt(ctx context.Context, offset int64) (key []byte, value []byte, meta RecordMeta, err error) {
	var buf bytes.Buffer
	meta, err = r.ReadAt(ctx, offset, &buf)
	if err != nil {
		return nil, nil, RecordMeta{}, err
	}
	return meta.Key, buf.Bytes(), meta, nil
}
