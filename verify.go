package sequencefile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
)

// IsValidSHA256 reports whether s is a 64-character lowercase hexadecimal SHA-256 digest.
func IsValidSHA256(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// VerifySHA256 reads the record at offset from r (of total byte length), verifies
// that its key equals expectedSHA256 and that the SHA-256 digest of its raw value
// bytes matches expectedSHA256, and returns the byte offset immediately after the record.
// Both a record header offset and the offset of its immediately preceding sync marker
// are accepted.
func VerifySHA256(ctx context.Context, r io.ReadSeeker, offset, length int64, expectedSHA256 string) (nextOffset int64, err error) {
	nextOffset, _, err = VerifySHA256Payload(ctx, r, offset, length, expectedSHA256, nil)
	return nextOffset, err
}

// VerifySHA256Payload behaves like VerifySHA256 and additionally returns the
// raw payload length while optionally teeing payload bytes into dst.
// Callers should discard anything written to dst if an error is returned.
func VerifySHA256Payload(ctx context.Context, r io.ReadSeeker, offset, length int64, expectedSHA256 string, dst io.Writer) (nextOffset int64, payloadSize int64, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, err
	}
	if !IsValidSHA256(expectedSHA256) {
		return 0, 0, ErrKeyMismatch
	}
	if r == nil || length < HeaderSize {
		return 0, 0, ErrFormat
	}
	if _, err := r.Seek(0, io.SeekStart); err != nil {
		return 0, 0, err
	}
	h, err := ReadHeader(r)
	if err != nil {
		return 0, 0, err
	}
	if offset < h.End || offset >= length {
		return 0, 0, ErrFormat
	}
	if _, err := r.Seek(offset, io.SeekStart); err != nil {
		return 0, 0, err
	}
	meta, err := readRecordHeader(r, h, offset, length, true)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return 0, 0, ErrFormat
		}
		return 0, 0, err
	}
	if string(meta.Key) != expectedSHA256 {
		return 0, 0, ErrKeyMismatch
	}
	digest := sha256.New()
	var sink io.Writer = digest
	if dst != nil {
		sink = io.MultiWriter(digest, dst)
	}
	if meta.ValueSize > 0 {
		if _, err := io.CopyN(sink, contextReader{ctx: ctx, r: r}, meta.ValueSize); err != nil {
			return 0, 0, formatReadError(err)
		}
	}
	if hex.EncodeToString(digest.Sum(nil)) != expectedSHA256 {
		return 0, 0, ErrHashMismatch
	}
	return meta.NextOffset, meta.ValueSize, nil
}
