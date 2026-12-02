package sequencefile

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"math"
)

const (
	// HeaderSize is the exact byte length of an uncompressed Text/Text
	// SequenceFile v6 header with empty metadata.
	HeaderSize = 78

	// SyncSize is the byte length of a Hadoop SequenceFile sync marker
	// (4-byte 0xFFFFFFFF escape prefix + 16-byte sync marker).
	SyncSize = 20

	// TextClassName is the Hadoop Writable class name used for both keys and values.
	TextClassName = "org.apache.hadoop.io.Text"

	// MaxRecordBytes is the maximum record payload size representable in Hadoop's
	// signed 32-bit record length field.
	MaxRecordBytes = math.MaxInt32

	maxMetadataCount = 4096
	maxHeaderSize    = 16 << 20 // 16 MiB safety bound for header metadata
)

var (
	// ErrFormat reports malformed, truncated, or unsupported SequenceFile bytes.
	ErrFormat = errors.New("sequencefile: invalid uncompressed Text/Text SequenceFile")

	// ErrKeyMismatch reports that a record's key did not match the expected key.
	ErrKeyMismatch = errors.New("sequencefile: record key mismatch")

	// ErrHashMismatch reports that a record's payload SHA-256 did not match its expected digest.
	ErrHashMismatch = errors.New("sequencefile: payload SHA-256 mismatch")
)

var headerPrefix = []byte("SEQ\x06\x19" + TextClassName + "\x19" + TextClassName + "\x00\x00")

// MetadataEntry represents a single key-value entry in a SequenceFile header.
type MetadataEntry struct {
	Key   string
	Value string
}

// Header holds the parsed metadata and sync marker from a SequenceFile v6 header.
type Header struct {
	// Marker is the 16-byte sync marker stored at the end of the header.
	Marker [16]byte
	// End is the byte offset immediately after the header where records begin.
	End int64
	// Metadata holds optional header metadata pairs in wire order.
	Metadata []MetadataEntry
}

// RecordMeta describes a single SequenceFile record's key and byte boundaries.
type RecordMeta struct {
	// Key is the raw bytes stored in the record's Text key.
	Key []byte
	// RecordOffset is the byte offset of the record header (after any preceding sync marker).
	RecordOffset int64
	// KeyOffset is the byte offset of the raw key bytes.
	KeyOffset int64
	// ValueOffset is the byte offset of the raw value bytes.
	ValueOffset int64
	// ValueSize is the byte length of the raw value payload.
	ValueSize int64
	// NextOffset is the byte offset immediately after this record (ValueOffset + ValueSize).
	NextOffset int64
}

// WriteHeader writes an uncompressed Text/Text SequenceFile v6 header with
// empty metadata and a cryptographically random 16-byte sync marker.
func WriteHeader(w io.Writer) (Header, error) {
	return WriteHeaderWithMetadata(w, nil)
}

// WriteHeaderWithMetadata writes an uncompressed Text/Text SequenceFile v6 header
// containing the given metadata entries and a random 16-byte sync marker.
func WriteHeaderWithMetadata(w io.Writer, metadata []MetadataEntry) (Header, error) {
	var marker [16]byte
	if _, err := rand.Read(marker[:]); err != nil {
		return Header{}, err
	}
	return writeHeaderWithMarker(w, metadata, marker)
}

func writeHeaderWithMarker(w io.Writer, metadata []MetadataEntry, marker [16]byte) (Header, error) {
	if len(metadata) > maxMetadataCount {
		return Header{}, ErrFormat
	}
	total := int64(len(headerPrefix) + 4 + len(marker))
	for _, entry := range metadata {
		kLen := int64(len(entry.Key))
		vLen := int64(len(entry.Value))
		entrySize := int64(len(vint(kLen))) + kLen + int64(len(vint(vLen))) + vLen
		if entrySize > maxHeaderSize-total {
			return Header{}, ErrFormat
		}
		total += entrySize
	}

	buf := make([]byte, 0, total)
	buf = append(buf, headerPrefix...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(metadata)))
	for _, entry := range metadata {
		buf = append(buf, vint(int64(len(entry.Key)))...)
		buf = append(buf, entry.Key...)
		buf = append(buf, vint(int64(len(entry.Value)))...)
		buf = append(buf, entry.Value...)
	}
	buf = append(buf, marker[:]...)

	if err := writeBytes(w, buf); err != nil {
		return Header{}, err
	}
	return Header{
		Marker:   marker,
		End:      int64(len(buf)),
		Metadata: cloneMetadata(metadata),
	}, nil
}

// ReadHeader parses and validates an uncompressed Text/Text SequenceFile v6 header.
func ReadHeader(r io.Reader) (Header, error) {
	var h Header
	var prefix [len(TextClassName)*2 + 8]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return h, formatReadError(err)
	}
	if !bytes.Equal(prefix[:], headerPrefix) {
		return h, ErrFormat
	}
	count, err := readInt32(r)
	if err != nil {
		return h, err
	}
	if count < 0 || count > maxMetadataCount {
		return h, ErrFormat
	}
	h.End = int64(len(prefix) + 4 + len(h.Marker))
	if count > 0 {
		h.Metadata = make([]MetadataEntry, 0, count)
	}
	for i := int32(0); i < count; i++ {
		k, kn, err := readHeaderText(r, maxHeaderSize-h.End)
		if err != nil {
			return h, err
		}
		h.End += kn
		v, vn, err := readHeaderText(r, maxHeaderSize-h.End)
		if err != nil {
			return h, err
		}
		h.End += vn
		h.Metadata = append(h.Metadata, MetadataEntry{Key: k, Value: v})
	}
	if _, err := io.ReadFull(r, h.Marker[:]); err != nil {
		return h, formatReadError(err)
	}
	return h, nil
}

func readHeaderText(r io.Reader, remaining int64) (string, int64, error) {
	size, n, err := readVInt(r)
	if err != nil {
		return "", 0, err
	}
	if size < 0 || size > remaining-int64(n) {
		return "", 0, ErrFormat
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", 0, formatReadError(err)
	}
	return string(buf), int64(n) + size, nil
}

// RecordSize returns the encoded byte length of a single SequenceFile record
// (excluding any preceding sync marker) for a key of keyLen bytes and a value
// of valueSize bytes. Returns -1 if keyLen or valueSize is negative or exceeds
// Hadoop's 32-bit record size limit.
func RecordSize(keyLen int, valueSize int64) int64 {
	if keyLen < 0 || valueSize < 0 {
		return -1
	}
	serializedKey := int64(len(vint(int64(keyLen)))) + int64(keyLen)
	serializedVal := int64(len(vint(valueSize))) + valueSize
	if serializedKey > MaxRecordBytes || serializedVal > MaxRecordBytes-serializedKey {
		return -1
	}
	return 8 + serializedKey + serializedVal
}

// MaxValueSize returns the maximum value payload size in bytes that fits within
// a single Hadoop SequenceFile record for a key of keyLen bytes.
// Returns -1 if keyLen itself cannot fit in a record.
func MaxValueSize(keyLen int) int64 {
	if keyLen < 0 {
		return -1
	}
	serializedKey := int64(len(vint(int64(keyLen)))) + int64(keyLen)
	remaining := int64(MaxRecordBytes) - serializedKey
	if remaining < 1 {
		return -1
	}
	// Check from largest VInt overhead down to 1 byte.
	for overhead := int64(5); overhead >= 1; overhead-- {
		v := remaining - overhead
		if v >= 0 && int64(len(vint(v)))+v <= remaining {
			return v
		}
	}
	return -1
}

// WriteSync writes a 20-byte Hadoop sync marker (0xFFFFFFFF + 16-byte Header.Marker).
func WriteSync(w io.Writer, h Header) error {
	var raw [SyncSize]byte
	binary.BigEndian.PutUint32(raw[:4], math.MaxUint32)
	copy(raw[4:], h.Marker[:])
	return writeBytes(w, raw[:])
}

// AppendRecord writes a 20-byte sync marker followed by a single Text/Text record.
// This matches the wire layout Hadoop 3.3.1 produces when reopening an existing
// SequenceFile with appendIfExists(true).
func AppendRecord(ctx context.Context, w io.Writer, h Header, key []byte, valueSize int64, body io.Reader) error {
	return writeRecord(ctx, w, &h, key, valueSize, body)
}

// WriteRecord writes a single uncompressed Text/Text record without a leading sync marker.
func WriteRecord(ctx context.Context, w io.Writer, key []byte, valueSize int64, body io.Reader) error {
	return writeRecord(ctx, w, nil, key, valueSize, body)
}

func writeRecord(ctx context.Context, w io.Writer, sync *Header, key []byte, valueSize int64, body io.Reader) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	recSize := RecordSize(len(key), valueSize)
	if recSize < 0 {
		return ErrFormat
	}
	if valueSize > 0 && body == nil {
		return ErrFormat
	}

	keyVInt := vint(int64(len(key)))
	valVInt := vint(valueSize)
	serializedKey := uint32(len(keyVInt) + len(key))
	recordPayload := uint32(recSize - 8)

	var prefixBuf [SyncSize + 8 + 9]byte
	prefix := prefixBuf[:0]
	if sync != nil {
		prefix = binary.BigEndian.AppendUint32(prefix, math.MaxUint32)
		prefix = append(prefix, sync.Marker[:]...)
	}
	prefix = binary.BigEndian.AppendUint32(prefix, recordPayload)
	prefix = binary.BigEndian.AppendUint32(prefix, serializedKey)
	prefix = append(prefix, keyVInt...)

	if err := writeBytes(w, prefix); err != nil {
		return err
	}
	if len(key) > 0 {
		if err := writeBytes(w, key); err != nil {
			return err
		}
	}
	if err := writeBytes(w, valVInt); err != nil {
		return err
	}
	if valueSize > 0 {
		if _, err := io.CopyN(w, contextReader{ctx: ctx, r: body}, valueSize); err != nil {
			return err
		}
	}
	return nil
}

// CheckTail validates record framing from start to length without reading record
// payloads, seeking over each value. It returns endsInSync=true when the file
// terminates with a valid 20-byte trailing sync marker.
func CheckTail(ctx context.Context, r io.ReadSeeker, h Header, start, length int64) (endsInSync bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if start < h.End || start > length {
		return false, ErrFormat
	}
	for offset := start; offset < length; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if _, err := r.Seek(offset, io.SeekStart); err != nil {
			return false, err
		}
		meta, err := readRecordHeader(r, h, offset, length, false)
		if errors.Is(err, io.EOF) {
			// A valid sync marker may terminate a Hadoop SequenceFile.
			return true, nil
		}
		if err != nil {
			return false, err
		}
		offset = meta.NextOffset
	}
	return false, nil
}

func readRecordHeader(r io.Reader, h Header, offset, length int64, readKey bool) (RecordMeta, error) {
	recordLen, err := readInt32(r)
	if err != nil {
		return RecordMeta{}, err
	}
	if recordLen == -1 {
		var marker [16]byte
		if _, err := io.ReadFull(r, marker[:]); err != nil {
			return RecordMeta{}, formatReadError(err)
		}
		if marker != h.Marker || offset+SyncSize > length {
			return RecordMeta{}, ErrFormat
		}
		offset += SyncSize
		if offset == length {
			return RecordMeta{}, io.EOF
		}
		recordLen, err = readInt32(r)
		if err != nil {
			return RecordMeta{}, err
		}
	}
	if recordLen <= 0 || offset+8+int64(recordLen) > length {
		return RecordMeta{}, ErrFormat
	}

	serializedKeyLen, err := readInt32(r)
	if err != nil {
		return RecordMeta{}, err
	}
	if serializedKeyLen <= 0 || serializedKeyLen >= recordLen {
		return RecordMeta{}, ErrFormat
	}

	rawKeyLen, keyVIntLen, err := readVInt(r)
	if err != nil {
		return RecordMeta{}, err
	}
	if rawKeyLen < 0 || int64(keyVIntLen)+rawKeyLen != int64(serializedKeyLen) {
		return RecordMeta{}, ErrFormat
	}

	var keyBytes []byte
	if readKey {
		keyBytes = make([]byte, rawKeyLen)
		if _, err := io.ReadFull(r, keyBytes); err != nil {
			return RecordMeta{}, formatReadError(err)
		}
	} else if rawKeyLen > 0 {
		if _, err := io.CopyN(io.Discard, r, rawKeyLen); err != nil {
			return RecordMeta{}, formatReadError(err)
		}
	}

	valSize, valVIntLen, err := readVInt(r)
	if err != nil {
		return RecordMeta{}, err
	}
	if valSize < 0 || int64(serializedKeyLen)+int64(valVIntLen)+valSize != int64(recordLen) {
		return RecordMeta{}, ErrFormat
	}

	keyOffset := offset + 8 + int64(keyVIntLen)
	valOffset := offset + 8 + int64(serializedKeyLen) + int64(valVIntLen)
	return RecordMeta{
		Key:          keyBytes,
		RecordOffset: offset,
		KeyOffset:    keyOffset,
		ValueOffset:  valOffset,
		ValueSize:    valSize,
		NextOffset:   valOffset + valSize,
	}, nil
}

func cloneMetadata(src []MetadataEntry) []MetadataEntry {
	if len(src) == 0 {
		return nil
	}
	dst := make([]MetadataEntry, len(src))
	copy(dst, src)
	return dst
}

func readInt32(r io.Reader) (int32, error) {
	var b [4]byte
	_, err := io.ReadFull(r, b[:])
	return int32(binary.BigEndian.Uint32(b[:])), formatReadError(err)
}

func writeBytes(w io.Writer, raw []byte) error {
	n, err := w.Write(raw)
	if err == nil && n != len(raw) {
		return io.ErrShortWrite
	}
	return err
}

func vint(n int64) []byte {
	if n <= 127 {
		return []byte{byte(n)}
	}
	var b [9]byte
	binary.BigEndian.PutUint64(b[1:], uint64(n))
	start := 1
	for b[start] == 0 {
		start++
	}
	b[start-1] = byte(256 - 112 - (len(b) - start))
	return b[start-1:]
}

func readVInt(r io.Reader) (int64, int, error) {
	var b [8]byte
	if _, err := io.ReadFull(r, b[:1]); err != nil {
		return 0, 0, formatReadError(err)
	}
	first := int(int8(b[0]))
	if first >= 0 {
		return int64(first), 1, nil
	}
	if first >= -112 || first < -120 {
		return 0, 0, ErrFormat // Text lengths are always nonnegative.
	}
	n := -112 - first
	if _, err := io.ReadFull(r, b[8-n:]); err != nil {
		return 0, 0, formatReadError(err)
	}
	for i := 0; i < 8-n; i++ {
		b[i] = 0
	}
	v := int64(binary.BigEndian.Uint64(b[:]))
	if v < 128 || len(vint(v)) != n+1 {
		return 0, 0, ErrFormat
	}
	return v, n + 1, nil
}

func formatReadError(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return ErrFormat
	}
	return err
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(b)
}
