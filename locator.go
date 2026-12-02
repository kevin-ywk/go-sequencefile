package sequencefile

import (
	"errors"
	"strconv"
	"strings"
)

// ErrInvalidLocator reports a malformed "<path>:<offset>" SequenceFile locator.
var ErrInvalidLocator = errors.New("sequencefile: invalid locator")

// FormatLocator joins a SequenceFile path or URI with its decimal record offset,
// e.g. "hdfs://namenode:8020/data/batch.seq:98".
func FormatLocator(path string, offset int64) string {
	return path + ":" + strconv.FormatInt(offset, 10)
}

// ParseLocator splits a "<path-or-uri>:<offset>" locator on the last colon and
// validates that the path is non-empty and the offset is at least HeaderSize.
func ParseLocator(locator string) (path string, offset int64, err error) {
	idx := strings.LastIndexByte(locator, ':')
	if idx <= 0 || idx == len(locator)-1 {
		return "", 0, ErrInvalidLocator
	}
	path = locator[:idx]
	offset, err = strconv.ParseInt(locator[idx+1:], 10, 64)
	if err != nil || offset < HeaderSize {
		return "", 0, ErrInvalidLocator
	}
	return path, offset, nil
}
