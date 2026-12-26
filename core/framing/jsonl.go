package framing

import (
	"bufio"
	"errors"
	"sync/atomic"
)

// MaxJSONLineBytes bounds a single JSONL frame on every read path (peer and stdin).
const MaxJSONLineBytes = 8 * 1024 * 1024

// ProtocolVersion is injected into bridge-emitted frames so peers can negotiate evolution.
const ProtocolVersion = 1

// ErrLineTooLong marks a frame past MaxJSONLineBytes. The stream position is left
// mid-line, so callers must drop the connection (peer) or discard the rest of the
// line (trusted stdin) instead of resyncing blindly.
var ErrLineTooLong = errors.New("jsonl: line exceeds max size")

var (
	badLines      atomic.Int64
	oversizeLines atomic.Int64
)

// FramingStats reports protocol-level skip/drop counters for observability.
func FramingStats() (bad, oversize int64) {
	return badLines.Load(), oversizeLines.Load()
}

// ReadLine reads one '\n'-terminated frame, accumulating only when the line exceeds
// the bufio buffer, and fails with ErrLineTooLong past limit.
func ReadLine(r *bufio.Reader, limit int) ([]byte, error) {
	var line []byte
	for {
		frag, err := r.ReadSlice('\n')
		if err == bufio.ErrBufferFull {
			line = append(line, frag...)
			if len(line) > limit {
				oversizeLines.Add(1)
				return nil, ErrLineTooLong
			}
			continue
		}
		if err != nil {
			return nil, err
		}
		line = append(line, frag...)
		if len(line) > limit {
			oversizeLines.Add(1)
			return nil, ErrLineTooLong
		}
		return line, nil
	}
}

// DiscardLine drains the remainder of an oversize frame up to the next newline so a
// trusted stream can resync; bounded by limit to avoid unbounded draining.
func DiscardLine(r *bufio.Reader, limit int) error {
	drained := 0
	for {
		frag, err := r.ReadSlice('\n')
		drained += len(frag)
		if drained > limit {
			return ErrLineTooLong
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		return err
	}
}

// RecordBadLine records a malformed JSON frame without exposing counter internals.
func RecordBadLine() { badLines.Add(1) }
