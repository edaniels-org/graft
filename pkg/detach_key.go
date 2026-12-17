package graft

import (
	"bytes"
	"io"
)

// DetachKeyHelp names the key that detaches an interactive graft attachment.
const DetachKeyHelp = "Ctrl-]"

// detachKeySequences are the encodings of Ctrl-] a terminal may send: the plain byte, the
// kitty keyboard protocol form and the xterm modifyOtherKeys form.
var detachKeySequences = [][]byte{
	{0x1d},
	[]byte("\x1b[93;5u"),
	[]byte("\x1b[27;5;93~"),
}

// detachKeyIndex returns the offset of the first detach key in data, or -1.
func detachKeyIndex(data []byte) int {
	first := -1

	for _, seq := range detachKeySequences {
		if idx := bytes.Index(data, seq); idx >= 0 && (first < 0 || idx < first) {
			first = idx
		}
	}

	return first
}

// A detachKeyReader passes terminal input through until the detach key. It then returns the
// bytes before the key with io.EOF and closes detached. Each read is matched on its own, as
// a terminal delivers one key press per read.
type detachKeyReader struct {
	reader   io.Reader
	detached chan struct{}
	done     bool
}

// newDetachKeyReader wraps reader; detached closes when the detach key is read.
func newDetachKeyReader(reader io.Reader) *detachKeyReader {
	return &detachKeyReader{reader: reader, detached: make(chan struct{})}
}

func (r *detachKeyReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}

	n, err := r.reader.Read(p)
	if idx := detachKeyIndex(p[:n]); idx >= 0 {
		r.done = true
		close(r.detached)

		return idx, io.EOF
	}

	return n, err //nolint:wrapcheck // a pass-through reader returns its source's errors as is
}
