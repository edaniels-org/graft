package graft

import (
	"bytes"
	"io"
	"testing"

	"go.viam.com/test"
)

// chunkReader returns one chunk per Read, like a terminal delivering key presses.
type chunkReader struct{ chunks [][]byte }

func (r *chunkReader) Read(p []byte) (int, error) {
	if len(r.chunks) == 0 {
		return 0, io.EOF
	}

	n := copy(p, r.chunks[0])
	r.chunks = r.chunks[1:]

	return n, nil
}

func TestDetachKeyReader(t *testing.T) {
	for _, tc := range []struct {
		name         string
		chunks       []string
		wantPassed   string
		wantDetached bool
	}{
		{name: "plain input passes", chunks: []string{"hello", "\x1b[A", "\x03"}, wantPassed: "hello\x1b[A\x03"},
		{name: "ctrl-] byte", chunks: []string{"ab", "c\x1dzz", "more"}, wantPassed: "abc", wantDetached: true},
		{name: "kitty encoding", chunks: []string{"x", "\x1b[93;5u"}, wantPassed: "x", wantDetached: true},
		{name: "xterm modifyOtherKeys encoding", chunks: []string{"\x1b[27;5;93~"}, wantDetached: true},
		{name: "first of two encodings", chunks: []string{"x\x1dy\x1b[93;5u"}, wantPassed: "x", wantDetached: true},
		{name: "other ctrl keys pass", chunks: []string{"\x1b[91;5u\x1c"}, wantPassed: "\x1b[91;5u\x1c"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &chunkReader{}
			for _, chunk := range tc.chunks {
				source.chunks = append(source.chunks, []byte(chunk))
			}

			reader := newDetachKeyReader(source)

			var passed bytes.Buffer

			_, err := io.Copy(&passed, reader)
			test.That(t, err, test.ShouldBeNil)
			test.That(t, passed.String(), test.ShouldEqual, tc.wantPassed)

			select {
			case <-reader.detached:
				test.That(t, tc.wantDetached, test.ShouldBeTrue)
			default:
				test.That(t, tc.wantDetached, test.ShouldBeFalse)
			}
		})
	}
}
