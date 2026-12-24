package main

import (
	"os"
	"path/filepath"
	"testing"

	"go.viam.com/test"
)

func TestFollowDaemonLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "error.log")

	const maxBytes = 10

	// Two daemons on one host share a log.
	first, err := openDaemonLog(path, maxBytes)
	test.That(t, err, test.ShouldBeNil)

	defer first.Close()

	second, err := openDaemonLog(path, maxBytes)
	test.That(t, err, test.ShouldBeNil)

	defer second.Close()

	write := func(stream *os.File, data string) {
		t.Helper()

		_, writeErr := stream.WriteString(data)
		test.That(t, writeErr, test.ShouldBeNil)
	}
	expectLogs := func(current, previous string) {
		t.Helper()

		data, readErr := os.ReadFile(path)
		test.That(t, readErr, test.ShouldBeNil)
		test.That(t, string(data), test.ShouldEqual, current)

		data, readErr = os.ReadFile(path + ".1")
		if previous == "" {
			test.That(t, os.IsNotExist(readErr), test.ShouldBeTrue)

			return
		}

		test.That(t, readErr, test.ShouldBeNil)
		test.That(t, string(data), test.ShouldEqual, previous)
	}

	write(first, "0123456789")
	test.That(t, followDaemonLog(first, path, maxBytes), test.ShouldBeNil)
	write(first, "+")
	expectLogs("0123456789+", "")

	test.That(t, followDaemonLog(first, path, maxBytes), test.ShouldBeNil)
	write(first, "a")
	expectLogs("a", "0123456789+")

	// The second daemon still writes to the log that the first one moved, until its own check.
	test.That(t, followDaemonLog(second, path, maxBytes), test.ShouldBeNil)
	write(second, "b")
	expectLogs("ab", "0123456789+")

	// A restarted daemon keeps what the last one wrote.
	restarted, err := openDaemonLog(path, maxBytes)
	test.That(t, err, test.ShouldBeNil)

	defer restarted.Close()

	write(restarted, "c")
	expectLogs("abc", "0123456789+")
}
