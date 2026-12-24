package graft

import (
	"strconv"
	"sync"
	"testing"

	"go.viam.com/test"
)

func TestWriteOOBSkipsStalledListener(t *testing.T) {
	srv := &Server{oobListeners: map[*oobListener]struct{}{}}

	stalled, removeStalled := srv.listenToOOB()
	defer removeStalled()

	healthy, removeHealthy := srv.listenToOOB()
	defer removeHealthy()

	for i := range oobListenerBuffer + 10 {
		data := strconv.Itoa(i)
		written, err := srv.WriteOOB("client", []byte(data))
		test.That(t, err, test.ShouldBeNil)
		test.That(t, written, test.ShouldEqual, len(data))
		test.That(t, string((<-healthy.messages).data), test.ShouldEqual, data)
	}

	test.That(t, len(stalled.messages), test.ShouldEqual, oobListenerBuffer)
	test.That(t, string((<-stalled.messages).data), test.ShouldEqual, "0")
}

// Clients come and go while the daemon writes, so the race detector must see one lock around the listeners.
func TestWriteOOBWhileListenersChange(t *testing.T) {
	srv := &Server{oobListeners: map[*oobListener]struct{}{}}

	var workers sync.WaitGroup

	workers.Go(func() {
		for range 1000 {
			_, remove := srv.listenToOOB()
			remove()
		}
	})
	workers.Go(func() {
		for range 1000 {
			_, err := srv.WriteOOB("client", []byte("message"))
			test.That(t, err, test.ShouldBeNil)
		}
	})
	workers.Wait()

	test.That(t, srv.oobListeners, test.ShouldBeEmpty)
}
