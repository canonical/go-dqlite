//go:build !linux || nosqlite3

package telemetry

import (
	"log"
	"os"
	"runtime"
	"sync"

	dqlite "github.com/canonical/go-dqlite/v3"
)

// Stubs for non-Linux platforms and for builds without sqlite3 (nosqlite3).

type eventRing struct {
	wakeOnce sync.Once
	wakeCh   chan struct{}
}

func openEventRing(int, int64) (*eventRing, error) {
	if runtime.GOOS != "linux" {
		log.Printf("dqlite telemetry: unsupported platform %s; telemetry disabled", runtime.GOOS)
	}
	return &eventRing{wakeCh: make(chan struct{})}, nil
}

func (r *eventRing) activate(*dqlite.Node) error { return nil }
func (r *eventRing) deactivate()                 {}

func (r *eventRing) wait() (uint64, error) {
	<-r.wakeCh
	return 0, os.ErrClosed
}

func (r *eventRing) drainN([]rawEvent, int) {}

func (r *eventRing) wake() {
	r.wakeOnce.Do(func() { close(r.wakeCh) })
}

func (r *eventRing) destroy() {}
