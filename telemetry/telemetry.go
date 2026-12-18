// Package telemetry provides low-level observability hooks for dqlite.
package telemetry

import (
	"errors"
	"sync"
	"time"

	dqlite "github.com/canonical/go-dqlite/v3"
	"github.com/canonical/go-dqlite/v3/app"
)

const (
	// DefaultBufferSize is the default ring buffer capacity (in events) when
	// Options.BufferSize is zero or negative.
	DefaultBufferSize = 1024

	// MaxSQLLen is the maximum number of SQL bytes captured per statement.
	// The C string pool uses 256-byte slots (MaxSQLLen bytes plus NUL).
	MaxSQLLen = 255
)

// ErrClosed is returned by Attach when called on a closed Collector.
var ErrClosed = errors.New("telemetry: collector is closed")

type eventKind uint8

const (
	eventSQLiteStmt eventKind = 1
	eventDropped    eventKind = 2
)

type rawEvent struct {
	kind    eventKind
	stmt    StatementEvent
	dropped uint64
}

// StatementEvent describes a completed SQLite statement executed on a dqlite
// node.
type StatementEvent struct {
	Node            *dqlite.Node  // Node that executed the statement.
	Duration        time.Duration // Statement execution time reported by SQLite.
	PageCacheWrites int32         // Per-statement SQLITE_DBSTATUS_CACHE_WRITE delta.
	PageCacheHits   int32         // Per-statement SQLITE_DBSTATUS_CACHE_HIT delta.
	PageCacheMisses int32         // Per-statement SQLITE_DBSTATUS_CACHE_MISS delta.
	PageCacheSpills int32         // Per-statement SQLITE_DBSTATUS_CACHE_SPILL delta.
	SQL             string        // Statement text (up to MaxSQLLen bytes) if captured; else "".
}

// Options configures a Collector. Zero values pick safe defaults.
type Options struct {
	// BufferSize sets the capacity (in events) of the C ring buffer.
	// Defaults to DefaultBufferSize when <= 0; minimum is 2 (so a writer can
	// emit a dropped-count event alongside the next event).
	BufferSize int

	// CaptureSQL enables copying SQL text into a 1:1 C string pool
	// (BufferSize * 256 bytes). When false, no string pool is allocated and
	// StatementEvent.SQL is always "". Requires OnStatement.
	CaptureSQL bool

	// SlowStatementThreshold, when CaptureSQL is true, restricts SQL capture
	// to statements whose duration is at least this threshold. Zero captures
	// all statements. Requires CaptureSQL.
	SlowStatementThreshold time.Duration

	// OnStatement is called on the collector's consumer goroutine for each
	// drained StatementEvent. If nil, SQLite statement instrumentation is not
	// enabled.
	OnStatement func(StatementEvent)

	// OnDropped is optionally called on the consumer goroutine when the ring
	// buffer reports dropped events. The argument is the number of events
	// dropped in that burst. Requires OnStatement.
	OnDropped func(dropped uint64)
}

// Collector receives low-level telemetry events from dqlite and dispatches
// them to user-supplied hooks.
//
// Each Collector owns a dedicated C ring buffer (plus optional 1:1 string
// pool) and a background consumer goroutine woken via eventfd.
type Collector struct {
	opts Options

	mu       sync.Mutex
	closed   bool
	attached *dqlite.Node

	ring   *eventRing
	doneCh chan struct{}
}

// New creates a Collector. When opts.OnStatement is non-nil, it allocates the
// C ring buffer (and string pool if CaptureSQL is set) and starts the consumer
// goroutine. Instrumentation is enabled when the Collector is attached to a
// dqlite Node.
func New(opts Options) (*Collector, error) {
	if opts.BufferSize <= 0 {
		opts.BufferSize = DefaultBufferSize
	} else if opts.BufferSize < 2 {
		opts.BufferSize = 2
	}

	if opts.OnStatement == nil && (opts.CaptureSQL || opts.SlowStatementThreshold != 0 || opts.OnDropped != nil) {
		return nil, errors.New("telemetry: CaptureSQL, SlowStatementThreshold, and OnDropped require OnStatement")
	}
	if opts.SlowStatementThreshold != 0 && !opts.CaptureSQL {
		return nil, errors.New("telemetry: SlowStatementThreshold requires CaptureSQL")
	}

	c := &Collector{opts: opts}

	if opts.OnStatement != nil {
		thresholdNs := int64(-1)
		if opts.CaptureSQL {
			thresholdNs = opts.SlowStatementThreshold.Nanoseconds()
		}

		ring, err := openEventRing(opts.BufferSize, thresholdNs)
		if err != nil {
			return nil, err
		}
		c.ring = ring
		c.doneCh = make(chan struct{})
		go c.consume()
	}

	return c, nil
}

// Attach associates a dqlite App with this Collector, enabling instrumentation
// on the App's underlying node.
func (c *Collector) Attach(a *app.App) error {
	if a == nil {
		return errors.New("telemetry: app must not be nil")
	}
	return c.AttachNode(a.Node())
}

// AttachNode associates a dqlite Node with this Collector, enabling
// instrumentation directly when not using app.App.
func (c *Collector) AttachNode(node *dqlite.Node) error {
	if node == nil {
		return errors.New("telemetry: node must not be nil")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrClosed
	}
	if c.ring == nil {
		return nil
	}
	if c.attached != nil {
		if c.attached == node {
			return nil
		}
		return errors.New("telemetry: collector already attached to another node")
	}
	if err := c.ring.activate(node); err != nil {
		return err
	}
	c.attached = node
	return nil
}

// Detach removes a previously attached App from this Collector.
func (c *Collector) Detach(a *app.App) error {
	if a == nil {
		return nil
	}
	return c.DetachNode(a.Node())
}

// DetachNode removes a previously attached dqlite Node from this Collector.
func (c *Collector) DetachNode(node *dqlite.Node) error {
	if node == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	if c.ring == nil || c.attached != node {
		return nil
	}
	c.ring.deactivate()
	c.attached = nil
	return nil
}

// Close detaches all nodes, unregisters instrumentation, unblocks the consumer
// goroutine, and releases the ring buffer. Safe to call multiple times.
func (c *Collector) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	ring := c.ring
	if ring != nil && c.attached != nil {
		ring.deactivate()
		c.attached = nil
	}
	c.mu.Unlock()

	if ring == nil {
		return nil
	}

	ring.wake()
	<-c.doneCh
	ring.destroy()
	return nil
}

func (c *Collector) consume() {
	defer close(c.doneCh)

	buf := make([]rawEvent, c.opts.BufferSize)
	for {
		count, err := c.ring.wait()
		if err != nil {
			return
		}
		n := int(count)
		c.ring.drainN(buf[:n], n)
		for i := range n {
			switch buf[i].kind {
			case eventSQLiteStmt:
				c.opts.OnStatement(buf[i].stmt)
			case eventDropped:
				if c.opts.OnDropped != nil {
					c.opts.OnDropped(buf[i].dropped)
				}
			}
		}
	}
}
