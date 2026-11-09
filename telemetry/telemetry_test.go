//go:build linux && !nosqlite3

package telemetry_test

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/canonical/go-dqlite/v3/app"
	"github.com/canonical/go-dqlite/v3/telemetry"
	"github.com/canonical/go-dqlite/v3/telemetry/internal/sqlitetest"
)

const fakeDqliteVFS = "dqlite-424242"

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for telemetry events")
		}
		time.Sleep(time.Millisecond)
	}
}

func newTestApp(t *testing.T) *app.App {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	a, err := app.New(t.TempDir(), app.WithAddress(addr))
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Errorf("app.Close: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := a.Ready(ctx); err != nil {
		t.Fatalf("app.Ready: %v", err)
	}
	return a
}

func openAppDB(t *testing.T, a *app.App, name string) (*sql.DB, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	db, err := a.Open(ctx, name)
	if err != nil {
		t.Fatalf("app.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("db.Close: %v", err)
		}
	})
	return db, ctx
}

func TestVFSFiltering(t *testing.T) {
	var mu sync.Mutex
	var events []telemetry.StatementEvent

	a := newTestApp(t)

	// Non-dqlite VFS names must never be considered dqlite VFSes.
	invalidVFS := []string{
		"dqlite-0",
		"dqlite-01",
		"dqlite--1",
		"dqlite-",
		"dqlite-abc",
		"dqlite-1a",
		"other-dqlite-1",
	}
	for _, name := range invalidVFS {
		sqlitetest.RegisterVFS(t, name)
	}

	col, err := telemetry.New(telemetry.Options{
		BufferSize: 128,
		CaptureSQL: true,
		OnStatement: func(ev telemetry.StatementEvent) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := col.AttachNode(a.Node()); err != nil {
		t.Fatalf("AttachNode: %v", err)
	}

	for _, name := range invalidVFS {
		db := sqlitetest.OpenWithVFS(t, filepath.Join(t.TempDir(), "ignored.db"), name)
		db.Exec(t, "CREATE TABLE t (x INTEGER);")
		db.Close()
	}

	// Default in-memory connection must also be ignored.
	memDB := sqlitetest.Open(t)
	memDB.Exec(t, "CREATE TABLE t (x INTEGER);")
	memDB.Close()

	// Another valid dqlite VFS registered after pairing must not be
	// instrumented by this collector.
	sqlitetest.RegisterVFS(t, fakeDqliteVFS)
	dbFake := sqlitetest.OpenWithVFS(t, filepath.Join(t.TempDir(), "fake.db"), fakeDqliteVFS)
	dbFake.Exec(t, "SELECT 1;")
	dbFake.Close()

	// The paired node VFS must be instrumented.
	db, ctx := openAppDB(t, a, "telemetry_vfs.db")
	if _, err := db.ExecContext(ctx, "CREATE TABLE t (x INTEGER)"); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO t VALUES (1), (2)"); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM t").Scan(&count); err != nil {
		t.Fatalf("SELECT: %v", err)
	}

	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) >= 3
	})

	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	if len(events) < 3 {
		t.Fatalf("got %d events, want >= 3", len(events))
	}

	var seenCache, seenSQL int
	for _, ev := range events {
		if ev.Node != a.Node() {
			t.Errorf("unexpected event Node = %p, want %p", ev.Node, a.Node())
		}
		if ev.Node != nil && ev.Node.ID() != a.ID() {
			t.Errorf("event Node.ID() = %d, want %d", ev.Node.ID(), a.ID())
		}
		if ev.PageCacheWrites+ev.PageCacheHits+ev.PageCacheMisses > 0 {
			seenCache++
		}
		if ev.SQL != "" {
			seenSQL++
		}
	}
	if seenCache == 0 {
		t.Errorf("expected non-zero page-cache stats")
	}
	if seenSQL < 3 {
		t.Errorf("expected captured SQL on statements, got %d", seenSQL)
	}
}

func TestSlowStatementThresholdAndTruncation(t *testing.T) {
	var mu sync.Mutex
	var events []telemetry.StatementEvent

	a := newTestApp(t)

	col, err := telemetry.New(telemetry.Options{
		BufferSize:             64,
		CaptureSQL:             true,
		SlowStatementThreshold: time.Millisecond,
		OnStatement: func(ev telemetry.StatementEvent) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := col.AttachNode(a.Node()); err != nil {
		t.Fatalf("AttachNode: %v", err)
	}

	db, ctx := openAppDB(t, a, "slow.db")

	var one int
	if err := db.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		t.Fatalf("SELECT 1: %v", err)
	}

	pad := strings.Repeat("a", telemetry.MaxSQLLen+200)
	slowSQL := fmt.Sprintf("WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x < 500000) SELECT count(*), '%s' FROM cnt", pad)
	if err := db.QueryRowContext(ctx, slowSQL).Scan(&one, new(string)); err != nil {
		t.Fatalf("slow query: %v", err)
	}

	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		var fastNoSQL, slowTruncated bool
		for _, ev := range events {
			if ev.Duration < time.Millisecond && ev.SQL == "" {
				fastNoSQL = true
			}
			if ev.Duration >= time.Millisecond && len(ev.SQL) == telemetry.MaxSQLLen &&
				strings.HasPrefix(ev.SQL, "WITH RECURSIVE") {
				slowTruncated = true
			}
		}
		return fastNoSQL && slowTruncated
	})

	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	var fastNoSQL, slowTruncated int
	for _, ev := range events {
		if ev.Duration < time.Millisecond {
			if ev.SQL != "" {
				t.Errorf("fast query (dur=%v) unexpectedly captured SQL: %q", ev.Duration, ev.SQL)
			}
			fastNoSQL++
		} else if strings.HasPrefix(ev.SQL, "WITH RECURSIVE") {
			if len(ev.SQL) != telemetry.MaxSQLLen {
				t.Errorf("slow query SQL len = %d, want truncated %d", len(ev.SQL), telemetry.MaxSQLLen)
			}
			slowTruncated++
		}
	}
	if fastNoSQL == 0 {
		t.Errorf("expected at least one fast query without SQL")
	}
	if slowTruncated == 0 {
		t.Errorf("expected at least one slow query with truncated SQL")
	}
}

func TestRingBufferDropsEmittedAsEvent(t *testing.T) {
	block := make(chan struct{})
	firstSeen := make(chan struct{})
	droppedCh := make(chan uint64, 8)
	var once sync.Once
	var received atomic.Int64
	var dropNotified atomic.Uint64

	a := newTestApp(t)

	col, err := telemetry.New(telemetry.Options{
		BufferSize: 4,
		OnStatement: func(ev telemetry.StatementEvent) {
			once.Do(func() {
				close(firstSeen)
				<-block
			})
			received.Add(1)
		},
		OnDropped: func(n uint64) {
			dropNotified.Add(n)
			select {
			case droppedCh <- n:
			default:
			}
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := col.AttachNode(a.Node()); err != nil {
		t.Fatalf("AttachNode: %v", err)
	}

	db, ctx := openAppDB(t, a, "drop.db")

	var one int
	if err := db.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
		t.Fatalf("SELECT 1: %v", err)
	}
	select {
	case <-firstSeen:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for first statement event")
	}

	// Overflow the 4-slot ring buffer while consumer is blocked.
	for range 40 {
		if err := db.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil {
			t.Fatalf("SELECT 1: %v", err)
		}
	}

	// Unblock consumer; once space frees up, the next statement must emit a
	// DROPPED event + the statement event while the collector is still running.
	close(block)

	deadline := time.Now().Add(2 * time.Second)
	for received.Load() < 5 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	if err := db.QueryRowContext(ctx, "SELECT 2").Scan(&one); err != nil {
		t.Fatalf("SELECT 2: %v", err)
	}

	select {
	case n := <-droppedCh:
		if n == 0 {
			t.Fatalf("expected non-zero DROPPED event before Close")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for live DROPPED event")
	}

	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if dropNotified.Load() == 0 {
		t.Fatalf("expected dropped > 0")
	}
}

func TestMultipleVFSFails(t *testing.T) {
	a := newTestApp(t)
	sqlitetest.RegisterVFS(t, fakeDqliteVFS)

	col, err := telemetry.New(telemetry.Options{
		OnStatement: func(telemetry.StatementEvent) {},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer col.Close()

	if err := col.AttachNode(a.Node()); err == nil {
		t.Fatalf("AttachNode with multiple dqlite VFSes succeeded, want error")
	}
}

func TestSecondCollectorFailsAndRestarts(t *testing.T) {
	a := newTestApp(t)

	c1, err := telemetry.New(telemetry.Options{
		OnStatement: func(telemetry.StatementEvent) {},
	})
	if err != nil {
		t.Fatalf("New c1: %v", err)
	}
	if err := c1.AttachNode(a.Node()); err != nil {
		t.Fatalf("AttachNode c1: %v", err)
	}

	c2, err := telemetry.New(telemetry.Options{
		OnStatement: func(telemetry.StatementEvent) {},
	})
	if err != nil {
		t.Fatalf("New c2: %v", err)
	}
	defer c2.Close()

	if err := c2.AttachNode(a.Node()); err == nil {
		t.Fatalf("AttachNode c2 succeeded while node already active, want error")
	}

	if err := c1.Close(); err != nil {
		t.Fatalf("Close c1: %v", err)
	}

	if err := c2.AttachNode(a.Node()); err != nil {
		t.Fatalf("AttachNode c2 after Close: %v", err)
	}
}

func TestAppIntegration(t *testing.T) {
	var mu sync.Mutex
	var events []telemetry.StatementEvent

	a := newTestApp(t)

	col, err := telemetry.New(telemetry.Options{
		BufferSize: 512,
		CaptureSQL: true,
		OnStatement: func(ev telemetry.StatementEvent) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer col.Close()

	if err := col.Attach(a); err != nil {
		t.Fatalf("Attach: %v", err)
	}

	db, ctx := openAppDB(t, a, "telemetry_test.db")

	if _, err := db.ExecContext(ctx, "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO items (name) VALUES ('hello')"); err != nil {
		t.Fatalf("INSERT: %v", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM items").Scan(&count); err != nil {
		t.Fatalf("SELECT: %v", err)
	}
	if count != 1 {
		t.Fatalf("count = %d, want 1", count)
	}

	waitFor(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		var foundInsert, foundSelect bool
		for _, ev := range events {
			if strings.Contains(ev.SQL, "INSERT INTO items") {
				foundInsert = true
			}
			if strings.Contains(ev.SQL, "SELECT count(*) FROM items") {
				foundSelect = true
			}
		}
		return foundInsert && foundSelect
	})

	if err := col.Detach(a); err != nil {
		t.Fatalf("Detach: %v", err)
	}
	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	if len(events) == 0 {
		t.Fatalf("expected statement events from real dqlite App, got 0")
	}
	for _, ev := range events {
		if ev.Node != a.Node() {
			t.Errorf("event Node = %p, want %p", ev.Node, a.Node())
		}
	}
}
