package otel_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	lognoop "go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"

	"github.com/canonical/go-dqlite/v3/telemetry"
	dqliteotel "github.com/canonical/go-dqlite/v3/telemetry/otel"
)

func TestNewOptionsEmitsMetricsAndSlowLogs(t *testing.T) {
	rec := &recorder{}

	opts, err := dqliteotel.NewOptions(dqliteotel.Options{
		MeterProvider:      &stubMeterProvider{rec: rec},
		LoggerProvider:     &stubLoggerProvider{rec: rec},
		SlowQueryThreshold: 5 * time.Millisecond,
		BufferSize:         512,
		Attributes:         []attribute.KeyValue{attribute.String("node", "n1")},
	})
	if err != nil {
		t.Fatalf("NewOptions: %v", err)
	}
	if opts.BufferSize != 512 {
		t.Errorf("BufferSize = %d, want 512", opts.BufferSize)
	}
	if !opts.CaptureSQL || opts.SlowStatementThreshold != 5*time.Millisecond {
		t.Errorf("CaptureSQL=%v threshold=%v, want true / 5ms", opts.CaptureSQL, opts.SlowStatementThreshold)
	}

	// Fast event — should record metrics, not slow-query alerts.
	opts.OnStatement(telemetry.StatementEvent{
		Duration:        500 * time.Microsecond,
		PageCacheWrites: 2,
		PageCacheHits:   10,
	})
	// Slow event — should record metrics + slow query counter + log record.
	opts.OnStatement(telemetry.StatementEvent{
		Duration:        12 * time.Millisecond,
		PageCacheHits:   4,
		PageCacheMisses: 1,
		SQL:             "SELECT * FROM big_table",
	})

	if got := rec.counterTotal("sqlite.queries"); got != 2 {
		t.Errorf("sqlite.queries = %d, want 2", got)
	}
	if got := rec.counterTotal("sqlite.page_cache.writes"); got != 2 {
		t.Errorf("sqlite.page_cache.writes = %d, want 2", got)
	}
	if got := rec.counterTotal("sqlite.page_cache.hits"); got != 14 {
		t.Errorf("sqlite.page_cache.hits = %d, want 14", got)
	}
	if got := rec.counterTotal("sqlite.page_cache.misses"); got != 1 {
		t.Errorf("sqlite.page_cache.misses = %d, want 1", got)
	}
	if got := rec.histCount("sqlite.query.duration"); got != 2 {
		t.Errorf("sqlite.query.duration count = %d, want 2", got)
	}
	if got := rec.counterTotal("sqlite.slow_queries"); got != 1 {
		t.Errorf("sqlite.slow_queries = %d, want 1", got)
	}
	if got := rec.logCount(); got != 1 {
		t.Errorf("slow-query log count = %d, want 1", got)
	}
}

func TestDisableSlowQueries(t *testing.T) {
	rec := &recorder{}
	opts, err := dqliteotel.NewOptions(dqliteotel.Options{
		MeterProvider:      &stubMeterProvider{rec: rec},
		LoggerProvider:     &stubLoggerProvider{rec: rec},
		SlowQueryThreshold: -1,
	})
	if err != nil {
		t.Fatalf("NewOptions: %v", err)
	}
	if opts.CaptureSQL {
		t.Errorf("expected CaptureSQL=false when SlowQueryThreshold < 0")
	}
	opts.OnStatement(telemetry.StatementEvent{
		Duration: time.Second,
	})
	if got := rec.counterTotal("sqlite.slow_queries"); got != 0 {
		t.Errorf("sqlite.slow_queries = %d, want 0", got)
	}
	if got := rec.logCount(); got != 0 {
		t.Errorf("logs = %d, want 0", got)
	}
}

// --- lightweight OTel recording doubles ---

type counterObs struct {
	name  string
	incr  int64
	attrs attribute.Set
}

type histObs struct {
	name  string
	val   float64
	attrs attribute.Set
}

type recorder struct {
	mu       sync.Mutex
	counters []counterObs
	hist     []histObs
	logs     []log.Record
}

func (r *recorder) addCounter(name string, incr int64, attrs attribute.Set) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters = append(r.counters, counterObs{name, incr, attrs})
}

func (r *recorder) addHist(name string, val float64, attrs attribute.Set) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hist = append(r.hist, histObs{name, val, attrs})
}

func (r *recorder) addLog(rec log.Record) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, rec)
}

func (r *recorder) counterTotal(name string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for _, o := range r.counters {
		if o.name == name {
			total += o.incr
		}
	}
	return total
}

func (r *recorder) histCount(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, o := range r.hist {
		if o.name == name {
			n++
		}
	}
	return n
}

func (r *recorder) logCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.logs)
}

type stubMeterProvider struct {
	metricnoop.MeterProvider
	rec *recorder
}

func (p *stubMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return &stubMeter{rec: p.rec}
}

type stubMeter struct {
	metricnoop.Meter
	rec *recorder
}

func (m *stubMeter) Int64Counter(name string, _ ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return &stubCounter{rec: m.rec, name: name}, nil
}

func (m *stubMeter) Float64Histogram(name string, _ ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return &stubHistogram{rec: m.rec, name: name}, nil
}

type stubCounter struct {
	metricnoop.Int64Counter
	rec  *recorder
	name string
}

func (c *stubCounter) Add(_ context.Context, incr int64, opts ...metric.AddOption) {
	attrs := metric.NewAddConfig(opts).Attributes()
	c.rec.addCounter(c.name, incr, attrs)
}

type stubHistogram struct {
	metricnoop.Float64Histogram
	rec  *recorder
	name string
}

func (h *stubHistogram) Record(_ context.Context, val float64, opts ...metric.RecordOption) {
	attrs := metric.NewRecordConfig(opts).Attributes()
	h.rec.addHist(h.name, val, attrs)
}

type stubLoggerProvider struct {
	lognoop.LoggerProvider
	rec *recorder
}

func (p *stubLoggerProvider) Logger(string, ...log.LoggerOption) log.Logger {
	return &stubLogger{rec: p.rec}
}

type stubLogger struct {
	lognoop.Logger
	rec *recorder
}

func (l *stubLogger) Emit(_ context.Context, r log.Record) {
	l.rec.addLog(r)
}
