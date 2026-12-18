// Package otel provides a reference OpenTelemetry adapter for
// github.com/canonical/go-dqlite/v3/telemetry.
package otel

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/metric"

	"github.com/canonical/go-dqlite/v3/telemetry"
)

const (
	scopeName = "github.com/canonical/go-dqlite/v3/telemetry/otel"

	// DefaultSlowQueryThreshold is used when Options.SlowQueryThreshold is 0.
	DefaultSlowQueryThreshold = 250 * time.Millisecond
)

// Options configures the OpenTelemetry reference adapter.
type Options struct {
	// MeterProvider supplies SQLite counters and histograms.
	// Defaults to otel.GetMeterProvider().
	MeterProvider metric.MeterProvider

	// LoggerProvider emits slow-query log records.
	// Defaults to global.GetLoggerProvider().
	LoggerProvider log.LoggerProvider

	// SlowQueryThreshold is the duration above which a statement is counted as
	// slow and emitted as a log record with its SQL text.
	//   0 : defaults to DefaultSlowQueryThreshold (250ms)
	// < 0 : disables slow-query alerts and SQL capture
	SlowQueryThreshold time.Duration

	// BufferSize sets telemetry.Options.BufferSize (0 = default).
	BufferSize int

	// Attributes are appended to every emitted metric observation and log record.
	Attributes []attribute.KeyValue
}

// NewOptions builds a telemetry.Options pre-wired to record OpenTelemetry
// metrics and slow-query logs. Callers may modify the returned struct (for
// example, to attach OnDropped) before passing it to telemetry.New.
func NewOptions(opts Options) (telemetry.Options, error) {
	mp := opts.MeterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	lp := opts.LoggerProvider
	if lp == nil {
		lp = global.GetLoggerProvider()
	}

	slowThreshold := opts.SlowQueryThreshold
	if slowThreshold == 0 {
		slowThreshold = DefaultSlowQueryThreshold
	}

	meter := mp.Meter(scopeName, metric.WithInstrumentationVersion("0.0.1"))
	inst, err := buildInstruments(meter, lp.Logger(scopeName), slowThreshold, opts.Attributes)
	if err != nil {
		return telemetry.Options{}, err
	}

	out := telemetry.Options{
		BufferSize:  opts.BufferSize,
		OnStatement: inst.record,
	}
	if slowThreshold > 0 {
		out.CaptureSQL = true
		out.SlowStatementThreshold = slowThreshold
	}
	return out, nil
}

type instruments struct {
	pageCacheWrites metric.Int64Counter
	pageCacheHits   metric.Int64Counter
	pageCacheMisses metric.Int64Counter
	pageCacheSpills metric.Int64Counter
	queries         metric.Int64Counter
	queryDuration   metric.Float64Histogram
	slowQueries     metric.Int64Counter
	logger          log.Logger
	slowThreshold   time.Duration

	baseOpt  metric.MeasurementOption
	baseAttr []attribute.KeyValue
}

func buildInstruments(meter metric.Meter, logger log.Logger, slowThreshold time.Duration, extra []attribute.KeyValue) (*instruments, error) {
	baseAttr := append([]attribute.KeyValue(nil), extra...)

	i := &instruments{
		logger:        logger,
		slowThreshold: slowThreshold,
		baseOpt:       metric.WithAttributes(extra...),
		baseAttr:      baseAttr,
	}

	var err, e error

	i.pageCacheWrites, e = meter.Int64Counter("sqlite.page_cache.writes",
		metric.WithUnit("{write}"),
		metric.WithDescription("Number of pages written to the SQLite page cache."))
	err = errors.Join(err, e)

	i.pageCacheHits, e = meter.Int64Counter("sqlite.page_cache.hits",
		metric.WithUnit("{hit}"),
		metric.WithDescription("Number of SQLite page cache lookups served from the cache."))
	err = errors.Join(err, e)

	i.pageCacheMisses, e = meter.Int64Counter("sqlite.page_cache.misses",
		metric.WithUnit("{miss}"),
		metric.WithDescription("Number of SQLite page cache lookups that missed."))
	err = errors.Join(err, e)

	i.pageCacheSpills, e = meter.Int64Counter("sqlite.page_cache.spills",
		metric.WithUnit("{spill}"),
		metric.WithDescription("Number of SQLite page cache spills."))
	err = errors.Join(err, e)

	i.queries, e = meter.Int64Counter("sqlite.queries",
		metric.WithUnit("{query}"),
		metric.WithDescription("Number of SQLite statements executed, by read/write mode."))
	err = errors.Join(err, e)

	i.queryDuration, e = meter.Float64Histogram("sqlite.query.duration",
		metric.WithUnit("ms"),
		metric.WithDescription("Duration of SQLite statements, by read/write mode."))
	err = errors.Join(err, e)

	i.slowQueries, e = meter.Int64Counter("sqlite.slow_queries",
		metric.WithUnit("{query}"),
		metric.WithDescription("Number of SQLite statements that exceeded the slow-query threshold."))
	err = errors.Join(err, e)

	return i, err
}

func (i *instruments) record(ev telemetry.StatementEvent) {
	ctx := context.Background()

	if ev.PageCacheWrites != 0 {
		i.pageCacheWrites.Add(ctx, int64(ev.PageCacheWrites), i.baseOpt)
	}
	if ev.PageCacheHits != 0 {
		i.pageCacheHits.Add(ctx, int64(ev.PageCacheHits), i.baseOpt)
	}
	if ev.PageCacheMisses != 0 {
		i.pageCacheMisses.Add(ctx, int64(ev.PageCacheMisses), i.baseOpt)
	}
	if ev.PageCacheSpills != 0 {
		i.pageCacheSpills.Add(ctx, int64(ev.PageCacheSpills), i.baseOpt)
	}

	i.queries.Add(ctx, 1, i.baseOpt)
	i.queryDuration.Record(ctx, float64(ev.Duration)/float64(time.Millisecond), i.baseOpt)

	if i.slowThreshold > 0 && ev.Duration >= i.slowThreshold {
		i.slowQueries.Add(ctx, 1, i.baseOpt)
		i.emitSlowQuery(ctx, ev)
	}
}

func (i *instruments) emitSlowQuery(ctx context.Context, ev telemetry.StatementEvent) {
	if i.logger == nil {
		return
	}
	now := time.Now()
	var r log.Record
	r.SetTimestamp(now)
	r.SetObservedTimestamp(now)
	r.SetEventName("sqlite.slow_query")
	r.SetSeverity(log.SeverityWarn)
	r.SetBody(attribute.StringValue("SQLite statement exceeded the slow-query threshold"))
	r.AddAttributes(
		attribute.String("sqlite.query", ev.SQL),
		attribute.Int64("sqlite.duration_ns", ev.Duration.Nanoseconds()),
		attribute.Int64("sqlite.duration_ms", ev.Duration.Milliseconds()),
		attribute.Int64("sqlite.threshold_ns", i.slowThreshold.Nanoseconds()),
	)
	if ev.Node != nil {
		r.AddAttributes(attribute.Int64("dqlite.node_id", int64(ev.Node.ID())))
	}
	if len(i.baseAttr) > 0 {
		r.AddAttributes(i.baseAttr...)
	}
	i.logger.Emit(ctx, r)
}
