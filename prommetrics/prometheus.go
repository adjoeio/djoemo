package prommetrics

import (
	"context"
	"errors"
	"fmt"
	"path"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/adjoeio/djoemo/v2"
)

const (
	statusLabel = "status"
	tableLabel  = "table"
	sourceLabel = "source"
)

var labelNames = []string{statusLabel, tableLabel, sourceLabel}

// Config names and shapes the collectors.
type Config struct {
	Namespace string
	Subsystem string
	// HistogramBuckets are upper bounds in seconds. Empty selects 1ms to ~24s.
	HistogramBuckets []float64
	ConstLabels      prometheus.Labels
	// Log receives collector registration failures and recovered panics.
	Log djoemo.LogInterface
}

// DefaultConfig matches the collector names of djoemo v1.
func DefaultConfig() *Config {
	return &Config{
		Namespace:        "adjoe",
		Subsystem:        "djoemo",
		HistogramBuckets: prometheus.ExponentialBuckets(0.001, 2.5, 12),
		Log:              djoemo.NewNopLog(),
	}
}

type collectors struct {
	count    *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// Metrics implements djoemo.MetricsInterface.
type Metrics struct {
	registerer prometheus.Registerer
	cfg        Config
	mu         sync.RWMutex
	// A nil entry marks an operation whose collectors could not be registered.
	operations map[string]*collectors
}

var _ djoemo.MetricsInterface = (*Metrics)(nil)

// New returns metrics registered lazily on registerer, one counter and one
// histogram per operation. Several instances may share a registerer. A nil cfg
// selects DefaultConfig.
func New(registerer prometheus.Registerer, cfg *Config) *Metrics {
	if cfg == nil {
		cfg = DefaultConfig()
	}
	m := &Metrics{registerer: registerer, cfg: *cfg, operations: make(map[string]*collectors)}
	if len(m.cfg.HistogramBuckets) == 0 {
		m.cfg.HistogramBuckets = prometheus.ExponentialBuckets(0.001, 2.5, 12)
	}
	if m.cfg.Log == nil {
		m.cfg.Log = djoemo.NewNopLog()
	}
	return m
}

// Record never fails the DynamoDB operation it observes: a collector that
// cannot be registered is reported once and its observations are dropped.
func (m *Metrics) Record(ctx context.Context, operation string, key djoemo.KeyInterface, duration time.Duration, success bool) {
	defer func() {
		if r := recover(); r != nil {
			m.cfg.Log.WithContext(ctx).Error(fmt.Sprintf("djoemo prometheus metrics: recovered panic for operation %q: %v", operation, r))
		}
	}()
	c := m.collectors(ctx, operation)
	if c == nil {
		return
	}
	status := djoemo.StatusFailure
	if success {
		status = djoemo.StatusSuccess
	}
	table := ""
	if key != nil {
		table = strings.ToLower(key.TableName())
	}
	source := djoemo.SourceFromContext(ctx)
	if source == "" {
		source = externalCaller()
	}
	c.count.WithLabelValues(status, table, source).Inc()
	c.duration.WithLabelValues(status, table, source).Observe(duration.Seconds())
}

func (m *Metrics) collectors(ctx context.Context, operation string) *collectors {
	m.mu.RLock()
	c, known := m.operations[operation]
	m.mu.RUnlock()
	if known {
		return c
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, known = m.operations[operation]; known {
		return c
	}
	c, err := m.register(operation)
	if err != nil {
		m.cfg.Log.WithContext(ctx).Error(fmt.Sprintf("djoemo prometheus metrics: operation %q is not recorded: %v", operation, err))
	}
	m.operations[operation] = c
	return c
}

func (m *Metrics) register(operation string) (*collectors, error) {
	name := strings.ToLower(operation)
	count, err := registered(m.registerer, prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: m.cfg.Namespace, Subsystem: m.cfg.Subsystem, Name: name,
		Help: "counter for function " + operation, ConstLabels: m.cfg.ConstLabels,
	}, labelNames))
	if err != nil {
		return nil, err
	}
	duration, err := registered(m.registerer, prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: m.cfg.Namespace, Subsystem: m.cfg.Subsystem, Name: name + "_duration_seconds",
		Help: "histogram duration for function " + operation + " in seconds", ConstLabels: m.cfg.ConstLabels,
		Buckets: m.cfg.HistogramBuckets,
	}, labelNames))
	if err != nil {
		return nil, err
	}
	return &collectors{count: count, duration: duration}, nil
}

// registered returns collector, or the equal collector another repository
// already registered under the same name.
func registered[C prometheus.Collector](registerer prometheus.Registerer, collector C) (C, error) {
	err := registerer.Register(collector)
	if err == nil {
		return collector, nil
	}
	var zero C
	var already prometheus.AlreadyRegisteredError
	if !errors.As(err, &already) {
		return zero, err
	}
	existing, ok := already.ExistingCollector.(C)
	if !ok {
		return zero, fmt.Errorf("%w: existing collector is a %T", err, already.ExistingCollector)
	}
	return existing, nil
}

// libraryRoot is the directory of the djoemo module on disk, the parent of this
// package. Comparing directories rather than package paths keeps working under
// replace directives, vendoring, and copies of the library in another module.
var libraryRoot = func() string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return ""
	}
	return path.Dir(path.Dir(file))
}()

// externalCaller returns "file.go:line" of the first frame outside the library:
// the application code that started the DynamoDB operation.
func externalCaller() string {
	var pcs [24]uintptr
	// Skip runtime.Callers, externalCaller and Record.
	frames := runtime.CallersFrames(pcs[:runtime.Callers(3, pcs[:])])
	for {
		frame, more := frames.Next()
		if frame.File != "" && !libraryFrame(frame.File) {
			return fmt.Sprintf("%s:%d", path.Base(frame.File), frame.Line)
		}
		if !more {
			return "unknown"
		}
	}
}

func libraryFrame(file string) bool {
	if libraryRoot == "" || strings.HasSuffix(file, "_test.go") {
		return false
	}
	dir := path.Dir(file)
	return dir == libraryRoot || strings.HasPrefix(dir, libraryRoot+"/")
}
