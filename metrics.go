package djoemo

import (
	"context"
	"maps"
	"sync"
	"time"
)

type MetricsInterface interface {
	Record(context.Context, string, KeyInterface, time.Duration, bool)
}

const (
	StatusSuccess = "success"
	StatusFailure = "failure"
	OpCommit      = "commit"
	OpUpdate      = "update"
	OpRead        = "read"
	OpDelete      = "delete"
	labelSource   = "source"
)

type customMetricsLabelsContextKey int

const customLabelsCtxKey customMetricsLabelsContextKey = iota

type customLabels struct {
	sync.RWMutex
	Labels map[string]string
}

func AddMetrics(ctx context.Context, key, value string) context.Context {
	labels, ok := ctx.Value(customLabelsCtxKey).(*customLabels)
	if !ok {
		labels = &customLabels{Labels: make(map[string]string)}
		ctx = context.WithValue(ctx, customLabelsCtxKey, labels)
	}
	labels.Lock()
	defer labels.Unlock()
	labels.Labels[key] = value
	return ctx
}

func WithSourceLabel(ctx context.Context, value string) context.Context {
	return AddMetrics(ctx, labelSource, value)
}

func GetLabelsFromContext(ctx context.Context) map[string]string {
	labels, ok := ctx.Value(customLabelsCtxKey).(*customLabels)
	if !ok {
		return nil
	}
	labels.RLock()
	defer labels.RUnlock()
	return maps.Clone(labels.Labels)
}

// SourceFromContext returns the label set by WithSourceLabel, or "".
func SourceFromContext(ctx context.Context) string {
	labels, ok := ctx.Value(customLabelsCtxKey).(*customLabels)
	if !ok {
		return ""
	}
	labels.RLock()
	defer labels.RUnlock()
	return labels.Labels[labelSource]
}

type Metrics struct{ metrics []MetricsInterface }

func New() *Metrics                            { return &Metrics{} }
func (m *Metrics) Add(metric MetricsInterface) { m.metrics = append(m.metrics, metric) }
func (m *Metrics) Record(ctx context.Context, op string, key KeyInterface, duration time.Duration, success bool) {
	for _, metric := range m.metrics {
		metric.Record(ctx, op, key, duration, success)
	}
}

func (m *Metrics) RecordMultiple(ctx context.Context, op string, keys []KeyInterface, duration time.Duration, success bool) {
	for _, key := range keys {
		m.Record(ctx, op, key, duration, success)
	}
}
