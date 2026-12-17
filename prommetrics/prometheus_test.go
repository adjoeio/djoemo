package prommetrics_test

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"

	djoemo "github.com/adjoeio/djoemo/v2"
	"github.com/adjoeio/djoemo/v2/prommetrics"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

type fakeClient struct{ djoemo.Client }

func (fakeClient) GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{}, nil
}

func (fakeClient) BatchWriteItem(context.Context, *dynamodb.BatchWriteItemInput, ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	return &dynamodb.BatchWriteItemOutput{}, nil
}

type recordingLog struct {
	djoemo.LogInterface
	errors *[]string
}

func (l recordingLog) WithContext(context.Context) djoemo.LogInterface { return l }
func (l recordingLog) Error(message string)                            { *l.errors = append(*l.errors, message) }

func testKey() djoemo.KeyInterface {
	return djoemo.Key().WithTableName("Items").WithHashKeyName("ID").WithHashKey("one")
}

type sample struct {
	labels  map[string]string
	count   float64
	buckets int
}

func gather(t *testing.T, registry *prometheus.Registry) map[string][]sample {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string][]sample)
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			s := sample{labels: make(map[string]string)}
			for _, label := range metric.GetLabel() {
				s.labels[label.GetName()] = label.GetValue()
			}
			if family.GetType() == dto.MetricType_HISTOGRAM {
				s.count = float64(metric.GetHistogram().GetSampleCount())
				s.buckets = len(metric.GetHistogram().GetBucket())
			} else {
				s.count = metric.GetCounter().GetValue()
			}
			out[family.GetName()] = append(out[family.GetName()], s)
		}
	}
	return out
}

func TestSourceLabelIsTheApplicationCallSite(t *testing.T) {
	registry := prometheus.NewRegistry()
	repo := djoemo.NewRepository(fakeClient{})
	repo.WithMetrics(prommetrics.New(registry, nil))
	var out struct{ ID string }

	_, _, line, _ := runtime.Caller(0)
	_, getErr := repo.GetItemWithContext(context.Background(), testKey(), &out) // one line below runtime.Caller
	deleteErr := repo.DeleteItemsWithContext(context.Background(), []djoemo.KeyInterface{testKey()})

	if getErr != nil || deleteErr != nil {
		t.Fatalf("get=%v delete=%v", getErr, deleteErr)
	}
	got := gather(t, registry)
	for name, wantLine := range map[string]int{"adjoe_djoemo_read": line + 1, "adjoe_djoemo_delete": line + 2} {
		want := map[string]string{"status": "success", "table": "items", "source": fmt.Sprintf("prometheus_test.go:%d", wantLine)}
		for _, family := range []string{name, name + "_duration_seconds"} {
			if len(got[family]) != 1 || got[family][0].count != 1 || fmt.Sprint(got[family][0].labels) != fmt.Sprint(want) {
				t.Fatalf("%s = %+v, want one sample labelled %v", family, got[family], want)
			}
		}
	}
	if buckets := got["adjoe_djoemo_read_duration_seconds"][0].buckets; buckets != 12 {
		t.Fatalf("default histogram has %d buckets, want 12", buckets)
	}
}

func TestContextSourceAndConfigOverrideDefaults(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := prommetrics.New(registry, &prommetrics.Config{
		Namespace: "app", HistogramBuckets: []float64{0.1, 1}, ConstLabels: prometheus.Labels{"service": "view"},
	})
	ctx := djoemo.WithSourceLabel(context.Background(), "checkout")

	metrics.Record(ctx, djoemo.OpUpdate, nil, 0, false)

	got := gather(t, registry)
	want := map[string]string{"status": "failure", "table": "", "source": "checkout", "service": "view"}
	if len(got["app_update"]) != 1 || fmt.Sprint(got["app_update"][0].labels) != fmt.Sprint(want) {
		t.Fatalf("app_update = %+v, want labels %v", got["app_update"], want)
	}
	if histogram := got["app_update_duration_seconds"]; len(histogram) != 1 || histogram[0].buckets != 2 {
		t.Fatalf("app_update_duration_seconds = %+v, want 2 buckets", histogram)
	}
}

func TestInstancesSharingARegistryShareCollectors(t *testing.T) {
	registry := prometheus.NewRegistry()
	ctx := djoemo.WithSourceLabel(context.Background(), "shared")

	prommetrics.New(registry, nil).Record(ctx, djoemo.OpRead, testKey(), 0, true)
	prommetrics.New(registry, nil).Record(ctx, djoemo.OpRead, testKey(), 0, true)

	if got := gather(t, registry)["adjoe_djoemo_read"]; len(got) != 1 || got[0].count != 2 {
		t.Fatalf("adjoe_djoemo_read = %+v, want one sample counting 2", got)
	}
}

func TestConflictingCollectorIsReportedOnceAndNeverPanics(t *testing.T) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{Namespace: "adjoe", Subsystem: "djoemo", Name: "read"}))
	var logged []string
	metrics := prommetrics.New(registry, &prommetrics.Config{Namespace: "adjoe", Subsystem: "djoemo", Log: recordingLog{errors: &logged}})

	metrics.Record(context.Background(), djoemo.OpRead, testKey(), 0, true)
	metrics.Record(context.Background(), djoemo.OpRead, testKey(), 0, true)

	if len(logged) != 1 || !strings.Contains(logged[0], `"read"`) {
		t.Fatalf("logged %q, want one error naming the operation", logged)
	}
	if _, recorded := gather(t, registry)["adjoe_djoemo_read_duration_seconds"]; recorded {
		t.Fatal("histogram registered although its counter could not be")
	}
}
