package djoemo

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type metricObservation struct {
	ctx     context.Context
	op      string
	key     KeyInterface
	success bool
}

type metricsCapture struct{ observations []metricObservation }

func (m *metricsCapture) Record(ctx context.Context, op string, key KeyInterface, _ time.Duration, success bool) {
	m.observations = append(m.observations, metricObservation{ctx, op, key, success})
}

func TestRepositoryMetricsCaptureFinalError(t *testing.T) {
	apiErr := errors.New("api")
	for _, tc := range []struct {
		name string
		api  error
		want error
	}{
		{"success", nil, nil},
		{"failure", apiErr, apiErr},
		{"condition not met", &types.ConditionalCheckFailedException{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := WithSourceLabel(context.Background(), "metrics test")
			key := updateTestKey()
			client := repositoryTestClient{put: func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
				return &dynamodb.PutItemOutput{}, tc.api
			}}
			repo := NewRepository(client)
			metrics := &metricsCapture{}
			repo.WithMetrics(metrics)

			_, err := repo.ConditionalUpdateWithContext(ctx, key, struct{ ID string }{"one"}, "Version = ?", 1)

			if !errors.Is(err, tc.want) {
				t.Fatalf("error = %v, want %v", err, tc.want)
			}
			want := metricObservation{ctx, OpUpdate, key, tc.want == nil}
			if len(metrics.observations) != 1 || metrics.observations[0] != want {
				t.Fatalf("metrics = %+v, want %+v", metrics.observations, want)
			}
		})
	}
}

func TestBatchMetricsCaptureFinalErrorForEveryKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"success", nil},
		{"failure", errors.New("api")},
	} {
		apiErr := tc.err
		for _, op := range []string{OpRead, OpDelete} {
			t.Run(op+"/"+tc.name, func(t *testing.T) {
				ctx := WithSourceLabel(context.Background(), "batch metrics test")
				keys := batchTestKeys(2)
				client := batchClient{
					get: func(context.Context, *dynamodb.BatchGetItemInput) (*dynamodb.BatchGetItemOutput, error) {
						return &dynamodb.BatchGetItemOutput{}, apiErr
					},
					write: func(context.Context, *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
						return &dynamodb.BatchWriteItemOutput{}, apiErr
					},
				}
				repo := NewRepository(client)
				metrics := &metricsCapture{}
				repo.WithMetrics(metrics)

				var err error
				switch op {
				case OpRead:
					var out []struct{ ID string }
					_, err = repo.BatchGetItemsWithContext(ctx, keys, &out)
				case OpDelete:
					err = repo.DeleteItemsWithContext(ctx, keys)
				}

				if !errors.Is(err, apiErr) {
					t.Fatalf("error = %v, want %v", err, apiErr)
				}
				if len(metrics.observations) != len(keys) {
					t.Fatalf("metrics count = %d, want %d", len(metrics.observations), len(keys))
				}
				for i, key := range keys {
					want := metricObservation{ctx, op, key, apiErr == nil}
					if metrics.observations[i] != want {
						t.Fatalf("metric %d = %+v, want %+v", i, metrics.observations[i], want)
					}
				}
			})
		}
	}
}

func TestSourceLabelFromContext(t *testing.T) {
	t.Run("without labels", func(t *testing.T) {
		ctx := context.Background()
		if got := SourceFromContext(ctx); got != "" {
			t.Fatalf("source = %q, want empty", got)
		}
		if got := GetLabelsFromContext(ctx); got != nil {
			t.Fatalf("labels = %v, want nil", got)
		}
	})
	t.Run("missing key", func(t *testing.T) {
		ctx := AddMetrics(context.Background(), "other", "value")
		if got := SourceFromContext(ctx); got != "" {
			t.Fatalf("source = %q, want empty", got)
		}
	})
	t.Run("current value", func(t *testing.T) {
		ctx := WithSourceLabel(context.Background(), "initial")
		if got := SourceFromContext(ctx); got != "initial" {
			t.Fatalf("source = %q, want initial", got)
		}
		WithSourceLabel(ctx, "updated")
		if got := SourceFromContext(ctx); got != "updated" {
			t.Fatalf("source = %q, want updated", got)
		}
	})
}

func TestGetLabelsFromContextSnapshotIsolation(t *testing.T) {
	ctx := WithSourceLabel(context.Background(), "initial")
	snapshot := GetLabelsFromContext(ctx)
	WithSourceLabel(ctx, "updated")
	if got := snapshot[labelSource]; got != "initial" {
		t.Fatalf("snapshot source = %q, want initial", got)
	}
	snapshot[labelSource] = "snapshot only"
	if got := SourceFromContext(ctx); got != "updated" {
		t.Fatalf("context source = %q, want updated", got)
	}
	if got := GetLabelsFromContext(ctx)[labelSource]; got != "updated" {
		t.Fatalf("fresh snapshot source = %q, want updated", got)
	}
}

func TestMetricsLabelsConcurrentAccess(t *testing.T) {
	ctx := WithSourceLabel(context.Background(), "source")
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			WithSourceLabel(ctx, "source")
		}
	}()
	defer wg.Wait()
	for i := 0; i < 1000; i++ {
		if got := SourceFromContext(ctx); got != "source" {
			t.Fatalf("source = %q, want source", got)
		}
		snapshot := GetLabelsFromContext(ctx)
		snapshot[labelSource] = "snapshot only"
	}
}

func BenchmarkMetricsSourceLabelLookup(b *testing.B) {
	ctx := WithSourceLabel(context.Background(), "benchmark")
	ctx = AddMetrics(ctx, "service", "checkout")
	ctx = AddMetrics(ctx, "operation", "read")
	ctx = AddMetrics(ctx, "environment", "test")

	b.Run("clone", func(b *testing.B) {
		b.ReportAllocs()
		var source string
		for i := 0; i < b.N; i++ {
			source = GetLabelsFromContext(ctx)[labelSource]
		}
		b.StopTimer()
		if source != "benchmark" {
			b.Fatalf("source = %q, want benchmark", source)
		}
	})
	b.Run("direct", func(b *testing.B) {
		b.ReportAllocs()
		var source string
		for i := 0; i < b.N; i++ {
			source = SourceFromContext(ctx)
		}
		b.StopTimer()
		if source != "benchmark" {
			b.Fatalf("source = %q, want benchmark", source)
		}
	})
}
