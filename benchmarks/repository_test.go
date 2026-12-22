package benchmarks

import (
	"context"
	"fmt"
	"runtime"
	"testing"

	v1 "github.com/adjoeio/djoemo"
	v2 "github.com/adjoeio/djoemo/v2"

	"github.com/adjoeio/djoemo/v2/benchmarks/model"
)

type benchmarkModel interface{ model.Article | model.Account }

type repositoryFixture[T benchmarkModel] struct {
	v1    v1.RepositoryInterface
	v2    *v2.Repository
	wire  *wire
	ctx   context.Context
	table string
	id    string
	want  []T
	item  []byte
	scan  bool
}

func (f *repositoryFixture[T]) keyV1() v1.KeyInterface {
	return v1.Key().WithTableName(f.table).WithHashKeyName("ID").WithHashKey(f.id)
}

func (f *repositoryFixture[T]) keyV2() v2.KeyInterface {
	return v2.Key().WithTableName(f.table).WithHashKeyName("ID").WithHashKey(f.id)
}

func (f *repositoryFixture[T]) putV1() error {
	return f.v1.SaveItemWithContext(f.ctx, f.keyV1(), &f.want[0])
}

func (f *repositoryFixture[T]) putV2() error {
	return f.v2.SaveItemWithContext(f.ctx, f.keyV2(), &f.want[0])
}

func (f *repositoryFixture[T]) readV1() ([]T, error) {
	if !f.scan {
		var row T
		found, err := f.v1.GetItemWithContext(f.ctx, f.keyV1(), &row)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("v1 fixture not found")
		}
		return []T{row}, nil
	}
	it, err := f.v1.ScanIteratorWithContext(f.ctx, f.keyV1(), int64(len(f.want)))
	if err != nil {
		return nil, err
	}
	var rows []T
	for {
		var row T
		if !it.NextItem(&row) {
			break
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (f *repositoryFixture[T]) readV2() ([]T, error) {
	if !f.scan {
		var row T
		found, err := f.v2.GetItemWithContext(f.ctx, f.keyV2(), &row)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("v2 fixture not found")
		}
		return []T{row}, nil
	}
	it, err := f.v2.ScanIteratorWithContext(f.ctx, f.keyV2(), int64(len(f.want)))
	if err != nil {
		return nil, err
	}
	var rows []T
	for {
		var row T
		if !it.NextItem(&row) {
			break
		}
		rows = append(rows, row)
	}
	if err := it.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

func benchmarkReads[T benchmarkModel](b *testing.B, f *repositoryFixture[T]) {
	b.Helper()
	b.StopTimer()
	for _, arm := range []struct {
		name string
		run  func() ([]T, error)
	}{{"impl=v1", f.readV1}, {"impl=v2", f.readV2}} {
		b.Run(arm.name, func(b *testing.B) {
			b.StopTimer()
			// Preflight also runs for each calibrated subbenchmark invocation.
			f.verifyReads(b)
			f.wire.capture, f.wire.request, f.wire.calls = false, nil, 0
			b.ReportAllocs()
			b.SetBytes(int64(len(f.wire.response)))
			var rows []T
			var err error
			b.ResetTimer()
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				rows, err = arm.run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if f.wire.calls != b.N || len(rows) != len(f.want) {
				b.Fatalf("calls=%d want=%d; rows=%d want=%d", f.wire.calls, b.N, len(rows), len(f.want))
			}
			runtime.KeepAlive(rows)
		})
	}
}

func benchmarkPuts[T benchmarkModel](b *testing.B, f *repositoryFixture[T]) {
	b.Helper()
	b.StopTimer()
	for _, arm := range []struct {
		name string
		run  func() error
	}{{"impl=v1", f.putV1}, {"impl=v2", f.putV2}} {
		b.Run(arm.name, func(b *testing.B) {
			b.StopTimer()
			f.verifyPuts(b)
			f.wire.op, f.wire.response = "PutItem", []byte(`{}`)
			f.wire.capture, f.wire.request, f.wire.calls = false, nil, 0
			b.ReportAllocs()
			b.SetBytes(int64(len(f.item)))
			b.ResetTimer()
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				if err := arm.run(); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			if f.wire.calls != b.N {
				b.Fatalf("calls=%d want=%d", f.wire.calls, b.N)
			}
			runtime.KeepAlive(f.want)
		})
	}
}

func BenchmarkArticleGet(b *testing.B) {
	b.StopTimer()
	benchmarkReads(b, newRepositoryFixture(b, model.NewArticle(0), "article"))
}

func BenchmarkAccountGet(b *testing.B) {
	b.StopTimer()
	benchmarkReads(b, newRepositoryFixture(b, model.NewAccount(0), "account"))
}

func BenchmarkArticlePut(b *testing.B) {
	b.StopTimer()
	benchmarkPuts(b, newRepositoryFixture(b, model.NewArticle(0), "article"))
}

func BenchmarkAccountPut(b *testing.B) {
	b.StopTimer()
	benchmarkPuts(b, newRepositoryFixture(b, model.NewAccount(0), "account"))
}

func BenchmarkArticleScan1MiB(b *testing.B) {
	b.StopTimer()
	benchmarkReads(b, newArticleScan(b))
}
