package benchmarks

import (
	"reflect"
	"runtime"
	"testing"

	v2 "github.com/adjoeio/djoemo/v2"
	"github.com/adjoeio/djoemo/v2/benchmarks/model"
	"github.com/guregu/dynamo"
)

// Preflight checks the complete models before either mapping arm is timed.
// Repository parity separately checks the SDKs' complete wire attributes.
func mappingOperations[T benchmarkModel](tb testing.TB, value T) []mappingOperation {
	tb.Helper()
	codec := v2.NewCachedCodec(nil)
	itemV1, err := dynamo.MarshalItem(&value)
	if err != nil {
		tb.Fatal(err)
	}
	itemV2, err := codec.EncodeItem(&value)
	if err != nil {
		tb.Fatal(err)
	}
	return []mappingOperation{
		{name: "Encode/impl=v1", run: func() (any, error) {
			return dynamo.MarshalItem(&value)
		}},
		{name: "Encode/impl=v2", run: func() (any, error) {
			return codec.EncodeItem(&value)
		}},
		{name: "Decode/impl=v1", run: func() (any, error) {
			var row T
			err := dynamo.UnmarshalItem(itemV1, &row)
			return &row, err
		}},
		{name: "Decode/impl=v2", run: func() (any, error) {
			var row T
			err := codec.DecodeItem(itemV2, &row)
			return &row, err
		}},
	}
}

type mappingOperation struct {
	name string
	run  func() (any, error)
}

func verifyMapping[T benchmarkModel](tb testing.TB, value T) []mappingOperation {
	tb.Helper()
	operations := mappingOperations(tb, value)
	for _, op := range operations {
		result, err := op.run()
		if err != nil {
			tb.Fatalf("%s: %v", op.name, err)
		}
		if row, ok := result.(*T); ok && !reflect.DeepEqual(*row, value) {
			tb.Fatalf("%s decoded output differs:\ngot: %#v\nwant: %#v", op.name, *row, value)
		}
	}
	return operations
}

func TestMappingParity(t *testing.T) {
	t.Run("Article", func(t *testing.T) {
		verifyMapping(t, model.NewArticle(0))
	})
	t.Run("Account", func(t *testing.T) {
		verifyMapping(t, model.NewAccount(0))
	})
}

func benchmarkMappingModel[T benchmarkModel](b *testing.B, value T) {
	b.Helper()
	b.StopTimer()
	operations := verifyMapping(b, value)
	for _, op := range operations {
		b.Run(reflect.TypeOf(value).Name()+op.name, func(b *testing.B) {
			b.ReportAllocs()
			var result any
			var err error
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				result, err = op.run()
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			runtime.KeepAlive(result)
		})
	}
}

func BenchmarkMapping(b *testing.B) {
	b.StopTimer()
	benchmarkMappingModel(b, model.NewArticle(0))
	benchmarkMappingModel(b, model.NewAccount(0))
}
