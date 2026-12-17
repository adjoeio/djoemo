package benchmarks

import (
	"reflect"
	"runtime"
	"slices"
	"testing"

	v2 "github.com/adjoeio/djoemo/v2"
	"github.com/adjoeio/djoemo/v2/benchmarks/model"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	guregu "github.com/guregu/dynamo/v2"
)

// codecModel is every fixture both SDK v2 codecs can encode identically.
type codecModel interface {
	model.Article | model.ArticleValueMethods | model.ArticlePointerMethods | model.Account
}

type codecArm struct {
	name   string
	encode func(any) (map[string]types.AttributeValue, error)
	decode func(map[string]types.AttributeValue, any) error
}

func codecArms() []codecArm {
	djoemo := v2.NewCachedCodec(nil)
	return []codecArm{
		{"impl=djoemo-v2", djoemo.EncodeItem, djoemo.DecodeItem},
		{"impl=guregu-v2", guregu.MarshalItem, guregu.UnmarshalItem},
	}
}

// verifyCodecs is the gate for every timed codec comparison: both arms must
// write the same attributes and read each other's items back unchanged.
func verifyCodecs[T codecModel](tb testing.TB, value T) map[string]types.AttributeValue {
	tb.Helper()
	arms := codecArms()
	var items []map[string]types.AttributeValue
	for _, arm := range arms {
		item, err := arm.encode(&value)
		if err != nil {
			tb.Fatalf("%s encode: %v", arm.name, err)
		}
		items = append(items, item)
	}
	if !reflect.DeepEqual(canonical(items[0]), canonical(items[1])) {
		tb.Fatalf("%T: %s and %s write different attributes:\n%#v\n%#v", value, arms[0].name, arms[1].name, canonical(items[0]), canonical(items[1]))
	}
	for _, arm := range arms {
		for i, item := range items {
			var row T
			if err := arm.decode(item, &row); err != nil {
				tb.Fatalf("%s decoding %s output: %v", arm.name, arms[i].name, err)
			}
			if !reflect.DeepEqual(row, value) {
				tb.Fatalf("%s decoding %s output lost data", arm.name, arms[i].name)
			}
		}
	}
	return items[0]
}

// canonical compares attributes structurally, with set members in any order.
func canonical(item map[string]types.AttributeValue) map[string]any {
	out := make(map[string]any, len(item))
	for name, av := range item {
		out[name] = canonicalValue(av)
	}
	return out
}

func canonicalValue(av types.AttributeValue) any {
	switch v := av.(type) {
	case *types.AttributeValueMemberM:
		return canonical(v.Value)
	case *types.AttributeValueMemberL:
		out := make([]any, len(v.Value))
		for i, e := range v.Value {
			out[i] = canonicalValue(e)
		}
		return out
	case *types.AttributeValueMemberSS:
		return [2]any{"SS", slices.Sorted(slices.Values(v.Value))}
	case *types.AttributeValueMemberNS:
		return [2]any{"NS", slices.Sorted(slices.Values(v.Value))}
	case *types.AttributeValueMemberS:
		return [2]any{"S", v.Value}
	case *types.AttributeValueMemberN:
		return [2]any{"N", v.Value}
	case *types.AttributeValueMemberBOOL:
		return [2]any{"BOOL", v.Value}
	case *types.AttributeValueMemberB:
		return [2]any{"B", string(v.Value)}
	default:
		return av
	}
}

func TestCodecParityWithGureguV2(t *testing.T) {
	t.Run("Article", func(t *testing.T) { verifyCodecs(t, model.NewArticle(0)) })
	t.Run("ArticleValueMethods", func(t *testing.T) { verifyCodecs(t, model.NewArticleValueMethods(0)) })
	t.Run("ArticlePointerMethods", func(t *testing.T) { verifyCodecs(t, model.NewArticlePointerMethods(0)) })
	t.Run("Account", func(t *testing.T) { verifyCodecs(t, model.NewAccount(0)) })
}

func benchmarkCodecModel[T codecModel](b *testing.B, value T) {
	b.Helper()
	item := verifyCodecs(b, value)
	name := reflect.TypeOf(value).Name()
	for _, arm := range codecArms() {
		b.Run(name+"Encode/"+arm.name, func(b *testing.B) {
			b.ReportAllocs()
			var out map[string]types.AttributeValue
			var err error
			for b.Loop() {
				if out, err = arm.encode(&value); err != nil {
					b.Fatal(err)
				}
			}
			runtime.KeepAlive(out)
		})
		b.Run(name+"Decode/"+arm.name, func(b *testing.B) {
			b.ReportAllocs()
			var row T
			for b.Loop() {
				row = *new(T)
				if err := arm.decode(item, &row); err != nil {
					b.Fatal(err)
				}
			}
			runtime.KeepAlive(row)
		})
	}
}

// BenchmarkCodec compares the attribute codecs alone, without SDK transport.
func BenchmarkCodec(b *testing.B) {
	benchmarkCodecModel(b, model.NewArticle(0))
	benchmarkCodecModel(b, model.NewArticleValueMethods(0))
	benchmarkCodecModel(b, model.NewArticlePointerMethods(0))
	benchmarkCodecModel(b, model.NewAccount(0))
}
