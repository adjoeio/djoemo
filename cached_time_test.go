package djoemo

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestCachedCodecTimeWireContract(t *testing.T) {
	stamp := Date(2026, time.January, 2, 3, 4, 5, 123456789, time.FixedZone("offset", 3600))
	for _, tc := range []struct {
		name  string
		value any
		want  string
	}{
		{"value", stamp, "1767319445123456789"},
		{"pointer", &stamp, "1767319445123456789"},
		{"nil pointer", (*DjoemoTime)(nil), "0"},
		{"zero", DjoemoTime{}, "0"},
		{"before epoch", DjoemoTime{Time: time.Unix(-1, 0)}, "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			av, err := NewCachedCodec(nil).EncodeValue(tc.value)
			if err != nil || !reflect.DeepEqual(av, &types.AttributeValueMemberN{Value: tc.want}) {
				t.Fatalf("attribute=%#v err=%v", av, err)
			}
		})
	}
}

func TestCachedCodecTimeDecodeContract(t *testing.T) {
	for _, pointer := range []bool{false, true} {
		for _, tc := range []struct {
			name    string
			av      types.AttributeValue
			want    time.Time
			invalid bool
		}{
			{"positive", &types.AttributeValueMemberN{Value: "1767323045123456789"}, time.Date(2026, 1, 2, 3, 4, 5, 123456789, time.UTC), false},
			{"zero", &types.AttributeValueMemberN{Value: "0"}, time.Time{}, false},
			{"negative", &types.AttributeValueMemberN{Value: "-1"}, time.Time{}, false},
			{"other type", &types.AttributeValueMemberS{Value: "ignored"}, time.Time{}, false},
			{"NULL", &types.AttributeValueMemberNULL{Value: true}, time.Time{}, false},
			{"malformed", &types.AttributeValueMemberN{Value: "bad"}, time.Time{}, true},
			{"overflow", &types.AttributeValueMemberN{Value: "9223372036854775808"}, time.Time{}, true},
			{"nil", nil, time.Time{}, true},
			{"typed nil N", (*types.AttributeValueMemberN)(nil), time.Time{}, true},
			{"typed nil NULL", (*types.AttributeValueMemberNULL)(nil), time.Time{}, true},
		} {
			t.Run(fmt.Sprintf("pointer=%v/%s", pointer, tc.name), func(t *testing.T) {
				typeOf := reflect.TypeFor[DjoemoTime]()
				if pointer {
					typeOf = reflect.PointerTo(typeOf)
				}
				modelType := reflect.StructOf([]reflect.StructField{{Name: "Time", Type: typeOf}})
				out := reflect.New(modelType)
				original := DjoemoTime{Time: time.Unix(12, 0).UTC()}
				if pointer {
					out.Elem().Field(0).Set(reflect.ValueOf(&original))
				} else {
					out.Elem().Field(0).Set(reflect.ValueOf(original))
				}
				err := NewCachedCodec(nil).DecodeItem(map[string]types.AttributeValue{"Time": tc.av}, out.Interface())
				if (err != nil) != tc.invalid {
					t.Fatalf("error=%v invalid=%v", err, tc.invalid)
				}
				value := out.Elem().Field(0)
				if pointer {
					value = value.Elem()
				}
				want := tc.want
				if tc.invalid {
					want = original.Time
				}
				if got := value.Interface().(DjoemoTime).Time; got != want {
					t.Fatalf("time=%v want=%v", got, want)
				}
			})
		}
	}
}

func TestCachedCodecHooksOverrideBuiltinsAndCopyCallerMap(t *testing.T) {
	stamp := DjoemoTime{Time: time.Unix(7, 0).UTC()}
	hooks := map[reflect.Type]Hook{
		reflect.TypeFor[DjoemoTime](): {Encode: func(reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberN{Value: "11"}, nil
		}},
		reflect.TypeFor[*DjoemoTime](): {Decode: func(_ types.AttributeValue, v reflect.Value) error {
			v.Set(reflect.ValueOf(&stamp))
			return nil
		}},
	}
	codec := NewCachedCodec(hooks)
	clear(hooks)
	type record struct {
		Value   DjoemoTime
		Pointer *DjoemoTime
	}
	item, err := codec.EncodeItem(record{Value: stamp, Pointer: &stamp})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]types.AttributeValue{"Value": &types.AttributeValueMemberN{Value: "11"}, "Pointer": &types.AttributeValueMemberN{Value: "7000000000"}}
	if !reflect.DeepEqual(item, want) {
		t.Fatalf("attributes=%#v", item)
	}
	var out record
	if err := codec.DecodeItem(item, &out); err != nil {
		t.Fatal(err)
	}
	if out.Value.Time != time.Unix(0, 11).UTC() || out.Pointer == nil || *out.Pointer != stamp {
		t.Fatalf("decoded=%#v", out)
	}
	av, err := NewCachedCodec(nil).EncodeValue(stamp)
	if err != nil || !reflect.DeepEqual(av, &types.AttributeValueMemberN{Value: "7000000000"}) {
		t.Fatalf("override leaked: %#v %v", av, err)
	}
}
