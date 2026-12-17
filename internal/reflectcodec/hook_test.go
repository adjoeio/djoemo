package reflectcodec_test

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/adjoeio/djoemo/v2/internal/reflectcodec"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type Text struct{ Value int }

func (Text) MarshalText() ([]byte, error) { return []byte("text"), nil }

type CustomZero int

func (v CustomZero) IsZero() bool { return v == 7 }

func TestOmitEmptyUsesIsZeroBeforeTextMarshaler(t *testing.T) {
	c := reflectcodec.New(nil)
	in := struct {
		Time time.Time  `dynamo:",omitempty"`
		Text Text       `dynamo:",omitempty"`
		Zero CustomZero `dynamo:",omitempty"`
		Kept CustomZero `dynamo:",omitempty"`
	}{Zero: 7}
	item, err := c.EncodeItem(in)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]types.AttributeValue{
		"Text": &types.AttributeValueMemberS{Value: "text"},
		"Kept": &types.AttributeValueMemberN{Value: "0"},
	}
	if !reflect.DeepEqual(item, want) {
		t.Fatalf("zero semantics mismatch: %#v", item)
	}
}

func TestHooksReceiveNilPointersAndSettableDestinations(t *testing.T) {
	ptrType := reflect.TypeFor[*Nested]()
	hooks := map[reflect.Type]reflectcodec.Hook{
		ptrType: {
			Encode: func(v reflect.Value) (types.AttributeValue, error) {
				if v.IsNil() {
					return &types.AttributeValueMemberS{Value: "nil-hook"}, nil
				}
				return &types.AttributeValueMemberS{Value: "present-hook"}, nil
			},
			Decode: func(av types.AttributeValue, v reflect.Value) error {
				if !v.CanSet() || v.Type() != ptrType {
					return fmt.Errorf("wrong hook destination: %v", v.Type())
				}
				x, ok := av.(*types.AttributeValueMemberS)
				if !ok || x == nil {
					return fmt.Errorf("expected hook string")
				}
				v.Set(reflect.ValueOf(&Nested{Value: len(x.Value)}))
				return nil
			},
		},
		reflect.TypeFor[CustomZero](): {IsZero: func(v reflect.Value) bool { return v.Int() == 9 }},
	}
	c := reflectcodec.New(hooks)
	delete(hooks, ptrType)
	var nilPointer *Nested
	av, err := c.EncodeValue(nilPointer)
	if err != nil || !reflect.DeepEqual(av, &types.AttributeValueMemberS{Value: "nil-hook"}) {
		t.Fatalf("nil hook: %v, %v", av, err)
	}
	in := struct {
		Pointer *Nested
		Zero    CustomZero `dynamo:",omitempty"`
		Default int
	}{Zero: 9, Default: 8}
	item, err := c.EncodeItem(in)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := item["Zero"]; exists {
		t.Fatal("hook zero predicate ignored")
	}
	if !reflect.DeepEqual(item["Default"], &types.AttributeValueMemberN{Value: "8"}) {
		t.Fatal("default encoder lost")
	}
	var out struct {
		Pointer *Nested
		Default int
	}
	if err := c.DecodeItem(item, &out); err != nil {
		t.Fatal(err)
	}
	if out.Pointer == nil || out.Pointer.Value != 8 || out.Default != 8 {
		t.Fatalf("hook/default decode mismatch: %#v", out)
	}
}

func TestPartialHooksFallThroughIndependently(t *testing.T) {
	c := reflectcodec.New(map[reflect.Type]reflectcodec.Hook{
		reflect.TypeFor[Named](): {Encode: func(reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberS{Value: "override"}, nil
		}},
		reflect.TypeFor[int](): {Decode: func(_ types.AttributeValue, v reflect.Value) error { v.SetInt(12); return nil }},
	})
	item, err := c.EncodeItem(struct {
		Name   Named
		Number int
	}{Name: "input", Number: 5})
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Name   Named
		Number int
	}
	if err := c.DecodeItem(item, &out); err != nil {
		t.Fatal(err)
	}
	if out.Name != "override" || out.Number != 12 || item["Number"].(*types.AttributeValueMemberN).Value != "5" {
		t.Fatalf("partial hooks lost fallback: %#v", out)
	}
}
