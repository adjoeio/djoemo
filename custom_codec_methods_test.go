package djoemo_test

import (
	"errors"
	"reflect"
	"testing"
	"time"

	djoemo "github.com/adjoeio/djoemo/v2"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var errCustomFailure = errors.New("custom failure")

type pointerCustom struct{ Value string }

func (v *pointerCustom) MarshalDynamo() (types.AttributeValue, error) {
	if v == nil {
		return &types.AttributeValueMemberS{Value: "pointer:nil"}, nil
	}
	text := v.Value
	v.Value = "mutated copy"
	if text == "bad" {
		return nil, errCustomFailure
	}
	return &types.AttributeValueMemberS{Value: "pointer:" + text}, nil
}

func (v *pointerCustom) UnmarshalDynamo(av types.AttributeValue) error {
	v.Value = "partial"
	x, ok := av.(*types.AttributeValueMemberS)
	if !ok || x == nil || x.Value == "bad" {
		return errCustomFailure
	}
	v.Value = "read:" + x.Value
	return nil
}

func TestNativePointerMarshalerHandlesNonaddressableValues(t *testing.T) {
	codec := djoemo.NewCachedCodec(nil)
	for _, input := range []any{
		pointerCustom{"one"},
		struct{ Custom pointerCustom }{pointerCustom{"one"}},
		map[string]pointerCustom{"Custom": {"one"}},
	} {
		av, err := codec.EncodeValue(input)
		if err != nil {
			t.Fatal(err)
		}
		want := types.AttributeValue(&types.AttributeValueMemberS{Value: "pointer:one"})
		if reflect.TypeOf(input) != reflect.TypeFor[pointerCustom]() {
			want = &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"Custom": want}}
		}
		if !reflect.DeepEqual(av, want) {
			t.Fatalf("%T: %#v", input, av)
		}
	}
	if _, err := codec.EncodeValue(pointerCustom{"bad"}); !errors.Is(err, errCustomFailure) {
		t.Fatalf("error=%v", err)
	}
}

// Fields reached through a pointer the caller passed are already addressable, so
// the marshaler runs on them directly instead of on a copy; marshalers must not
// change their receiver, and this one deliberately does to make the call visible.
func TestNativePointerMarshalerRunsOnAddressableFieldsWithoutCopy(t *testing.T) {
	codec := djoemo.NewCachedCodec(nil)
	type record struct{ Custom pointerCustom }
	byPointer := &record{pointerCustom{"one"}}
	byValue := record{pointerCustom{"two"}}

	fromPointer, pointerErr := codec.EncodeItem(byPointer)
	fromValue, valueErr := codec.EncodeItem(byValue)

	if pointerErr != nil || !reflect.DeepEqual(fromPointer["Custom"], &types.AttributeValueMemberS{Value: "pointer:one"}) {
		t.Fatalf("by pointer: %#v err=%v", fromPointer, pointerErr)
	}
	if byPointer.Custom.Value != "mutated copy" {
		t.Fatalf("marshaler ran on a copy of an addressable field: %q", byPointer.Custom.Value)
	}
	if valueErr != nil || !reflect.DeepEqual(fromValue["Custom"], &types.AttributeValueMemberS{Value: "pointer:two"}) {
		t.Fatalf("by value: %#v err=%v", fromValue, valueErr)
	}
	if byValue.Custom.Value != "two" {
		t.Fatalf("marshaler changed a struct passed by value: %q", byValue.Custom.Value)
	}
}

// v1 invoked pointer-receiver marshalers on nil pointers; rows written that way
// must keep their attribute.
func TestNativePointerMarshalerReceivesNilPointers(t *testing.T) {
	codec := djoemo.NewCachedCodec(nil)
	want := types.AttributeValue(&types.AttributeValueMemberS{Value: "pointer:nil"})
	var nilPointer *pointerCustom

	value, valueErr := codec.EncodeValue(nilPointer)
	item, itemErr := codec.EncodeItem(struct{ Custom *pointerCustom }{})

	if valueErr != nil || !reflect.DeepEqual(value, want) {
		t.Fatalf("top-level nil=%#v error=%v", value, valueErr)
	}
	if itemErr != nil || !reflect.DeepEqual(item, map[string]types.AttributeValue{"Custom": want}) {
		t.Fatalf("nil field=%#v error=%v", item, itemErr)
	}
}

func TestNativePointerDecodeAllocatesAndPreservesDestinationOnError(t *testing.T) {
	codec := djoemo.NewCachedCodec(nil)
	type record struct{ Custom *pointerCustom }
	for _, bad := range []types.AttributeValue{
		&types.AttributeValueMemberS{Value: "bad"},
		nil, (*types.AttributeValueMemberS)(nil),
	} {
		original := &pointerCustom{"original"}
		out := []record{{original}}
		err := codec.DecodeItems([]map[string]types.AttributeValue{
			{"Custom": &types.AttributeValueMemberS{Value: "good"}}, {"Custom": bad},
		}, &out)
		if err == nil || len(out) != 1 || out[0].Custom != original || original.Value != "original" {
			t.Fatalf("out=%#v err=%v", out, err)
		}
		if bad != nil && reflect.ValueOf(bad).IsNil() == false && !errors.Is(err, errCustomFailure) {
			t.Fatalf("lost custom error: %v", err)
		}
	}
	var out record
	err := codec.DecodeItem(map[string]types.AttributeValue{"Custom": &types.AttributeValueMemberS{Value: "good"}}, &out)
	if err != nil || out.Custom == nil || out.Custom.Value != "read:good" {
		t.Fatalf("out=%#v err=%v", out, err)
	}
}

func TestNativeMethodsAndHooksAreIndependentPerOperation(t *testing.T) {
	type record struct{ Custom customStruct }
	for _, encodeHook := range []bool{false, true} {
		hook := djoemo.Hook{}
		if encodeHook {
			hook.Encode = func(reflect.Value) (types.AttributeValue, error) {
				return &types.AttributeValueMemberS{Value: "hook"}, nil
			}
		} else {
			hook.Decode = func(_ types.AttributeValue, v reflect.Value) error {
				v.Set(reflect.ValueOf(customStruct{"hook"}))
				return nil
			}
		}
		codec := djoemo.NewCachedCodec(map[reflect.Type]djoemo.Hook{reflect.TypeFor[customStruct](): hook})
		item, err := codec.EncodeItem(record{customStruct{"input"}})
		if err != nil {
			t.Fatal(err)
		}
		wantWire, wantDecoded := "wire:input", "hook"
		if encodeHook {
			wantWire, wantDecoded = "hook", "decoded:hook"
		}
		var out record
		if err := codec.DecodeItem(item, &out); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(item["Custom"], &types.AttributeValueMemberS{Value: wantWire}) || out.Custom.Value != wantDecoded {
			t.Fatalf("item=%#v out=%#v", item, out)
		}
	}
}

func TestTextMethodsUseStringsIncludingTime(t *testing.T) {
	stamp := time.Date(2026, 1, 2, 3, 4, 5, 6, time.UTC)
	type record struct{ Time time.Time }
	codec := djoemo.NewCachedCodec(nil)
	item, err := codec.EncodeItem(record{stamp})
	if err != nil || !reflect.DeepEqual(item["Time"], &types.AttributeValueMemberS{Value: "2026-01-02T03:04:05.000000006Z"}) {
		t.Fatalf("item=%#v err=%v", item, err)
	}
	var out record
	if err := codec.DecodeItem(item, &out); err != nil || out.Time != stamp {
		t.Fatalf("out=%#v err=%v", out, err)
	}
	out.Time = stamp
	if err := codec.DecodeItem(map[string]types.AttributeValue{"Time": &types.AttributeValueMemberS{Value: "bad"}}, &out); err == nil || out.Time != stamp {
		t.Fatalf("invalid text out=%#v err=%v", out, err)
	}
}
