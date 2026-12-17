package djoemo_test

import (
	"reflect"
	"strings"
	"testing"

	djoemo "github.com/adjoeio/djoemo/v2"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type legacyAttribute struct{ Value string }
type legacyCustom string

func (legacyCustom) MarshalDynamo() (*legacyAttribute, error) { panic("legacy encode invoked") }
func (*legacyCustom) UnmarshalDynamo(*legacyAttribute) error  { panic("legacy decode invoked") }

type mixedCustom string

func (mixedCustom) MarshalDynamo() (*legacyAttribute, error) { panic("legacy encode invoked") }
func (v *mixedCustom) UnmarshalDynamoDBAttributeValue(types.AttributeValue) error {
	*v = "native"
	return nil
}

type mixedDecoder string

func (mixedDecoder) MarshalDynamoDBAttributeValue() (types.AttributeValue, error) {
	return &types.AttributeValueMemberS{Value: "native"}, nil
}
func (*mixedDecoder) UnmarshalDynamo(*legacyAttribute) error { panic("legacy decode invoked") }

func TestLegacySignaturesRequireHooksPerOperation(t *testing.T) {
	for _, hookEncode := range []bool{false, true} {
		hook := djoemo.Hook{}
		if hookEncode {
			hook.Encode = func(reflect.Value) (types.AttributeValue, error) {
				return &types.AttributeValueMemberS{Value: "hook"}, nil
			}
		} else {
			hook.Decode = func(_ types.AttributeValue, v reflect.Value) error { v.SetString("hook"); return nil }
		}
		codec := djoemo.NewCachedCodec(map[reflect.Type]djoemo.Hook{reflect.TypeFor[legacyCustom](): hook})
		_, encodeErr := codec.EncodeValue(legacyCustom("input"))
		var out struct{ Custom legacyCustom }
		decodeErr := codec.DecodeItem(map[string]types.AttributeValue{"Custom": &types.AttributeValueMemberS{Value: "input"}}, &out)
		guardErr, operation := encodeErr, "Hook.Encode"
		if hookEncode {
			if encodeErr != nil {
				t.Fatal(encodeErr)
			}
			guardErr, operation = decodeErr, "Hook.Decode"
		} else if decodeErr != nil || out.Custom != "hook" {
			t.Fatalf("out=%#v err=%v", out, decodeErr)
		}
		if guardErr == nil || !strings.Contains(guardErr.Error(), "legacyCustom") || !strings.Contains(guardErr.Error(), operation) || !strings.Contains(guardErr.Error(), "signature") {
			t.Fatalf("guard error=%v", guardErr)
		}
	}
}

func TestLegacyHookDoesNotBlockOppositeNativeMethod(t *testing.T) {
	codec := djoemo.NewCachedCodec(map[reflect.Type]djoemo.Hook{
		reflect.TypeFor[mixedCustom](): {Encode: func(reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberS{Value: "hook"}, nil
		}},
		reflect.TypeFor[mixedDecoder](): {Decode: func(_ types.AttributeValue, v reflect.Value) error { v.SetString("hook"); return nil }},
	})
	type record struct {
		First  mixedCustom
		Second mixedDecoder
	}
	item, err := codec.EncodeItem(record{"input", "input"})
	want := map[string]types.AttributeValue{"First": &types.AttributeValueMemberS{Value: "hook"}, "Second": &types.AttributeValueMemberS{Value: "native"}}
	if err != nil || !reflect.DeepEqual(item, want) {
		t.Fatalf("item=%#v err=%v", item, err)
	}
	var out record
	if err := codec.DecodeItem(item, &out); err != nil || out.First != "native" || out.Second != "hook" {
		t.Fatalf("out=%#v err=%v", out, err)
	}
}
