package djoemo_test

import (
	"fmt"
	"reflect"
	"testing"

	djoemo "github.com/adjoeio/djoemo/v2"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type customStruct struct{ Value string }

func (v customStruct) MarshalDynamoDBAttributeValue() (types.AttributeValue, error) {
	return &types.AttributeValueMemberS{Value: "wire:" + v.Value}, nil
}

func (v *customStruct) UnmarshalDynamoDBAttributeValue(av types.AttributeValue) error {
	x, ok := av.(*types.AttributeValueMemberS)
	if !ok || x == nil {
		return fmt.Errorf("custom: expected S, got %T", av)
	}
	v.Value = "decoded:" + x.Value
	return nil
}

type customString string

func (v *customString) UnmarshalDynamoDBAttributeValue(av types.AttributeValue) error {
	x, ok := av.(*types.AttributeValueMemberS)
	if !ok || x == nil {
		return fmt.Errorf("custom: expected S, got %T", av)
	}
	*v = customString("decoded:" + x.Value)
	return nil
}

func TestNativeCustomStructMarshalContract(t *testing.T) {
	input := customStruct{Value: "input"}
	want := &types.AttributeValueMemberS{Value: "wire:input"}
	got, err := djoemo.NewCachedCodec(nil).EncodeValue(input)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%#v err=%v; want=%#v", got, err, want)
	}
}

func TestNativeCustomStructUnmarshalContract(t *testing.T) {
	var out struct{ Custom customStruct }
	err := djoemo.NewCachedCodec(nil).DecodeItem(map[string]types.AttributeValue{
		"Custom": &types.AttributeValueMemberS{Value: "input"},
	}, &out)
	if err != nil || out.Custom.Value != "decoded:input" {
		t.Fatalf("out=%#v err=%v; want custom decoder result", out, err)
	}
}

func TestNativeCustomScalarUnmarshalContract(t *testing.T) {
	var out struct{ Custom customString }
	err := djoemo.NewCachedCodec(nil).DecodeItem(map[string]types.AttributeValue{
		"Custom": &types.AttributeValueMemberS{Value: "input"},
	}, &out)
	if err != nil || out.Custom != "decoded:input" {
		t.Fatalf("out=%#v err=%v; want custom decoder result", out, err)
	}
}

func TestNativeCustomDecoderRejectsMapContract(t *testing.T) {
	out := struct{ Custom customStruct }{Custom: customStruct{Value: "original"}}
	err := djoemo.NewCachedCodec(nil).DecodeItem(map[string]types.AttributeValue{
		"Custom": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"Value": &types.AttributeValueMemberS{Value: "bypassed-validation"},
		}},
	}, &out)
	if err == nil || out.Custom.Value != "original" {
		t.Fatalf("out=%#v err=%v; want rejection and unchanged destination", out, err)
	}
}

func TestExplicitHooksHonorNativeCustomContract(t *testing.T) {
	codec := djoemo.NewCachedCodec(map[reflect.Type]djoemo.Hook{
		reflect.TypeFor[customStruct](): {
			Encode: func(v reflect.Value) (types.AttributeValue, error) {
				return v.Interface().(customStruct).MarshalDynamoDBAttributeValue()
			},
			Decode: func(av types.AttributeValue, v reflect.Value) error {
				return v.Addr().Interface().(*customStruct).UnmarshalDynamoDBAttributeValue(av)
			},
		},
	})
	input := struct{ Custom customStruct }{Custom: customStruct{Value: "input"}}
	item, err := codec.EncodeItem(input)
	if err != nil || !reflect.DeepEqual(item["Custom"], &types.AttributeValueMemberS{Value: "wire:input"}) {
		t.Fatalf("item=%#v err=%v", item, err)
	}
	var out struct{ Custom customStruct }
	if err := codec.DecodeItem(item, &out); err != nil || out.Custom.Value != "decoded:wire:input" {
		t.Fatalf("out=%#v err=%v", out, err)
	}
}
