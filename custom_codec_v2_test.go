package djoemo_test

import (
	"errors"
	"reflect"
	"testing"

	djoemo "github.com/adjoeio/djoemo/v2"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type dualSDKValue string

func (dualSDKValue) MarshalDynamo() (*legacyAttribute, error) { panic("legacy encode invoked") }
func (*dualSDKValue) UnmarshalDynamo(*legacyAttribute) error  { panic("legacy decode invoked") }

func (v *dualSDKValue) MarshalDynamoV2() (types.AttributeValue, error) {
	if *v == "bad" {
		return nil, errCustomFailure
	}
	return &types.AttributeValueMemberS{Value: "v2:" + string(*v)}, nil
}

func (v *dualSDKValue) UnmarshalDynamoV2(av types.AttributeValue) error {
	s, ok := av.(*types.AttributeValueMemberS)
	if !ok || s.Value == "bad" {
		return errCustomFailure
	}
	*v = dualSDKValue(s.Value)
	return nil
}

func TestV2MethodsCoexistWithLegacyMethodsInNestedValues(t *testing.T) {
	type record struct {
		Value   dualSDKValue
		Map     map[string]dualSDKValue
		List    []*dualSDKValue
		Omitted dualSDKValue `dynamo:",omitempty"`
	}
	value := dualSDKValue("input")
	in := record{Value: value, Map: map[string]dualSDKValue{"key": value}, List: []*dualSDKValue{&value}}
	codec := djoemo.NewCachedCodec(nil)
	item, err := codec.EncodeItem(in)
	wire := &types.AttributeValueMemberS{Value: "v2:input"}
	want := map[string]types.AttributeValue{
		"Value": wire,
		"Map":   &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"key": wire}},
		"List":  &types.AttributeValueMemberL{Value: []types.AttributeValue{wire}},
	}
	if err != nil || !reflect.DeepEqual(item, want) {
		t.Fatalf("item=%#v err=%v; want=%#v", item, err, want)
	}
	var out record
	if err := codec.DecodeItem(item, &out); err != nil {
		t.Fatal(err)
	}
	wantValue := dualSDKValue("v2:input")
	wantOut := record{Value: wantValue, Map: map[string]dualSDKValue{"key": wantValue}, List: []*dualSDKValue{&wantValue}}
	if !reflect.DeepEqual(out, wantOut) {
		t.Fatalf("out=%#v; want=%#v", out, wantOut)
	}
	if _, err := codec.EncodeValue(dualSDKValue("bad")); !errors.Is(err, errCustomFailure) {
		t.Fatalf("encode error=%v", err)
	}
	if err := codec.DecodeItem(map[string]types.AttributeValue{"Value": &types.AttributeValueMemberS{Value: "bad"}}, &out); !errors.Is(err, errCustomFailure) || !reflect.DeepEqual(out, wantOut) {
		t.Fatalf("decode error=%v out=%#v", err, out)
	}
}

type preferredV2Value struct{ customStruct }

func (preferredV2Value) MarshalDynamoV2() (types.AttributeValue, error) {
	return &types.AttributeValueMemberN{Value: "42"}, nil
}

func (v *preferredV2Value) UnmarshalDynamoV2(types.AttributeValue) error {
	v.Value = "v2"
	return nil
}

func TestV2MethodsTakePrecedenceOverOtherNativeMethods(t *testing.T) {
	codec := djoemo.NewCachedCodec(nil)
	in := struct{ Value preferredV2Value }{}
	item, err := codec.EncodeItem(in)
	if err != nil || !reflect.DeepEqual(item["Value"], &types.AttributeValueMemberN{Value: "42"}) {
		t.Fatalf("item=%#v err=%v", item, err)
	}
	if err := codec.DecodeItem(item, &in); err != nil || in.Value.Value != "v2" {
		t.Fatalf("out=%#v err=%v", in, err)
	}
}
