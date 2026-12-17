package reflectcodec_test

import (
	"reflect"
	"testing"

	"github.com/adjoeio/djoemo/v2/internal/reflectcodec"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestNullClearsDefaultTypesAndRejectsTypedNil(t *testing.T) {
	c := reflectcodec.New(nil)
	values := []any{
		Named("old"), true, int8(-3), uint64(8), float32(1.25),
		Nested{Value: 4}, &Nested{Value: 5},
		map[Named]Nested{"old": {Value: 6}}, []Nested{{Value: 7}},
		[2]Nested{{Value: 8}}, []byte{9}, [2]byte{10},
	}
	for _, initial := range values {
		t.Run(reflect.TypeOf(initial).String(), func(t *testing.T) {
			typeOf := reflect.TypeOf(initial)
			modelType := reflect.StructOf([]reflect.StructField{{Name: "Value", Type: typeOf}})
			for _, flag := range []bool{true, false} {
				out := reflect.New(modelType)
				out.Elem().Field(0).Set(reflect.ValueOf(initial))
				item := map[string]types.AttributeValue{"Value": &types.AttributeValueMemberNULL{Value: flag}}
				if err := c.DecodeItem(item, out.Interface()); err != nil {
					t.Fatal(err)
				}
				if !out.Elem().Field(0).IsZero() {
					t.Fatalf("NULL(%v) retained %v", flag, out.Elem().Field(0))
				}
			}
			for _, malformed := range []types.AttributeValue{(*types.AttributeValueMemberNULL)(nil), nil} {
				out := reflect.New(modelType)
				out.Elem().Field(0).Set(reflect.ValueOf(initial))
				if err := c.DecodeItem(map[string]types.AttributeValue{"Value": malformed}, out.Interface()); err == nil {
					t.Fatalf("malformed %T accepted", malformed)
				}
				if !reflect.DeepEqual(out.Elem().Field(0).Interface(), initial) {
					t.Fatal("failed decode replaced existing value")
				}
			}
		})
	}
}

type ownershipChild struct {
	Bytes []byte
	Bad   int8
}

func TestNestedStructFailurePreservesOwnedStorage(t *testing.T) {
	c := reflectcodec.New(nil)
	for _, location := range []string{"direct", "pointer", "list", "array", "map"} {
		t.Run(location, func(t *testing.T) {
			type model struct {
				Direct  ownershipChild
				Pointer *ownershipChild
				List    []ownershipChild
				Array   [1]ownershipChild
				Map     map[string]ownershipChild
			}
			bytes := []byte{11, 12}
			child := ownershipChild{Bytes: bytes, Bad: 7}
			originalPointer := &child
			out := model{Direct: child, Pointer: originalPointer, List: []ownershipChild{child}, Array: [1]ownershipChild{child}, Map: map[string]ownershipChild{"key": child}}
			before := model{Direct: child, Pointer: originalPointer, List: []ownershipChild{child}, Array: [1]ownershipChild{child}, Map: map[string]ownershipChild{"key": child}}
			malformed := &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
				"Bytes": &types.AttributeValueMemberB{Value: []byte{99}},
				"Bad":   &types.AttributeValueMemberN{Value: "128"},
			}}
			var name string
			var av types.AttributeValue
			switch location {
			case "direct":
				name, av = "Direct", malformed
			case "pointer":
				name, av = "Pointer", malformed
			case "list":
				name, av = "List", &types.AttributeValueMemberL{Value: []types.AttributeValue{malformed}}
			case "array":
				name, av = "Array", &types.AttributeValueMemberL{Value: []types.AttributeValue{malformed}}
			case "map":
				name, av = "Map", &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"key": malformed}}
			}
			if err := c.DecodeItem(map[string]types.AttributeValue{name: av}, &out); err == nil {
				t.Fatal("nested overflow accepted")
			}
			if !reflect.DeepEqual(out, before) || out.Pointer != originalPointer || originalPointer.Bad != 7 || out.List[0].Bad != 7 || out.Map["key"].Bad != 7 || !reflect.DeepEqual(bytes, []byte{11, 12}) {
				t.Fatal("nested failure mutated existing storage")
			}
		})
	}
}
