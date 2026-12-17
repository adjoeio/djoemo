package djoemo

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestSetValueConvertsListsAndMembershipMaps(t *testing.T) {
	r := NewRepository(nil, Codec{EncodeValue: updateTestEncode})
	for _, value := range []any{[]string{"b", "a"}, map[string]bool{"a": true, "b": true, "excluded": false}, map[string]struct{}{"a": {}, "b": {}}} {
		av, err := r.setValue(value)
		if err != nil {
			t.Fatal(err)
		}
		ss, ok := av.(*types.AttributeValueMemberSS)
		if !ok || !slices.Equal(ss.Value, []string{"a", "b"}) {
			t.Fatalf("%T: %#v", value, av)
		}
	}
	av, err := r.setValue([]int{2, 1})
	if err != nil {
		t.Fatal(err)
	}
	if ns, ok := av.(*types.AttributeValueMemberNS); !ok || !slices.Equal(ns.Value, []string{"1", "2"}) {
		t.Fatal(av)
	}
}

func TestSetUpdatesEncodeValuesOnce(t *testing.T) {
	for _, tc := range []struct {
		action    UpdateExpression
		value     any
		encodings int
	}{
		{SetSet, []string{"b", "a"}, 3},
		{Add, []string{"b", "a"}, 3},
		{Add, 7, 3},
		{SetSet, map[string]bool{"a": true, "b": true}, 4},
	} {
		t.Run(fmt.Sprintf("%s/%T", tc.action, tc.value), func(t *testing.T) {
			encodings := 0
			called := false
			c := updateTestClient{run: func(_ context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
				called = true
				if len(in.ExpressionAttributeValues) != 1 {
					t.Fatal(in.ExpressionAttributeValues)
				}
				switch av := in.ExpressionAttributeValues[":u0"].(type) {
				case *types.AttributeValueMemberN:
					if tc.value != 7 || av.Value != "7" {
						t.Fatalf("unexpected number: %v", av)
					}
				case *types.AttributeValueMemberSS:
					if _, number := tc.value.(int); number || !slices.Equal(av.Value, []string{"a", "b"}) {
						t.Fatalf("unexpected set: %v", av)
					}
				default:
					t.Fatalf("unexpected attribute: %T", av)
				}
				return &dynamodb.UpdateItemOutput{}, nil
			}}
			codec := Codec{EncodeValue: func(value any) (types.AttributeValue, error) {
				if _, encoded := value.(types.AttributeValue); encoded {
					return nil, fmt.Errorf("codec only accepts unencoded values: %T", value)
				}
				encodings++
				return updateTestEncode(value)
			}}
			err := NewRepository(c, codec).UpdateWithContext(context.Background(), tc.action, updateTestKey(), map[string]any{"Tags": tc.value})
			if err != nil || !called || encodings != tc.encodings {
				t.Fatalf("called=%v encodings=%d want=%d err=%v", called, encodings, tc.encodings, err)
			}
		})
	}
}

func TestSetValueEmptyAndInvalidMembers(t *testing.T) {
	r := NewRepository(nil, Codec{EncodeValue: updateTestEncode})
	for _, value := range []any{nil, []string{}, map[string]bool{"a": false}, &types.AttributeValueMemberSS{}} {
		if av, err := r.setValue(value); err != nil || av != nil {
			t.Fatalf("%T: %v %v", value, av, err)
		}
	}
	for _, members := range [][]types.AttributeValue{
		{nil},
		{&types.AttributeValueMemberS{Value: ""}},
		{&types.AttributeValueMemberS{Value: "a"}, &types.AttributeValueMemberN{Value: "1"}},
		{&types.AttributeValueMemberBOOL{Value: true}},
	} {
		if _, err := listSet(members); err == nil {
			t.Fatalf("accepted %v", members)
		}
	}
	av, err := listSet([]types.AttributeValue{&types.AttributeValueMemberB{Value: []byte{1, 2}}})
	if err != nil {
		t.Fatal(err)
	}
	if bs, ok := av.(*types.AttributeValueMemberBS); !ok || len(bs.Value) != 1 || !slices.Equal(bs.Value[0], []byte{1, 2}) {
		t.Fatal(av)
	}
}
