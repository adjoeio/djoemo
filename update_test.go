package djoemo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type updateTestClient struct {
	Client
	run func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error)
}

func (c updateTestClient) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return c.run(ctx, in)
}

func updateTestKey() KeyInterface {
	return Key().WithTableName("items").WithHashKeyName("id").WithHashKey("key").WithRangeKeyName("sort").WithRangeKey(3)
}

func TestUpdateRequestActions(t *testing.T) {
	for _, action := range []UpdateExpression{Set, SetIfNotExists, SetSet, Add, SetExpr} {
		t.Run(string(action), func(t *testing.T) {
			path, value := "Count", any(2)
			if action == SetSet {
				value = []string{"a", "b"}
			}
			if action == SetExpr {
				path, value = "'Count' = 'Count' + ?", []any{2}
			}
			called := false
			c := updateTestClient{run: func(_ context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
				called = true
				if *in.TableName != "items" || in.Key["id"].(*types.AttributeValueMemberS).Value != "key" || in.Key["sort"].(*types.AttributeValueMemberN).Value != "3" || in.ReturnValues != types.ReturnValueNone {
					t.Fatalf("request: %+v", in)
				}
				if len(in.ExpressionAttributeNames) != 1 || len(in.ExpressionAttributeValues) != 1 || !strings.Contains(*in.UpdateExpression, "#sINXXK3TU") {
					t.Fatalf("expression: %+v", in)
				}
				switch action {
				case Add:
					if !strings.HasPrefix(*in.UpdateExpression, "ADD ") {
						t.Fatal(*in.UpdateExpression)
					}
				case SetIfNotExists:
					if !strings.Contains(*in.UpdateExpression, "if_not_exists(") {
						t.Fatal(*in.UpdateExpression)
					}
				case SetSet:
					if _, ok := in.ExpressionAttributeValues[":u0"].(*types.AttributeValueMemberSS); !ok {
						t.Fatal(in.ExpressionAttributeValues)
					}
				case Set, SetExpr:
					if !strings.HasPrefix(*in.UpdateExpression, "SET ") {
						t.Fatal(*in.UpdateExpression)
					}
				}
				return &dynamodb.UpdateItemOutput{}, nil
			}}
			err := NewRepository(c, Codec{EncodeValue: updateTestEncode}).UpdateWithContext(context.Background(), action, updateTestKey(), map[string]any{path: value})
			if err != nil || !called {
				t.Fatalf("called=%v err=%v", called, err)
			}
		})
	}
}

func TestMixedUpdateAndConditionKeepValuesDistinct(t *testing.T) {
	var destination string
	decoded := false
	c := updateTestClient{run: func(_ context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
		if in.ReturnValues != types.ReturnValueAllNew || in.ConditionExpression == nil {
			t.Fatalf("%+v", in)
		}
		if in.ExpressionAttributeValues[":u0"].(*types.AttributeValueMemberN).Value != "5" || in.ExpressionAttributeValues[":c0"].(*types.AttributeValueMemberN).Value != "4" {
			t.Fatal(in.ExpressionAttributeValues)
		}
		if !strings.Contains(*in.UpdateExpression, "REMOVE ") || !strings.Contains(*in.UpdateExpression, "SET ") {
			t.Fatal(*in.UpdateExpression)
		}
		if len(in.ExpressionAttributeNames) != 2 {
			t.Fatal(in.ExpressionAttributeNames)
		}
		return &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{"result": &types.AttributeValueMemberS{Value: "updated"}}}, nil
	}}
	codec := Codec{EncodeValue: updateTestEncode, DecodeItem: func(item map[string]types.AttributeValue, out any) error {
		decoded = true
		*out.(*string) = item["result"].(*types.AttributeValueMemberS).Value
		return nil
	}}
	met, err := NewRepository(c, codec).ConditionalUpdateWithUpdateExpressionsAndReturnValue(context.Background(), updateTestKey(), &destination, UpdateExpressions{Set: {"Count": 5}, SetSet: {"Tags": []string{}}}, "'Count' = ?", 4)
	if err != nil || !met || !decoded || destination != "updated" {
		t.Fatalf("met=%v err=%v decoded=%v destination=%q", met, err, decoded, destination)
	}
}

func TestUpdateReturnAndErrorHandling(t *testing.T) {
	apiErr, decodeErr := errors.New("api"), errors.New("decode")
	for _, tc := range []struct {
		name        string
		api, decode error
		met         bool
		want        error
	}{
		{"success", nil, nil, true, nil},
		{"condition", &types.ConditionalCheckFailedException{}, nil, false, nil},
		{"wrapped condition", fmt.Errorf("wrapped: %w", &types.ConditionalCheckFailedException{}), nil, false, nil},
		{"api", apiErr, nil, false, apiErr},
		{"decode", nil, decodeErr, false, decodeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoded := false
			c := updateTestClient{run: func(_ context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
				return &dynamodb.UpdateItemOutput{}, tc.api
			}}
			r := NewRepository(c, Codec{EncodeValue: updateTestEncode, DecodeItem: func(map[string]types.AttributeValue, any) error { decoded = true; return tc.decode }})
			var item string
			met, err := r.ConditionalUpdateWithUpdateExpressionsAndReturnValue(context.Background(), updateTestKey(), &item, UpdateExpressions{Set: {"A": 1}}, "attribute_exists(id)")
			if met != tc.met || !errors.Is(err, tc.want) || decoded != (tc.api == nil) {
				t.Fatalf("met=%v err=%v decoded=%v", met, err, decoded)
			}
		})
	}
	var item string
	c := updateTestClient{run: func(_ context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
		if in.ReturnValues != types.ReturnValueAllNew {
			t.Fatal(in.ReturnValues)
		}
		return &dynamodb.UpdateItemOutput{}, nil
	}}
	r := NewRepository(c, Codec{EncodeValue: updateTestEncode, DecodeItem: func(map[string]types.AttributeValue, any) error { return decodeErr }})
	if err := r.UpdateWithUpdateExpressionsAndReturnValue(context.Background(), updateTestKey(), &item, UpdateExpressions{Set: {"A": 1}}); !errors.Is(err, decodeErr) {
		t.Fatal(err)
	}
}

func TestInvalidUpdatesNeverReachClient(t *testing.T) {
	c := updateTestClient{run: func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
		t.Fatal("invalid request reached client")
		return nil, nil
	}}
	r := NewRepository(c, Codec{EncodeValue: updateTestEncode})
	for _, exprs := range []UpdateExpressions{
		nil,
		{UpdateExpression("invalid"): {"A": 1}},
		{UpdateExpression("invalid"): {}},
		{Set: {"": 1}},
		{Set: {"A": nil}},
		{Add: {"A": []string{}}},
		{Add: {"A": "text"}},
		{Add: {"A.B": 1}},
		{SetExpr: {"A = ?": 1}},
		{SetExpr: {"A = ?": []any{}}},
	} {
		if err := r.UpdateWithUpdateExpressions(context.Background(), updateTestKey(), exprs); err == nil {
			t.Fatalf("accepted %v", exprs)
		}
	}
}
