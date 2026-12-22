package djoemo

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func updateTestEncode(value any) (types.AttributeValue, error) {
	switch v := value.(type) {
	case nil:
		return nil, nil
	case types.AttributeValue:
		return v, nil
	case string:
		return &types.AttributeValueMemberS{Value: v}, nil
	case int:
		return &types.AttributeValueMemberN{Value: fmt.Sprint(v)}, nil
	case []string:
		values := make([]types.AttributeValue, len(v))
		for i, s := range v {
			values[i] = &types.AttributeValueMemberS{Value: s}
		}
		return &types.AttributeValueMemberL{Value: values}, nil
	case []int:
		values := make([]types.AttributeValue, len(v))
		for i, n := range v {
			values[i] = &types.AttributeValueMemberN{Value: fmt.Sprint(n)}
		}
		return &types.AttributeValueMemberL{Value: values}, nil
	default:
		return nil, fmt.Errorf("unsupported test value %T", value)
	}
}

func TestConditionSubstitution(t *testing.T) {
	r := NewRepository(nil, Codec{EncodeValue: updateTestEncode})
	expr, names, values, err := r.condition("'Count' = ? AND Meta.$[$] = ?", 4, "a.b", int64(2), "yes")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(expr, "(") || !strings.HasSuffix(expr, ")") || !strings.Contains(expr, "[2]") {
		t.Fatal(expr)
	}
	for token, name := range names {
		if name != "Count" && name != "a.b" {
			t.Fatalf("unexpected name %q", name)
		}
		if !strings.Contains(expr, token) {
			t.Fatalf("unbound name %s", token)
		}
	}
	if len(names) != 2 || len(values) != 2 || values[":c0"].(*types.AttributeValueMemberN).Value != "4" || values[":c1"].(*types.AttributeValueMemberS).Value != "yes" {
		t.Fatalf("names=%v values=%v", names, values)
	}
}

type expressionText string

func (v expressionText) MarshalText() ([]byte, error) { return []byte(v), nil }

func TestNamePlaceholderTypes(t *testing.T) {
	for _, value := range []any{"a.b", expressionText("a.b"), 2, int64(2)} {
		t.Run(fmt.Sprintf("%T", value), func(t *testing.T) {
			r := NewRepository(nil, Codec{EncodeValue: func(any) (types.AttributeValue, error) { t.Fatal("name must not be encoded"); return nil, nil }})
			expr, names, _, err := r.condition("attribute_exists($)", value)
			if err != nil {
				t.Fatal(err)
			}
			switch value.(type) {
			case string, expressionText:
				if len(names) != 1 {
					t.Fatal(names)
				}
			default:
				if expr != "(attribute_exists(2))" {
					t.Fatal(expr)
				}
			}
		})
	}
}

func TestConditionRejectsInvalidArguments(t *testing.T) {
	r := NewRepository(nil, Codec{EncodeValue: updateTestEncode})
	for _, tc := range []struct {
		expr string
		args []any
	}{
		{"", nil},
		{"   ", nil},
		{"A = ?", nil},
		{"A = ?", []any{1, 2}},
		{"$ = ?", []any{true, 1}},
		{"'bad = ?", []any{1}},
		{"A = ?", []any{nil}},
		{"A = :u0", nil},
		{"#sABC = ?", []any{1}},
	} {
		t.Run(tc.expr+fmt.Sprint(tc.args), func(t *testing.T) {
			if _, _, _, err := r.condition(tc.expr, tc.args...); err == nil {
				t.Fatal("accepted invalid expression")
			}
		})
	}
	codecErr := errors.New("codec error")
	r.codec.EncodeValue = func(any) (types.AttributeValue, error) { return nil, codecErr }
	if _, _, _, err := r.condition("A = ?", 1); !errors.Is(err, codecErr) {
		t.Fatal(err)
	}
}

func TestPathEscapesNestedNames(t *testing.T) {
	b := expressionBuilder{}
	path, err := b.path("'User'.Count[0].'a.b'")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(path, "[0].") || len(b.names) != 3 {
		t.Fatalf("%s %v", path, b.names)
	}
	names := make([]string, 0, len(b.names))
	for _, name := range b.names {
		names = append(names, name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"Count", "User", "a.b"}) {
		t.Fatal(names)
	}
	for _, path := range []string{"", "A.", "A..B", "A[-1]", "A[]", "A[1]B", "A = B", "'A", "A.$"} {
		if _, err := b.path(path); err == nil {
			t.Fatalf("accepted %q", path)
		}
	}
}

func TestSetExprPrimitiveAndExplicitDomainArguments(t *testing.T) {
	for _, args := range []any{
		[]string{"1", "2"},
		[]bool{true, false},
		[]int{1, 2},
		[]int8{1, 2},
		[]int16{1, 2},
		[]int32{1, 2},
		[]int64{1, 2},
		[]uint{1, 2},
		[]uint8{1, 2},
		[]uint16{1, 2},
		[]uint32{1, 2},
		[]uint64{1, 2},
		[]float32{1, 2},
		[]float64{1, 2},
		[]types.AttributeValue{&types.AttributeValueMemberN{Value: "1"}, &types.AttributeValueMemberN{Value: "2"}},
		[]any{expressionText("1"), expressionText("2")},
	} {
		t.Run(fmt.Sprintf("%T", args), func(t *testing.T) {
			encodings := 0
			want := []string{"1", "2"}
			if _, boolean := args.([]bool); boolean {
				want = []string{"true", "false"}
			}
			called := false
			c := updateTestClient{run: func(_ context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
				called = true
				if *in.UpdateExpression != "SET #sIE = :u0, #sII = :u1" || len(in.ExpressionAttributeValues) != 2 || len(in.ExpressionAttributeNames) != 2 {
					t.Fatalf("request: %+v", in)
				}
				for i, want := range want {
					av, ok := in.ExpressionAttributeValues[fmt.Sprintf(":u%d", i)].(*types.AttributeValueMemberS)
					if !ok || av.Value != want {
						t.Fatalf("argument %d: got %v, want %q", i, av, want)
					}
				}
				return &dynamodb.UpdateItemOutput{}, nil
			}}
			codec := Codec{EncodeValue: func(value any) (types.AttributeValue, error) {
				encodings++
				if av, ok := value.(*types.AttributeValueMemberN); ok {
					return &types.AttributeValueMemberS{Value: av.Value}, nil
				}
				return &types.AttributeValueMemberS{Value: fmt.Sprint(value)}, nil
			}}
			key := Key().WithTableName("items").WithHashKeyName("id").WithHashKey("key")
			err := NewRepository(c, codec).UpdateWithContext(context.Background(), SetExpr, key, map[string]any{"'A' = ?, 'B' = ?": args})
			if err != nil || !called || encodings != 3 {
				t.Fatalf("called=%v encodings=%d err=%v", called, encodings, err)
			}
		})
	}
}

func TestSetExprRejectsUnsupportedArgumentContainers(t *testing.T) {
	for _, args := range []any{nil, 1, [1]int{1}, []expressionText{"domain"}, []struct{ ID int }{{1}}} {
		t.Run(fmt.Sprintf("%T", args), func(t *testing.T) {
			c := updateTestClient{run: func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
				t.Fatal("invalid arguments reached client")
				return nil, nil
			}}
			err := NewRepository(c, Codec{EncodeValue: updateTestEncode}).UpdateWithContext(context.Background(), SetExpr, updateTestKey(), map[string]any{"'A' = ?": args})
			if !errors.Is(err, errExpression) || !strings.Contains(err.Error(), fmt.Sprintf("got %T", args)) || !strings.Contains(err.Error(), "[]any for domain types") {
				t.Fatalf("imprecise rejection: %v", err)
			}
		})
	}
}
