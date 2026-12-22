package djoemo

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type queryClientFake struct {
	Client
	query func(context.Context, *dynamodb.QueryInput) (*dynamodb.QueryOutput, error)
	scan  func(context.Context, *dynamodb.ScanInput) (*dynamodb.ScanOutput, error)
}

func (f queryClientFake) Query(ctx context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	return f.query(ctx, in)
}

func (f queryClientFake) Scan(ctx context.Context, in *dynamodb.ScanInput, _ ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	return f.scan(ctx, in)
}

func queryTestCodec() Codec {
	return Codec{
		EncodeValue: func(v any) (types.AttributeValue, error) {
			switch value := v.(type) {
			case string:
				return &types.AttributeValueMemberS{Value: value}, nil
			case []string:
				list := &types.AttributeValueMemberL{}
				for _, s := range value {
					list.Value = append(list.Value, &types.AttributeValueMemberS{Value: s})
				}
				return list, nil
			default:
				return nil, ErrInvalidHashKeyValue
			}
		},
		DecodeItems: func(items []map[string]types.AttributeValue, out any) error {
			dest, ok := out.(*[]string)
			if !ok || dest == nil {
				return ErrInvalidPointerSliceType
			}
			values := make([]string, 0, len(items))
			for _, item := range items {
				values = append(values, item["id"].(*types.AttributeValueMemberS).Value)
			}
			*dest = values
			return nil
		},
		DecodeItem: func(item map[string]types.AttributeValue, out any) error {
			dest, ok := out.(*string)
			if !ok {
				return ErrInvalidSliceType
			}
			*dest = item["id"].(*types.AttributeValueMemberS).Value
			return nil
		},
	}
}

func queryTestItem(id string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"id": &types.AttributeValueMemberS{Value: id}}
}

func queryTestQuery() *query {
	return Query().WithTableName("table").WithHashKeyName("hash").WithHashKey("value")
}

func TestQueryPaginationLimitAndDescending(t *testing.T) {
	calls := 0
	fake := queryClientFake{query: func(_ context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		calls++
		if in.ScanIndexForward == nil || *in.ScanIndexForward {
			t.Fatal("expected descending traversal")
		}
		wantLimit := int32(2)
		if calls == 3 {
			wantLimit = 1
		}
		if in.Limit == nil || *in.Limit != wantLimit {
			t.Fatalf("limit = %v", in.Limit)
		}
		if calls > 1 && len(in.ExclusiveStartKey) == 0 {
			t.Fatal("missing continuation key")
		}
		switch calls {
		case 1:
			return &dynamodb.QueryOutput{LastEvaluatedKey: queryTestItem("a")}, nil
		case 2:
			return &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{queryTestItem("b")}, LastEvaluatedKey: queryTestItem("b")}, nil
		case 3:
			return &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{queryTestItem("c")}, LastEvaluatedKey: queryTestItem("c")}, nil
		default:
			t.Fatal("query continued after total limit")
			return nil, nil
		}
	}}
	var out []string
	err := NewRepository(fake, queryTestCodec()).QueryWithContext(context.Background(), queryTestQuery().WithLimit(2).WithDescending(), &out)
	if err != nil || !slices.Equal(out, []string{"b", "c"}) || calls != 3 {
		t.Fatalf("out=%v calls=%d err=%v", out, calls, err)
	}
}

func TestQueryFailurePreservesOutput(t *testing.T) {
	for _, cancellation := range []bool{false, true} {
		t.Run(map[bool]string{false: "service", true: "cancellation"}[cancellation], func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			failure := errors.New("second page failed")
			calls := 0
			fake := queryClientFake{query: func(context.Context, *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
				calls++
				if calls == 1 {
					if cancellation {
						cancel()
					}
					return &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{queryTestItem("partial")}, LastEvaluatedKey: queryTestItem("next")}, nil
				}
				return nil, failure
			}}
			out := []string{"original"}
			err := NewRepository(fake, queryTestCodec()).QueryWithContext(ctx, queryTestQuery(), &out)
			if cancellation {
				failure = context.Canceled
			}
			if !errors.Is(err, failure) || !slices.Equal(out, []string{"original"}) {
				t.Fatalf("out=%v err=%v", out, err)
			}
		})
	}
}

func TestQueryRangeOperatorsAndSafeNames(t *testing.T) {
	for _, tc := range []struct {
		op    Operator
		want  string
		value any
	}{
		{Equal, "#r = :r", "x"},
		{Less, "#r < :r", "x"},
		{LessOrEqual, "#r <= :r", "x"},
		{Greater, "#r > :r", "x"},
		{GreaterOrEqual, "#r >= :r", "x"},
		{BeginsWith, "begins_with(#r, :r)", "x"},
		{Between, "#r BETWEEN :r AND :r2", []string{"a", "z"}},
	} {
		t.Run(string(tc.op), func(t *testing.T) {
			fake := queryClientFake{query: func(_ context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
				if *in.KeyConditionExpression != "#h = :h AND "+tc.want || in.ExpressionAttributeNames["#r"] != "Size.bad) OR injected" {
					t.Fatalf("unsafe condition: %+v", in)
				}
				if tc.op == Between && in.ExpressionAttributeValues[":r2"].(*types.AttributeValueMemberS).Value != "z" {
					t.Fatal("missing upper bound")
				}
				return &dynamodb.QueryOutput{}, nil
			}}
			q := queryTestQuery().WithRangeKeyName("Size.bad) OR injected").WithRangeKey(tc.value).WithRangeOp(tc.op)
			var out []string
			if err := NewRepository(fake, queryTestCodec()).QueryWithContext(context.Background(), q, &out); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestQueryValidationAndCodecErrors(t *testing.T) {
	for _, q := range []*query{
		queryTestQuery().WithTableName(""), queryTestQuery().WithTableName("bad name"), queryTestQuery().WithHashKeyName(""),
		queryTestQuery().WithHashKey(nil), queryTestQuery().WithHashKey(12),
		queryTestQuery().WithRangeKeyName("").WithRangeKey("x"),
		queryTestQuery().WithRangeKeyName("sort").WithRangeKey("x").WithRangeOp(NotEqual),
		queryTestQuery().WithRangeKeyName("sort").WithRangeKey([]string{"x"}).WithRangeOp(Between),
	} {
		repo := NewRepository(queryClientFake{query: func(context.Context, *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
			t.Fatal("invalid query sent")
			return nil, nil
		}}, queryTestCodec())
		var out []string
		if err := repo.QueryWithContext(context.Background(), q, &out); err == nil {
			t.Fatal("accepted invalid query")
		}
	}
	repo := NewRepository(queryClientFake{query: func(context.Context, *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		return &dynamodb.QueryOutput{}, nil
	}}, queryTestCodec())
	if err := repo.QueryWithContext(context.Background(), queryTestQuery(), "invalid"); !errors.Is(err, ErrInvalidPointerSliceType) {
		t.Fatal(err)
	}
}

func TestIndexReadModes(t *testing.T) {
	for _, mode := range []string{"hash", "range", "one", "query", "empty"} {
		t.Run(mode, func(t *testing.T) {
			fake := queryClientFake{query: func(_ context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
				if in.IndexName == nil || *in.IndexName != "index" {
					t.Fatal("missing index")
				}
				wantRange := mode == "range" || mode == "one" || mode == "query"
				if strings.Contains(*in.KeyConditionExpression, "#r") != wantRange {
					t.Fatal("incorrect range handling")
				}
				if mode == "empty" {
					return &dynamodb.QueryOutput{}, nil
				}
				return &dynamodb.QueryOutput{Items: []map[string]types.AttributeValue{queryTestItem("result")}}, nil
			}}
			index := NewRepository(fake, queryTestCodec()).GIndex("index")
			key := queryTestQuery().WithRangeKeyName("sort").WithRangeKey("x")
			var out []string
			var found bool
			var err error
			switch mode {
			case "hash", "empty":
				found, err = index.GetItemsWithContext(context.Background(), key, &out)
			case "range":
				found, err = index.GetItemsWithRangeWithContext(context.Background(), key, &out)
			case "one":
				var item string
				found, err = index.GetItemWithContext(context.Background(), key, &item)
				out = []string{item}
			case "query":
				err = index.QueryWithContext(context.Background(), key, &out)
				found = len(out) > 0
			}
			if err != nil || found != (mode != "empty") || (found && !slices.Equal(out, []string{"result"})) {
				t.Fatalf("out=%v found=%v err=%v", out, found, err)
			}
		})
	}
}

func TestScanEmptyPagesAndStickyErrors(t *testing.T) {
	for _, kind := range []string{"complete", "service", "decode", "cancel"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			calls := 0
			failure := errors.New("scan failure")
			fake := queryClientFake{scan: func(_ context.Context, in *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
				calls++
				if *in.Limit != 1 || (calls > 1 && len(in.ExclusiveStartKey) == 0) {
					t.Fatal("invalid scan pagination")
				}
				if calls <= 2 {
					return &dynamodb.ScanOutput{LastEvaluatedKey: queryTestItem("next")}, nil
				}
				if kind == "service" {
					return nil, failure
				}
				return &dynamodb.ScanOutput{Items: []map[string]types.AttributeValue{queryTestItem("done")}}, nil
			}}
			it, err := NewRepository(fake, queryTestCodec()).ScanIteratorWithContext(ctx, Key().WithTableName("table"), 1)
			if err != nil {
				t.Fatal(err)
			}
			var out string
			var dest any = &out
			if kind == "decode" {
				dest = 1
				failure = ErrInvalidSliceType
			}
			if kind == "cancel" {
				cancel()
				failure = context.Canceled
			}
			got := it.NextItem(dest)
			if kind == "complete" {
				if !got || out != "done" || it.Err() != nil {
					t.Fatalf("out=%s err=%v", out, it.Err())
				}
			} else if got || !errors.Is(it.Err(), failure) {
				t.Fatalf("got=%v err=%v", got, it.Err())
			}
			before := calls
			if it.NextItem(&out) || calls != before {
				t.Fatal("iterator resumed after termination")
			}
			if kind != "complete" && !errors.Is(it.Err(), failure) {
				t.Fatal("lost first error")
			}
		})
	}
}

func TestScanRejectsInvalidNamesAndLimits(t *testing.T) {
	repo := NewRepository(queryClientFake{}, queryTestCodec())
	for _, limit := range []int64{-1, math.MaxInt32 + 1} {
		if _, err := repo.ScanIteratorWithContext(context.Background(), Key().WithTableName("table"), limit); err == nil {
			t.Fatal("accepted invalid limit")
		}
	}
	if _, err := repo.ScanIteratorWithContext(context.Background(), Key(), 0); !errors.Is(err, ErrInvalidTableName) {
		t.Fatal(err)
	}
	var out []string
	if _, err := repo.GIndex("").GetItemsWithContext(context.Background(), queryTestQuery(), &out); err == nil {
		t.Fatal("accepted empty index")
	}
}
