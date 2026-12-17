package djoemo

import (
	"context"
	"math"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

func TestQueryClampsRequestLimitWithoutOverflow(t *testing.T) {
	for _, limit := range []int64{1, math.MaxInt32, math.MaxInt32 + 1, math.MaxInt64} {
		fake := queryClientFake{query: func(_ context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
			if in.Limit == nil || int64(*in.Limit) != min(limit, math.MaxInt32) {
				t.Fatalf("request limit = %v for total limit %d", in.Limit, limit)
			}
			return &dynamodb.QueryOutput{}, nil
		}}
		var out []string

		err := NewRepository(fake, queryTestCodec()).QueryWithContext(context.Background(), queryTestQuery().WithLimit(limit), &out)

		if err != nil || len(out) != 0 {
			t.Fatalf("out=%v err=%v", out, err)
		}
	}
}

func TestScanAcceptsRequestLimitBoundaries(t *testing.T) {
	for _, limit := range []int64{0, math.MaxInt32} {
		fake := queryClientFake{scan: func(_ context.Context, in *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
			if limit == 0 {
				if in.Limit != nil {
					t.Fatalf("unlimited scan limit = %v", in.Limit)
				}
			} else if in.Limit == nil || int64(*in.Limit) != limit {
				t.Fatalf("scan limit = %v, want %d", in.Limit, limit)
			}
			return &dynamodb.ScanOutput{}, nil
		}}
		it, err := NewRepository(fake, queryTestCodec()).ScanIteratorWithContext(context.Background(), Key().WithTableName("table"), limit)
		if err != nil {
			t.Fatal(err)
		}

		var out string
		if it.NextItem(&out) || it.Err() != nil {
			t.Fatalf("out=%q err=%v", out, it.Err())
		}
	}
}
