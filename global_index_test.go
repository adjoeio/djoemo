package djoemo

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestIndexSingleReadRejectsAmbiguousResultsWithoutChangingOutput(t *testing.T) {
	for _, separatePages := range []bool{false, true} {
		name := "same page"
		if separatePages {
			name = "separate pages"
		}
		t.Run(name, func(t *testing.T) {
			calls := 0
			fake := queryClientFake{query: func(_ context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
				calls++
				if calls > 2 {
					t.Fatal("continued after finding two matches")
				}
				wantLimit := int32(2)
				if calls == 2 {
					wantLimit = 1
				}
				if in.Limit == nil || *in.Limit != wantLimit {
					t.Fatalf("limit = %v, want %d", in.Limit, wantLimit)
				}
				if calls == 2 && !reflect.DeepEqual(in.ExclusiveStartKey, queryTestItem("first")) {
					t.Fatalf("continuation key = %v", in.ExclusiveStartKey)
				}
				items := []map[string]types.AttributeValue{queryTestItem("first"), queryTestItem("second")}
				if separatePages {
					items = items[calls-1 : calls]
				}
				// Keep returning a continuation key: the result limit must stop pagination.
				return &dynamodb.QueryOutput{Items: items, LastEvaluatedKey: queryTestItem("first")}, nil
			}}
			out := "original"
			index := NewRepository(fake, queryTestCodec()).GIndex("index")

			found, err := index.GetItemWithContext(context.Background(), queryTestQuery(), &out)

			if found || !errors.Is(err, ErrTooMany) || out != "original" {
				t.Fatalf("found=%v out=%q err=%v", found, out, err)
			}
		})
	}
}

func TestIndexSingleReadCompletesPaginationBeforeDecoding(t *testing.T) {
	failure := errors.New("later page failed")
	for _, tc := range []struct {
		name  string
		pages [][]string
		err   error
		found bool
		want  string
	}{
		{"missing", [][]string{nil, nil}, nil, false, "original"},
		{"unique after empty page", [][]string{nil, {"unique"}}, nil, true, "unique"},
		{"unique before empty page", [][]string{{"unique"}, nil}, nil, true, "unique"},
		{"later page failure", [][]string{{"partial"}, nil}, failure, false, "original"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			fake := queryClientFake{query: func(_ context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
				if calls >= len(tc.pages) {
					t.Fatal("continued after final page")
				}
				if calls > 0 && !reflect.DeepEqual(in.ExclusiveStartKey, queryTestItem("next")) {
					t.Fatalf("continuation key = %v", in.ExclusiveStartKey)
				}
				page := &dynamodb.QueryOutput{}
				for _, id := range tc.pages[calls] {
					page.Items = append(page.Items, queryTestItem(id))
				}
				calls++
				if calls < len(tc.pages) {
					page.LastEvaluatedKey = queryTestItem("next")
					return page, nil
				}
				return page, tc.err
			}}
			out := "original"
			index := NewRepository(fake, queryTestCodec()).GIndex("index")

			found, err := index.GetItemWithContext(context.Background(), queryTestQuery(), &out)

			if found != tc.found || !errors.Is(err, tc.err) || out != tc.want || calls != len(tc.pages) {
				t.Fatalf("found=%v out=%q calls=%d err=%v", found, out, calls, err)
			}
		})
	}
}
