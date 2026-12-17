package djoemo

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type batchClient struct {
	Client
	get   func(context.Context, *dynamodb.BatchGetItemInput) (*dynamodb.BatchGetItemOutput, error)
	write func(context.Context, *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error)
}

func (c batchClient) BatchGetItem(ctx context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	return c.get(ctx, in)
}

func (c batchClient) BatchWriteItem(ctx context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	return c.write(ctx, in)
}

func batchTestKeys(n int) []KeyInterface {
	keys := make([]KeyInterface, n)
	for i := range keys {
		keys[i] = Key().WithTableName("items").WithHashKeyName("id").WithHashKey(fmt.Sprint(i))
	}
	return keys
}

func batchTestCodec() Codec {
	return Codec{
		EncodeValue: func(v any) (types.AttributeValue, error) {
			return &types.AttributeValueMemberS{Value: v.(string)}, nil
		},
		EncodeItems: func(v any) ([]map[string]types.AttributeValue, error) {
			return v.([]map[string]types.AttributeValue), nil
		},
		DecodeItems: func(items []map[string]types.AttributeValue, out any) error {
			*out.(*[]map[string]types.AttributeValue) = items
			return nil
		},
	}
}

func TestBatchGetSplitsAndRetriesOnlyUnprocessed(t *testing.T) {
	var sizes []int
	c := batchClient{get: func(_ context.Context, in *dynamodb.BatchGetItemInput) (*dynamodb.BatchGetItemOutput, error) {
		keys := in.RequestItems["items"].Keys
		sizes = append(sizes, len(keys))
		out := &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{"items": keys}}
		if len(sizes) == 1 {
			out.Responses["items"] = keys[:99]
			out.UnprocessedKeys = map[string]types.KeysAndAttributes{"items": {Keys: keys[99:]}}
		}
		return out, nil
	}}
	var items []map[string]types.AttributeValue
	found, err := NewRepository(c, batchTestCodec()).BatchGetItemsWithContext(context.Background(), batchTestKeys(201), &items)
	if err != nil || !found || !slices.Equal(sizes, []int{100, 1, 100, 1}) || len(items) != 201 {
		t.Fatalf("found=%v err=%v sizes=%v items=%d", found, err, sizes, len(items))
	}
	for i, item := range items {
		if item["id"].(*types.AttributeValueMemberS).Value != fmt.Sprint(i) {
			t.Fatalf("missing or repeated item at %d: %v", i, item)
		}
	}
}

func TestBatchWritesSplitAndRetryOnlyUnprocessed(t *testing.T) {
	for _, save := range []bool{false, true} {
		t.Run(fmt.Sprintf("save=%v", save), func(t *testing.T) {
			var sizes []int
			var processed []string
			c := batchClient{write: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
				writes := in.RequestItems["items"]
				sizes = append(sizes, len(writes))
				out := &dynamodb.BatchWriteItemOutput{}
				if len(sizes) == 1 {
					out.UnprocessedItems = map[string][]types.WriteRequest{"items": writes[24:]}
					writes = writes[:24]
				}
				for _, write := range writes {
					var item map[string]types.AttributeValue
					if save {
						item = write.PutRequest.Item
					} else {
						item = write.DeleteRequest.Key
					}
					processed = append(processed, item["id"].(*types.AttributeValueMemberS).Value)
				}
				return out, nil
			}}
			r := NewRepository(c, batchTestCodec())
			keys := batchTestKeys(51)
			var err error
			if save {
				items := make([]map[string]types.AttributeValue, len(keys))
				for i := range items {
					items[i] = map[string]types.AttributeValue{"id": &types.AttributeValueMemberS{Value: fmt.Sprint(i)}}
				}
				err = r.SaveItemsWithContext(context.Background(), keys[0], items)
			} else {
				err = r.DeleteItemsWithContext(context.Background(), keys)
			}
			if err != nil || !slices.Equal(sizes, []int{25, 1, 25, 1}) || len(processed) != 51 {
				t.Fatalf("err=%v sizes=%v processed=%v", err, sizes, processed)
			}
			for i, id := range processed {
				if id != fmt.Sprint(i) {
					t.Fatalf("missing or repeated write at %d: %s", i, id)
				}
			}
		})
	}
}

func TestBatchFailuresStopWithoutPublishingGetResults(t *testing.T) {
	sdkErr := errors.New("service unavailable")
	for _, mode := range []string{"sdk", "cancel", "exhaust"} {
		for _, get := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/get=%v", mode, get), func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				calls := 0
				failure := func() error {
					calls++
					switch mode {
					case "sdk":
						return sdkErr
					case "cancel":
						cancel()
					}
					return nil
				}
				c := batchClient{
					get: func(_ context.Context, in *dynamodb.BatchGetItemInput) (*dynamodb.BatchGetItemOutput, error) {
						err := failure()
						return &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{"items": {{"partial": &types.AttributeValueMemberS{Value: "partial"}}}}, UnprocessedKeys: in.RequestItems}, err
					},
					write: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
						err := failure()
						return &dynamodb.BatchWriteItemOutput{UnprocessedItems: in.RequestItems}, err
					},
				}
				codec := batchTestCodec()
				codec.DecodeItems = func([]map[string]types.AttributeValue, any) error { t.Fatal("published partial results"); return nil }
				r := NewRepository(c, codec)
				r.sleep = func(context.Context, time.Duration) error { return nil }
				var err error
				if get {
					found, getErr := r.BatchGetItemsWithContext(ctx, batchTestKeys(1), nil)
					err = getErr
					if found {
						t.Fatal("found on failure")
					}
				} else {
					err = r.DeleteItemsWithContext(ctx, batchTestKeys(1))
				}
				want, count := sdkErr, 1
				switch mode {
				case "cancel":
					want = context.Canceled
				case "exhaust":
					want, count = ErrBatchRetryExhausted, 10
				}
				if !errors.Is(err, want) || calls != count {
					t.Fatalf("err=%v calls=%d want=%v/%d", err, calls, want, count)
				}
			})
		}
	}
}

func TestBatchValidatesAllKeysBeforeCallingClient(t *testing.T) {
	for _, keys := range [][]KeyInterface{
		{batchTestKeys(1)[0], Key().WithTableName("other").WithHashKeyName("id").WithHashKey("x")},
		{batchTestKeys(1)[0], Key().WithTableName("items").WithHashKeyName("other").WithHashKey("x")},
		{batchTestKeys(1)[0], Key().WithTableName("items").WithHashKeyName("id").WithHashKey("x").WithRangeKeyName("sort").WithRangeKey("y")},
	} {
		r := NewRepository(batchClient{}, batchTestCodec())
		if _, err := r.BatchGetItemsWithContext(context.Background(), keys, nil); !errors.Is(err, ErrInvalidBatchRequest) {
			t.Fatalf("get: %v", err)
		}
		if err := r.DeleteItemsWithContext(context.Background(), keys); !errors.Is(err, ErrInvalidBatchRequest) {
			t.Fatalf("delete: %v", err)
		}
	}
}

func TestBatchGetDoesNotPublishEarlierChunksOnLaterError(t *testing.T) {
	want := errors.New("later chunk failed")
	calls := 0
	c := batchClient{get: func(_ context.Context, in *dynamodb.BatchGetItemInput) (*dynamodb.BatchGetItemOutput, error) {
		calls++
		if calls == 2 {
			return nil, want
		}
		return &dynamodb.BatchGetItemOutput{Responses: map[string][]map[string]types.AttributeValue{"items": in.RequestItems["items"].Keys}}, nil
	}}
	items := []map[string]types.AttributeValue{{"original": &types.AttributeValueMemberS{Value: "keep"}}}
	found, err := NewRepository(c, batchTestCodec()).BatchGetItemsWithContext(context.Background(), batchTestKeys(101), &items)
	if found || !errors.Is(err, want) || len(items) != 1 || items[0]["original"] == nil {
		t.Fatalf("found=%v err=%v items=%v", found, err, items)
	}
}

func TestBatchForwardsDuplicatesAndPreservesServiceError(t *testing.T) {
	want := errors.New("duplicate keys")
	c := batchClient{
		get: func(_ context.Context, in *dynamodb.BatchGetItemInput) (*dynamodb.BatchGetItemOutput, error) {
			if len(in.RequestItems["items"].Keys) != 2 {
				t.Fatal("deduplicated get")
			}
			return nil, want
		},
		write: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
			if len(in.RequestItems["items"]) != 2 {
				t.Fatal("deduplicated write")
			}
			return nil, want
		},
	}
	r := NewRepository(c, batchTestCodec())
	k := batchTestKeys(1)[0]
	keys := []KeyInterface{k, k}
	if _, err := r.BatchGetItemsWithContext(context.Background(), keys, nil); !errors.Is(err, want) {
		t.Fatal(err)
	}
	if err := r.DeleteItemsWithContext(context.Background(), keys); !errors.Is(err, want) {
		t.Fatal(err)
	}
	item := map[string]types.AttributeValue{"id": &types.AttributeValueMemberS{Value: "0"}}
	if err := r.SaveItemsWithContext(context.Background(), k, []map[string]types.AttributeValue{item, item}); !errors.Is(err, want) {
		t.Fatal(err)
	}
}

func TestBatchRetriesBackOffWithinBudget(t *testing.T) {
	nominal := []time.Duration{
		25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 200 * time.Millisecond,
		400 * time.Millisecond, 800 * time.Millisecond, time.Second, time.Second, time.Second,
	}
	calls := 0
	c := batchClient{write: func(_ context.Context, in *dynamodb.BatchWriteItemInput) (*dynamodb.BatchWriteItemOutput, error) {
		calls++
		return &dynamodb.BatchWriteItemOutput{UnprocessedItems: in.RequestItems}, nil
	}}
	r := NewRepository(c, batchTestCodec())
	var delays []time.Duration
	r.sleep = func(_ context.Context, d time.Duration) error {
		delays = append(delays, d)
		return nil
	}

	err := r.DeleteItemsWithContext(context.Background(), batchTestKeys(1))

	if !errors.Is(err, ErrBatchRetryExhausted) || calls != len(nominal)+1 || len(delays) != len(nominal) {
		t.Fatalf("err=%v calls=%d delays=%v", err, calls, delays)
	}
	var total time.Duration
	for i, delay := range delays {
		if delay < nominal[i]/2 || delay > nominal[i] {
			t.Fatalf("retry %d waited %s, want within [%s, %s]", i+1, delay, nominal[i]/2, nominal[i])
		}
		total += delay
	}
	if total > batchRetryBudget {
		t.Fatalf("waited %s, budget is %s", total, batchRetryBudget)
	}
}
