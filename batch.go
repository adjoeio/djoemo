package djoemo

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// ErrBatchRetryExhausted means DynamoDB still returned unprocessed requests
// after the retry budget of one chunk was spent. Writes may have partially succeeded.
var ErrBatchRetryExhausted = errors.New("batch unprocessed requests exhausted retries")

// Unprocessed requests mean DynamoDB is throttling. Each chunk retries with
// exponential backoff until the nominal delays would exceed the budget: nine
// retries, waiting between 2.3s and 4.6s in total. The context ends it sooner.
const (
	batchRetryBudget  = 5 * time.Second
	batchRetryBase    = 25 * time.Millisecond
	batchRetryCeiling = time.Second
)

// batchRetryDelay returns the nominal delay before the given retry (1-based),
// or false once the budget is spent.
func batchRetryDelay(retry int) (time.Duration, bool) {
	var spent time.Duration
	for n := 1; ; n++ {
		delay := batchRetryCeiling
		if shift := n - 1; shift < 16 && batchRetryBase<<shift < batchRetryCeiling {
			delay = batchRetryBase << shift
		}
		if spent += delay; spent > batchRetryBudget {
			return 0, false
		}
		if n == retry {
			return delay, true
		}
	}
}

// BatchGetItemsWithContext gets items in groups of at most 100 keys. Results
// are decoded only after every group and its unprocessed keys have succeeded.
func (r *Repository) BatchGetItemsWithContext(ctx context.Context, keys []KeyInterface, out any) (found bool, err error) {
	record := r.recordAll(ctx, OpRead, keys)
	defer func() { record(err) }()
	if len(keys) == 0 {
		return false, nil
	}
	encoded, err := r.batchKeys(keys)
	if err != nil {
		return false, err
	}
	table := keys[0].TableName()
	var items []map[string]types.AttributeValue
	for start := 0; start < len(encoded); start += 100 {
		pending := map[string]types.KeysAndAttributes{
			table: {Keys: encoded[start:min(start+100, len(encoded))]},
		}
		for attempt := 0; ; attempt++ {
			if err = r.batchWait(ctx, attempt); err != nil {
				return false, err
			}
			response, callErr := r.client.BatchGetItem(ctx, &dynamodb.BatchGetItemInput{RequestItems: pending})
			if callErr != nil {
				return false, callErr
			}
			items = append(items, response.Responses[table]...)
			pending = response.UnprocessedKeys
			if len(pending[table].Keys) == 0 {
				break
			}
		}
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	if err = r.codec.DecodeItems(items, out); err != nil {
		return false, err
	}
	return len(items) > 0, nil
}

// SaveItemsWithContext puts items in groups of at most 25 writes. The key only
// names the table; each item carries its own key attributes. Duplicate keys are
// forwarded unchanged, as in v0.3, and may be rejected by DynamoDB.
func (r *Repository) SaveItemsWithContext(ctx context.Context, key KeyInterface, items any) (err error) {
	record := r.record(ctx, OpCommit, key)
	defer func() { record(err) }()
	if err = validTable(key); err != nil {
		return err
	}
	encoded, err := r.codec.EncodeItems(items)
	if err != nil {
		return err
	}
	writes := make([]types.WriteRequest, len(encoded))
	for i, item := range encoded {
		writes[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: item}}
	}
	return r.batchWrite(ctx, key.TableName(), writes)
}

// DeleteItemsWithContext deletes keys sharing one table and primary-key shape.
func (r *Repository) DeleteItemsWithContext(ctx context.Context, keys []KeyInterface) (err error) {
	record := r.recordAll(ctx, OpDelete, keys)
	defer func() { record(err) }()
	if len(keys) == 0 {
		return nil
	}
	encoded, err := r.batchKeys(keys)
	if err != nil {
		return err
	}
	writes := make([]types.WriteRequest, len(encoded))
	for i, key := range encoded {
		writes[i] = types.WriteRequest{DeleteRequest: &types.DeleteRequest{Key: key}}
	}
	return r.batchWrite(ctx, keys[0].TableName(), writes)
}

func (r *Repository) batchKeys(keys []KeyInterface) ([]map[string]types.AttributeValue, error) {
	encoded := make([]map[string]types.AttributeValue, len(keys))
	var first KeyInterface
	var firstRange string
	for i, key := range keys {
		item, err := r.key(key)
		if err != nil {
			return nil, err
		}
		// r.key accepted this key, so its range attribute is well formed.
		rangeName, _, _ := rangeKey(key, false)
		if i == 0 {
			first, firstRange = key, rangeName
		} else if key.TableName() != first.TableName() || *key.HashKeyName() != *first.HashKeyName() || rangeName != firstRange {
			return nil, ErrInvalidBatchRequest
		}
		encoded[i] = item
	}
	return encoded, nil
}

func (r *Repository) batchWrite(ctx context.Context, table string, writes []types.WriteRequest) error {
	for start := 0; start < len(writes); start += 25 {
		pending := map[string][]types.WriteRequest{table: writes[start:min(start+25, len(writes))]}
		for attempt := 0; ; attempt++ {
			if err := r.batchWait(ctx, attempt); err != nil {
				return err
			}
			response, err := r.client.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{RequestItems: pending})
			if err != nil {
				return err
			}
			pending = response.UnprocessedItems
			if len(pending[table]) == 0 {
				break
			}
		}
	}
	return ctx.Err()
}

// batchWait blocks before a retry. Half of every delay is random so that
// writers throttled together do not retry together.
func (r *Repository) batchWait(ctx context.Context, attempt int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if attempt == 0 {
		return nil
	}
	delay, ok := batchRetryDelay(attempt)
	if !ok {
		return fmt.Errorf("%w after %d attempts", ErrBatchRetryExhausted, attempt)
	}
	delay = delay/2 + rand.N(delay/2+1)
	if r.sleep != nil {
		return r.sleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}
