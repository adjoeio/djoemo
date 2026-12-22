package djoemo

import (
	"context"
	"errors"
	"math"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var (
	errQueryRangeName = errors.New("invalid range key name")
	errQueryOperator  = errors.New("invalid query range operator")
	errQueryBetween   = errors.New("BETWEEN requires two range values")
	queryResourceName = regexp.MustCompile(`^[A-Za-z0-9_.-]{3,255}$`)
)

func (r *Repository) QueryWithContext(ctx context.Context, q QueryInterface, out any) (err error) {
	record := r.record(ctx, OpRead, q)
	defer func() { record(err) }()
	in, err := r.queryInput(q)
	if err != nil {
		return err
	}
	items, err := r.queryPages(ctx, in, queryResultLimit(q))
	if err != nil {
		return err
	}
	return r.codec.DecodeItems(items, out)
}

func (r *Repository) GetItemsWithContext(ctx context.Context, key KeyInterface, out any) (found bool, err error) {
	record := r.record(ctx, OpRead, key)
	defer func() { record(err) }()
	in, err := r.hashQueryInput(key)
	if err != nil {
		return false, err
	}
	return r.queryItems(ctx, in, out)
}

func (r *Repository) hashQueryInput(key KeyInterface) (*dynamodb.QueryInput, error) {
	if key == nil || !queryResourceName.MatchString(key.TableName()) {
		return nil, ErrInvalidTableName
	}
	if key.HashKeyName() == nil || !queryAttributeName(*key.HashKeyName()) {
		return nil, ErrInvalidHashKeyName
	}
	if key.HashKey() == nil {
		return nil, ErrInvalidHashKeyValue
	}
	hash, err := r.value(key.HashKey())
	if err != nil {
		return nil, err
	}
	table, expression := key.TableName(), "#h = :h"
	return &dynamodb.QueryInput{
		TableName: &table, KeyConditionExpression: &expression,
		ExpressionAttributeNames:  map[string]string{"#h": *key.HashKeyName()},
		ExpressionAttributeValues: map[string]types.AttributeValue{":h": hash},
	}, nil
}

func queryAttributeName(name string) bool {
	return strings.TrimSpace(name) != "" && len(name) <= 65535 && utf8.ValidString(name)
}

func queryResultLimit(q QueryInterface) int64 {
	if limit := q.Limit(); limit != nil && *limit > 0 {
		return *limit
	}
	return 0
}

func (r *Repository) queryInput(q QueryInterface) (*dynamodb.QueryInput, error) {
	in, err := r.hashQueryInput(q)
	if err != nil {
		return nil, err
	}
	if err = r.queryRange(in, q); err != nil {
		return nil, err
	}
	forward := !q.Descending()
	in.ScanIndexForward = &forward
	// Keep the total result limit separate from the SDK's per-request limit.
	return in, nil
}

func (r *Repository) queryRange(in *dynamodb.QueryInput, q QueryInterface) error {
	if q.RangeKeyName() == nil || q.RangeKey() == nil {
		return nil
	}
	// v1 models of hash-only tables report an empty range name and value.
	if text, ok := q.RangeKey().(string); ok && text == "" && *q.RangeKeyName() == "" {
		return nil
	}
	if !queryAttributeName(*q.RangeKeyName()) {
		return errQueryRangeName
	}
	var comparison string
	switch q.RangeOp() {
	case "", Equal:
		comparison = "#r = :r"
	case Less:
		comparison = "#r < :r"
	case LessOrEqual:
		comparison = "#r <= :r"
	case Greater:
		comparison = "#r > :r"
	case GreaterOrEqual:
		comparison = "#r >= :r"
	case BeginsWith:
		comparison = "begins_with(#r, :r)"
	case Between:
		comparison = "#r BETWEEN :r AND :r2"
	case NotEqual:
		return errQueryOperator
	default:
		return errQueryOperator
	}
	value, err := r.value(q.RangeKey())
	if err != nil {
		return err
	}
	if q.RangeOp() == Between {
		list, ok := value.(*types.AttributeValueMemberL)
		if !ok || len(list.Value) != 2 {
			return errQueryBetween
		}
		value = list.Value[0]
		in.ExpressionAttributeValues[":r2"] = list.Value[1]
	}
	in.ExpressionAttributeValues[":r"] = value
	in.ExpressionAttributeNames["#r"] = *q.RangeKeyName()
	expression := *in.KeyConditionExpression + " AND " + comparison
	in.KeyConditionExpression = &expression
	return nil
}

// queryPages accumulates raw items before decoding, so a failed later page
// never publishes a partial result to the caller.
func (r *Repository) queryPages(ctx context.Context, in *dynamodb.QueryInput, limit int64) ([]map[string]types.AttributeValue, error) {
	input := *in
	items := make([]map[string]types.AttributeValue, 0)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		remaining := limit - int64(len(items))
		if remaining > 0 && remaining <= math.MaxInt32 {
			pageLimit := int32(remaining)
			input.Limit = &pageLimit
		} else if remaining > math.MaxInt32 {
			pageLimit := int32(math.MaxInt32)
			input.Limit = &pageLimit
		}
		page, err := r.client.Query(ctx, &input)
		if err != nil {
			return nil, err
		}
		items = append(items, page.Items...)
		if limit > 0 && int64(len(items)) >= limit {
			items = items[:limit]
			break
		}
		if len(page.LastEvaluatedKey) == 0 {
			break
		}
		input.ExclusiveStartKey = page.LastEvaluatedKey
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func (r *Repository) queryItems(ctx context.Context, in *dynamodb.QueryInput, out any) (bool, error) {
	items, err := r.queryPages(ctx, in, 0)
	if err != nil {
		return false, err
	}
	if err = r.codec.DecodeItems(items, out); err != nil {
		return false, err
	}
	return len(items) > 0, nil
}
