package djoemo

import (
	"context"
	"errors"
	"math"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var errScanSearchLimit = errors.New("scan search limit must be between zero and 2147483647")

type Iterator struct {
	ctx   context.Context
	repo  *Repository
	input dynamodb.ScanInput
	items []map[string]types.AttributeValue
	done  bool
	err   error
}

var _ IteratorInterface = (*Iterator)(nil)

func (r *Repository) ScanIteratorWithContext(ctx context.Context, key KeyInterface, searchLimit int64) (it IteratorInterface, err error) {
	record := r.record(ctx, OpRead, key)
	defer func() { record(err) }()
	if key == nil || !queryResourceName.MatchString(key.TableName()) {
		return nil, ErrInvalidTableName
	}
	table := key.TableName()
	input := dynamodb.ScanInput{TableName: &table}
	if searchLimit < 0 || searchLimit > math.MaxInt32 {
		return nil, errScanSearchLimit
	}
	if searchLimit > 0 {
		limit := int32(searchLimit)
		input.Limit = &limit
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	return &Iterator{ctx: ctx, repo: r, input: input}, nil
}

func (it *Iterator) NextItem(out any) bool {
	if it.err != nil || (it.done && len(it.items) == 0) {
		return false
	}
	if it.err = it.ctx.Err(); it.err != nil {
		return false
	}
	for len(it.items) == 0 {
		page, err := it.repo.client.Scan(it.ctx, &it.input)
		if err != nil {
			it.err = err
			return false
		}
		if it.err = it.ctx.Err(); it.err != nil {
			return false
		}
		it.items = page.Items
		it.input.ExclusiveStartKey = page.LastEvaluatedKey
		it.done = len(page.LastEvaluatedKey) == 0
		if it.done && len(it.items) == 0 {
			return false
		}
	}
	if it.err = it.repo.codec.DecodeItem(it.items[0], out); it.err != nil {
		return false
	}
	it.items = it.items[1:]
	return true
}

func (it *Iterator) Err() error { return it.err }
