package djoemo

import (
	"context"
	"errors"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

var errQueryIndexName = errors.New("invalid index name")

// ErrTooMany indicates that a single-item index read matched multiple items.
var ErrTooMany = errors.New("too many items")

type GlobalIndex struct {
	repo *Repository
	name string
}

var _ GlobalIndexInterface = (*GlobalIndex)(nil)

func (r *Repository) GIndex(name string) GlobalIndexInterface {
	metrics := New()
	metrics.Add(r.metrics)
	return &GlobalIndex{repo: &Repository{client: r.client, codec: r.codec, log: r.log, metrics: metrics}, name: name}
}

func (gi *GlobalIndex) WithLog(log LogInterface) { gi.repo.log = log }

func (gi *GlobalIndex) WithMetrics(metrics MetricsInterface) { gi.repo.metrics.Add(metrics) }

func (gi *GlobalIndex) QueryWithContext(ctx context.Context, q QueryInterface, out any) (err error) {
	record := gi.repo.record(ctx, OpRead, q)
	defer func() { record(err) }()
	in, err := gi.repo.queryInput(q)
	if err != nil {
		return err
	}
	if err = gi.indexInput(in); err != nil {
		return err
	}
	items, err := gi.repo.queryPages(ctx, in, queryResultLimit(q))
	if err != nil {
		return err
	}
	return gi.repo.codec.DecodeItems(items, out)
}

func (gi *GlobalIndex) indexInput(in *dynamodb.QueryInput) error {
	if !queryResourceName.MatchString(gi.name) {
		return errQueryIndexName
	}
	in.IndexName = &gi.name
	return nil
}

func (gi *GlobalIndex) GetItemsWithContext(ctx context.Context, key KeyInterface, out any) (found bool, err error) {
	record := gi.repo.record(ctx, OpRead, key)
	defer func() { record(err) }()
	in, err := gi.repo.hashQueryInput(key)
	if err != nil {
		return false, err
	}
	if err = gi.indexInput(in); err != nil {
		return false, err
	}
	return gi.repo.queryItems(ctx, in, out)
}

func (gi *GlobalIndex) GetItemsWithRangeWithContext(ctx context.Context, key KeyInterface, out any) (found bool, err error) {
	record := gi.repo.record(ctx, OpRead, key)
	defer func() { record(err) }()
	in, err := gi.rangeInput(key)
	if err != nil {
		return false, err
	}
	return gi.repo.queryItems(ctx, in, out)
}

func (gi *GlobalIndex) GetItemWithContext(ctx context.Context, key KeyInterface, out any) (found bool, err error) {
	record := gi.repo.record(ctx, OpRead, key)
	defer func() { record(err) }()
	in, err := gi.rangeInput(key)
	if err != nil {
		return false, err
	}
	items, err := gi.repo.queryPages(ctx, in, 2)
	if err != nil || len(items) == 0 {
		return false, err
	}
	if len(items) > 1 {
		return false, ErrTooMany
	}
	if err = gi.repo.codec.DecodeItem(items[0], out); err != nil {
		return false, err
	}
	return true, nil
}

func (gi *GlobalIndex) rangeInput(key KeyInterface) (*dynamodb.QueryInput, error) {
	in, err := gi.repo.hashQueryInput(key)
	if err != nil {
		return nil, err
	}
	q := Query()
	emptyRange, isString := key.RangeKey().(string)
	if key.RangeKeyName() != nil && key.RangeKey() != nil && (!isString || emptyRange != "") {
		q.WithRangeKeyName(*key.RangeKeyName()).WithRangeKey(key.RangeKey())
	}
	if err = gi.repo.queryRange(in, q); err != nil {
		return nil, err
	}
	return in, gi.indexInput(in)
}
