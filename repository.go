package djoemo

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type Repository struct {
	client  Client
	codec   Codec
	log     LogInterface
	metrics *Metrics
	// sleep replaces the timer between batch retries in tests.
	sleep func(context.Context, time.Duration) error
}

// NewRepository uses a shared cached codec unless an explicit codec is supplied.
// Supply at most one codec; if additional codecs are passed, only the first is used.
func NewRepository(client Client, codecs ...Codec) *Repository {
	codec := defaultCodec
	if len(codecs) > 0 {
		codec = codecs[0]
	}
	return &Repository{client: client, codec: codec, log: NewNopLog(), metrics: New()}
}

func (r *Repository) WithLog(log LogInterface)       { r.log = log }
func (r *Repository) WithMetrics(m MetricsInterface) { r.metrics.Add(m) }

func (r *Repository) GetItemWithContext(ctx context.Context, k KeyInterface, item any) (found bool, err error) {
	record := r.record(ctx, OpRead, k)
	defer func() { record(err) }()
	key, err := r.encodeKey(k, true)
	if err != nil {
		return false, err
	}
	out, err := r.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String(k.TableName()), Key: key})
	if err != nil {
		return false, err
	}
	if len(out.Item) == 0 {
		r.log.WithContext(ctx).WithField(TableName, k.TableName()).Info(ErrNoItemFound.Error())
		return false, nil
	}
	if err = r.codec.DecodeItem(out.Item, item); err != nil {
		return false, err
	}
	return true, nil
}

func (r *Repository) SaveItemWithContext(ctx context.Context, k KeyInterface, item any) (err error) {
	record := r.record(ctx, OpCommit, k)
	defer func() { record(err) }()
	if err = validTable(k); err != nil {
		return err
	}
	av, err := r.codec.EncodeItem(item)
	if err != nil {
		return err
	}
	_, err = r.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(k.TableName()), Item: av})
	return err
}

func (r *Repository) DeleteItemWithContext(ctx context.Context, k KeyInterface) (err error) {
	record := r.record(ctx, OpDelete, k)
	defer func() { record(err) }()
	key, err := r.key(k)
	if err != nil {
		return err
	}
	_, err = r.client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(k.TableName()), Key: key})
	return err
}

func (r *Repository) OptimisticLockSaveWithContext(ctx context.Context, k KeyInterface, item any) (saved bool, err error) {
	record := r.record(ctx, OpCommit, k)
	defer func() { record(err) }()
	model, ok := item.(ModelInterface)
	if !ok {
		return false, ErrNotModel
	}
	current := model.GetVersion()
	model.IncreaseVersion()
	model.InitCreatedAt()
	model.InitUpdatedAt()
	return r.conditionalPut(ctx, k, item, "attribute_not_exists(Version) OR Version = ?", current)
}

func (r *Repository) ConditionalUpdateWithContext(ctx context.Context, k KeyInterface, item any, expression string, args ...any) (met bool, err error) {
	record := r.record(ctx, OpUpdate, k)
	defer func() { record(err) }()
	return r.conditionalPut(ctx, k, item, expression, args...)
}

func (r *Repository) conditionalPut(ctx context.Context, k KeyInterface, item any, expression string, args ...any) (bool, error) {
	if k == nil || k.TableName() == "" {
		return false, ErrInvalidTableName
	}
	av, err := r.codec.EncodeItem(item)
	if err != nil {
		return false, err
	}
	expr, names, values, err := r.condition(expression, args...)
	if err != nil {
		return false, err
	}
	_, err = r.client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(k.TableName()), Item: av,
		ConditionExpression: aws.String(expr), ExpressionAttributeNames: names, ExpressionAttributeValues: values,
	})
	met, result := conditionMet(err)
	if !met && result == nil {
		r.log.WithContext(ctx).WithField(TableName, k.TableName()).Info("ConditionalCheckFailedException")
	}
	return met, result
}

func conditionMet(err error) (bool, error) {
	var failed *types.ConditionalCheckFailedException
	if errors.As(err, &failed) {
		return false, nil
	}
	return err == nil, err
}

func (r *Repository) key(k KeyInterface) (map[string]types.AttributeValue, error) {
	return r.encodeKey(k, false)
}

func (r *Repository) encodeKey(k KeyInterface, ignoreEmptyRange bool) (map[string]types.AttributeValue, error) {
	if err := validKey(k); err != nil {
		return nil, err
	}
	rangeName, rangeValue, err := rangeKey(k, ignoreEmptyRange)
	if err != nil {
		return nil, err
	}
	hash, err := r.value(k.HashKey())
	if err != nil {
		return nil, err
	}
	out := map[string]types.AttributeValue{*k.HashKeyName(): hash}
	if rangeName != "" {
		rng, err := r.value(rangeValue)
		if err != nil {
			return nil, err
		}
		out[rangeName] = rng
	}
	return out, nil
}

func (r *Repository) value(v any) (types.AttributeValue, error) {
	av, err := r.codec.EncodeValue(v)
	if err != nil {
		return nil, err
	}
	valid := false
	switch value := av.(type) {
	case *types.AttributeValueMemberB:
		valid = value != nil
	case *types.AttributeValueMemberBOOL:
		valid = value != nil
	case *types.AttributeValueMemberBS:
		valid = value != nil
	case *types.AttributeValueMemberL:
		valid = value != nil
	case *types.AttributeValueMemberM:
		valid = value != nil
	case *types.AttributeValueMemberN:
		valid = value != nil
	case *types.AttributeValueMemberNS:
		valid = value != nil
	case *types.AttributeValueMemberNULL:
		valid = value != nil
	case *types.AttributeValueMemberS:
		valid = value != nil
	case *types.AttributeValueMemberSS:
		valid = value != nil
	case *types.UnknownUnionMember:
		valid = value != nil
	case nil:
		valid = false
	}
	if !valid {
		return nil, ErrNilAttributeValue
	}
	return av, nil
}

func (r *Repository) record(
	ctx context.Context,
	op string,
	key KeyInterface,
) func(error) {
	start := time.Now()
	return func(err error) {
		r.metrics.Record(ctx, op, key, time.Since(start), err == nil)
	}
}

func (r *Repository) recordAll(ctx context.Context, op string, keys []KeyInterface) func(error) {
	start := time.Now()
	return func(err error) { r.metrics.RecordMultiple(ctx, op, keys, time.Since(start), err == nil) }
}
