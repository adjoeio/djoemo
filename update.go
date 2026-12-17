package djoemo

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func (r *Repository) UpdateWithContext(ctx context.Context, expression UpdateExpression, key KeyInterface, values map[string]any) (err error) {
	record := r.record(ctx, OpUpdate, key)
	defer func() { record(err) }()
	in, err := r.updateInput(key, UpdateExpressions{expression: values})
	if err != nil {
		return err
	}
	_, err = r.client.UpdateItem(ctx, in)
	return err
}

func (r *Repository) UpdateWithUpdateExpressions(ctx context.Context, key KeyInterface, exprs UpdateExpressions) (err error) {
	record := r.record(ctx, OpUpdate, key)
	defer func() { record(err) }()
	in, err := r.updateInput(key, exprs)
	if err != nil {
		return err
	}
	_, err = r.client.UpdateItem(ctx, in)
	return err
}

func (r *Repository) UpdateWithUpdateExpressionsAndReturnValue(ctx context.Context, key KeyInterface, item any, exprs UpdateExpressions) (err error) {
	record := r.record(ctx, OpUpdate, key)
	defer func() { record(err) }()
	in, err := r.updateInput(key, exprs)
	if err != nil {
		return err
	}
	return r.updateValue(ctx, in, item)
}

func (r *Repository) ConditionalUpdateWithUpdateExpressionsAndReturnValue(ctx context.Context, key KeyInterface, item any, exprs UpdateExpressions, condition string, args ...any) (met bool, err error) {
	record := r.record(ctx, OpUpdate, key)
	defer func() { record(err) }()
	in, err := r.updateInput(key, exprs)
	if err != nil {
		return false, err
	}
	expression, names, values, err := r.condition(condition, args...)
	if err != nil {
		return false, err
	}
	in.ConditionExpression = &expression
	if in.ExpressionAttributeNames == nil {
		in.ExpressionAttributeNames = make(map[string]string)
	}
	for token, name := range names {
		in.ExpressionAttributeNames[token] = name
	}
	if len(values) > 0 && in.ExpressionAttributeValues == nil {
		in.ExpressionAttributeValues = make(map[string]types.AttributeValue)
	}
	for token, value := range values {
		in.ExpressionAttributeValues[token] = value
	}
	return conditionMet(r.updateValue(ctx, in, item))
}

func (r *Repository) updateValue(ctx context.Context, in *dynamodb.UpdateItemInput, item any) error {
	if item == nil {
		return fmt.Errorf("%w: nil update destination", errExpression)
	}
	in.ReturnValues = types.ReturnValueAllNew
	out, err := r.client.UpdateItem(ctx, in)
	if err != nil {
		return err
	}
	return r.codec.DecodeItem(out.Attributes, item)
}

func (r *Repository) updateInput(key KeyInterface, exprs UpdateExpressions) (*dynamodb.UpdateItemInput, error) {
	encodedKey, err := r.key(key)
	if err != nil {
		return nil, err
	}
	b := expressionBuilder{repo: r, prefix: "u"}
	actions := make([]UpdateExpression, 0, len(exprs))
	for action := range exprs {
		switch action {
		case Set, SetSet, SetIfNotExists, SetExpr, Add:
		default:
			return nil, fmt.Errorf("%w: unknown update action %q", errExpression, action)
		}
		actions = append(actions, action)
	}
	slices.Sort(actions)
	var sets, adds, removes []string
	for _, action := range actions {
		values := exprs[action]
		paths := make([]string, 0, len(values))
		for path := range values {
			paths = append(paths, path)
		}
		sort.Strings(paths)
		for _, path := range paths {
			value := values[path]
			var name string
			if action != SetExpr {
				name, err = b.path(path)
				if err != nil {
					return nil, err
				}
			}
			switch action {
			case SetExpr:
				args, err := expressionArgs(value)
				if err != nil {
					return nil, err
				}
				expression, err := b.substitute(path, args)
				if err != nil {
					return nil, err
				}
				sets = append(sets, expression)
			case SetSet, Add:
				av, err := r.setValue(value)
				if err != nil {
					return nil, err
				}
				if av == nil {
					if action == Add {
						return nil, fmt.Errorf("%w: ADD requires a nonempty value", errExpression)
					}
					removes = append(removes, name)
					continue
				}
				if action == Add {
					switch av.(type) {
					case *types.AttributeValueMemberN, *types.AttributeValueMemberNS, *types.AttributeValueMemberSS, *types.AttributeValueMemberBS:
					default:
						return nil, fmt.Errorf("%w: ADD requires a number or set", errExpression)
					}
					// A quoted dotted name is top-level; a path separator is not.
					if strings.ContainsAny(name, ".[") {
						return nil, fmt.Errorf("%w: ADD requires a top-level path", errExpression)
					}
					adds = append(adds, name+" "+b.encodedValue(av))
				} else {
					sets = append(sets, name+" = "+b.encodedValue(av))
				}
			case Set, SetIfNotExists:
				token, err := b.value(value)
				if err != nil {
					return nil, err
				}
				if action == SetIfNotExists {
					sets = append(sets, name+" = if_not_exists("+name+", "+token+")")
				} else {
					sets = append(sets, name+" = "+token)
				}
			}
		}
	}
	clauses := make([]string, 0, 3)
	if len(sets) > 0 {
		clauses = append(clauses, "SET "+strings.Join(sets, ", "))
	}
	if len(adds) > 0 {
		clauses = append(clauses, "ADD "+strings.Join(adds, ", "))
	}
	if len(removes) > 0 {
		clauses = append(clauses, "REMOVE "+strings.Join(removes, ", "))
	}
	if len(clauses) == 0 {
		return nil, fmt.Errorf("%w: empty update", errExpression)
	}
	expression, table := strings.Join(clauses, " "), key.TableName()
	return &dynamodb.UpdateItemInput{
		TableName: &table, Key: encodedKey, UpdateExpression: &expression,
		ExpressionAttributeNames: b.names, ExpressionAttributeValues: b.values, ReturnValues: types.ReturnValueNone,
	}, nil
}
