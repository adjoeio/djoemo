package djoemo

import (
	"fmt"
	"sort"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func mapSetValues[K comparable, V bool | struct{}](values map[K]V) []any {
	out := make([]any, 0, len(values))
	for key, membership := range values {
		if enabled, ok := any(membership).(bool); ok && !enabled {
			continue
		}
		out = append(out, key)
	}
	return out
}

func setMap(value any) ([]any, bool) {
	switch v := value.(type) {
	case map[string]bool:
		return mapSetValues(v), true
	case map[string]struct{}:
		return mapSetValues(v), true
	case map[int]bool:
		return mapSetValues(v), true
	case map[int]struct{}:
		return mapSetValues(v), true
	case map[int64]bool:
		return mapSetValues(v), true
	case map[int64]struct{}:
		return mapSetValues(v), true
	case map[int32]bool:
		return mapSetValues(v), true
	case map[int32]struct{}:
		return mapSetValues(v), true
	case map[int16]bool:
		return mapSetValues(v), true
	case map[int16]struct{}:
		return mapSetValues(v), true
	case map[int8]bool:
		return mapSetValues(v), true
	case map[int8]struct{}:
		return mapSetValues(v), true
	case map[uint]bool:
		return mapSetValues(v), true
	case map[uint]struct{}:
		return mapSetValues(v), true
	case map[uint64]bool:
		return mapSetValues(v), true
	case map[uint64]struct{}:
		return mapSetValues(v), true
	case map[uint32]bool:
		return mapSetValues(v), true
	case map[uint32]struct{}:
		return mapSetValues(v), true
	case map[uint16]bool:
		return mapSetValues(v), true
	case map[uint16]struct{}:
		return mapSetValues(v), true
	case map[uint8]bool:
		return mapSetValues(v), true
	case map[uint8]struct{}:
		return mapSetValues(v), true
	case map[float64]bool:
		return mapSetValues(v), true
	case map[float64]struct{}:
		return mapSetValues(v), true
	case map[float32]bool:
		return mapSetValues(v), true
	case map[float32]struct{}:
		return mapSetValues(v), true
	default:
		return nil, false
	}
}

func (r *Repository) setValue(value any) (types.AttributeValue, error) {
	if value == nil {
		return nil, nil
	}
	var av types.AttributeValue
	var err error
	if members, ok := setMap(value); ok {
		list := make([]types.AttributeValue, 0, len(members))
		for _, member := range members {
			encoded, err := r.value(member)
			if err != nil {
				return nil, err
			}
			list = append(list, encoded)
		}
		av = &types.AttributeValueMemberL{Value: list}
	} else {
		av, err = r.codec.EncodeValue(value)
		if err != nil {
			return nil, err
		}
	}
	switch v := av.(type) {
	case nil:
		return nil, nil
	case *types.AttributeValueMemberSS:
		if v == nil {
			return nil, fmt.Errorf("%w: nil string set", errExpression)
		}
		if len(v.Value) == 0 {
			return nil, nil
		}
	case *types.AttributeValueMemberNS:
		if v == nil {
			return nil, fmt.Errorf("%w: nil number set", errExpression)
		}
		if len(v.Value) == 0 {
			return nil, nil
		}
	case *types.AttributeValueMemberBS:
		if v == nil {
			return nil, fmt.Errorf("%w: nil binary set", errExpression)
		}
		if len(v.Value) == 0 {
			return nil, nil
		}
	case *types.AttributeValueMemberL:
		if v == nil {
			return nil, fmt.Errorf("%w: nil set list", errExpression)
		}
		return listSet(v.Value)
	}
	return av, nil
}

func listSet(values []types.AttributeValue) (types.AttributeValue, error) {
	if len(values) == 0 {
		return nil, nil
	}
	stringsSet := make([]string, 0, len(values))
	numbers := make([]string, 0, len(values))
	binaries := make([][]byte, 0, len(values))
	for _, value := range values {
		switch v := value.(type) {
		case *types.AttributeValueMemberS:
			if v == nil || v.Value == "" {
				return nil, fmt.Errorf("%w: empty string set member", errExpression)
			}
			stringsSet = append(stringsSet, v.Value)
		case *types.AttributeValueMemberN:
			if v == nil || v.Value == "" {
				return nil, fmt.Errorf("%w: empty number set member", errExpression)
			}
			numbers = append(numbers, v.Value)
		case *types.AttributeValueMemberB:
			if v == nil || len(v.Value) == 0 {
				return nil, fmt.Errorf("%w: empty binary set member", errExpression)
			}
			binaries = append(binaries, v.Value)
		default:
			return nil, fmt.Errorf("%w: unsupported set member %T", errExpression, value)
		}
	}
	switch len(values) {
	case len(stringsSet):
		sort.Strings(stringsSet)
		return &types.AttributeValueMemberSS{Value: stringsSet}, nil
	case len(numbers):
		sort.Strings(numbers)
		return &types.AttributeValueMemberNS{Value: numbers}, nil
	case len(binaries):
		return &types.AttributeValueMemberBS{Value: binaries}, nil
	default:
		return nil, fmt.Errorf("%w: heterogeneous set", errExpression)
	}
}
