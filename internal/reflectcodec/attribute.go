package reflectcodec

import (
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func cloneAttribute(av types.AttributeValue) (types.AttributeValue, error) {
	switch x := av.(type) {
	case *types.AttributeValueMemberS:
		if x != nil {
			return &types.AttributeValueMemberS{Value: x.Value}, nil
		}
	case *types.AttributeValueMemberN:
		if x != nil {
			return &types.AttributeValueMemberN{Value: x.Value}, nil
		}
	case *types.AttributeValueMemberBOOL:
		if x != nil {
			return &types.AttributeValueMemberBOOL{Value: x.Value}, nil
		}
	case *types.AttributeValueMemberNULL:
		if x != nil {
			return &types.AttributeValueMemberNULL{Value: x.Value}, nil
		}
	case *types.AttributeValueMemberB:
		if x != nil {
			return &types.AttributeValueMemberB{Value: append([]byte{}, x.Value...)}, nil
		}
	case *types.AttributeValueMemberSS:
		if x != nil {
			return &types.AttributeValueMemberSS{Value: append([]string{}, x.Value...)}, nil
		}
	case *types.AttributeValueMemberNS:
		if x != nil {
			return &types.AttributeValueMemberNS{Value: append([]string{}, x.Value...)}, nil
		}
	case *types.AttributeValueMemberBS:
		if x != nil {
			fresh := make([][]byte, len(x.Value))
			for i, b := range x.Value {
				fresh[i] = append([]byte{}, b...)
			}
			return &types.AttributeValueMemberBS{Value: fresh}, nil
		}
	case *types.AttributeValueMemberL:
		if x != nil {
			fresh := make([]types.AttributeValue, len(x.Value))
			for i, value := range x.Value {
				cloned, err := cloneAttribute(value)
				if err != nil {
					return nil, fmt.Errorf("reflectcodec: index %d: %w", i, err)
				}
				fresh[i] = cloned
			}
			return &types.AttributeValueMemberL{Value: fresh}, nil
		}
	case *types.AttributeValueMemberM:
		if x != nil {
			fresh := make(map[string]types.AttributeValue, len(x.Value))
			for key, value := range x.Value {
				cloned, err := cloneAttribute(value)
				if err != nil {
					return nil, fmt.Errorf("reflectcodec: map key %s: %w", key, err)
				}
				fresh[key] = cloned
			}
			return &types.AttributeValueMemberM{Value: fresh}, nil
		}
	}
	return nil, fmt.Errorf("reflectcodec: nil or unsupported attribute %T", av)
}

func decodeDynamicValue(av types.AttributeValue) (any, error) {
	switch x := av.(type) {
	case *types.AttributeValueMemberS:
		if x != nil {
			return x.Value, nil
		}
	case *types.AttributeValueMemberN:
		if x != nil {
			return strconv.ParseFloat(x.Value, 64)
		}
	case *types.AttributeValueMemberBOOL:
		if x != nil {
			return x.Value, nil
		}
	case *types.AttributeValueMemberB:
		if x != nil {
			return append([]byte(nil), x.Value...), nil
		}
	case *types.AttributeValueMemberNULL:
		if x != nil {
			return nil, nil
		}
	case *types.AttributeValueMemberM:
		if x != nil {
			m := make(map[string]any, len(x.Value))
			for k, a := range x.Value {
				v, err := decodeDynamicValue(a)
				if err != nil {
					return nil, err
				}
				m[k] = v
			}
			return m, nil
		}
	case *types.AttributeValueMemberL:
		if x != nil {
			list := make([]any, len(x.Value))
			for i, a := range x.Value {
				v, err := decodeDynamicValue(a)
				if err != nil {
					return nil, err
				}
				list[i] = v
			}
			return list, nil
		}
	case *types.AttributeValueMemberSS:
		if x != nil {
			return append([]string{}, x.Value...), nil
		}
	case *types.AttributeValueMemberNS:
		if x != nil {
			list := make([]float64, len(x.Value))
			for i, n := range x.Value {
				v, err := strconv.ParseFloat(n, 64)
				if err != nil {
					return nil, err
				}
				list[i] = v
			}
			return list, nil
		}
	case *types.AttributeValueMemberBS:
		if x != nil {
			list := make([][]byte, len(x.Value))
			for i, b := range x.Value {
				list[i] = append([]byte(nil), b...)
			}
			return list, nil
		}
	}
	return nil, fmt.Errorf("reflectcodec: invalid dynamic attribute %T", av)
}

func convertListValues(av types.AttributeValue) ([]types.AttributeValue, error) {
	switch x := av.(type) {
	case *types.AttributeValueMemberL:
		if x != nil {
			return x.Value, nil
		}
	case *types.AttributeValueMemberSS:
		if x != nil {
			v := make([]types.AttributeValue, len(x.Value))
			for i, s := range x.Value {
				v[i] = &types.AttributeValueMemberS{Value: s}
			}
			return v, nil
		}
	case *types.AttributeValueMemberNS:
		if x != nil {
			v := make([]types.AttributeValue, len(x.Value))
			for i, s := range x.Value {
				v[i] = &types.AttributeValueMemberN{Value: s}
			}
			return v, nil
		}
	case *types.AttributeValueMemberBS:
		if x != nil {
			v := make([]types.AttributeValue, len(x.Value))
			for i, b := range x.Value {
				v[i] = &types.AttributeValueMemberB{Value: b}
			}
			return v, nil
		}
	}
	return nil, fmt.Errorf("reflectcodec: expected list or set, got %T", av)
}
