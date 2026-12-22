package reflectcodec

import (
	"fmt"
	"reflect"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func (e *engine) defaults(t reflect.Type) (encoder, decoder) {
	if t.Implements(reflect.TypeFor[types.AttributeValue]()) {
		return func(v reflect.Value) (types.AttributeValue, error) {
				if v.Kind() == reflect.Interface && v.IsNil() {
					return nil, fmt.Errorf("reflectcodec: nil attribute")
				}
				return cloneAttribute(v.Interface().(types.AttributeValue))
			}, func(av types.AttributeValue, v reflect.Value) error {
				fresh, err := cloneAttribute(av)
				if err != nil {
					return err
				}
				r := reflect.ValueOf(fresh)
				if !r.Type().AssignableTo(t) {
					return fmt.Errorf("reflectcodec: cannot assign %T to %s", av, t)
				}
				v.Set(r)
				return nil
			}
	}
	switch t.Kind() {
	case reflect.Pointer:
		child := e.build(t.Elem())
		return func(v reflect.Value) (types.AttributeValue, error) {
				if v.IsNil() {
					return nil, nil
				}
				return child.encode(v.Elem())
			}, func(av types.AttributeValue, v reflect.Value) error {
				fresh := reflect.New(t.Elem())
				if err := child.decode(av, fresh.Elem()); err != nil {
					return err
				}
				v.Set(fresh)
				return nil
			}
	case reflect.String:
		return func(v reflect.Value) (types.AttributeValue, error) {
				if v.Len() == 0 {
					return nil, nil
				}
				return &types.AttributeValueMemberS{Value: v.String()}, nil
			}, func(av types.AttributeValue, v reflect.Value) error {
				x, ok := av.(*types.AttributeValueMemberS)
				if !ok || x == nil {
					return expected("S", av)
				}
				v.SetString(x.Value)
				return nil
			}
	case reflect.Bool:
		return func(v reflect.Value) (types.AttributeValue, error) {
				return &types.AttributeValueMemberBOOL{Value: v.Bool()}, nil
			}, func(av types.AttributeValue, v reflect.Value) error {
				x, ok := av.(*types.AttributeValueMemberBOOL)
				if !ok || x == nil {
					return expected("BOOL", av)
				}
				v.SetBool(x.Value)
				return nil
			}
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return func(v reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberN{Value: formatInt(v)}, nil
		}, numberDecoder(parseInt)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return func(v reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberN{Value: formatUint(v)}, nil
		}, numberDecoder(parseUint)
	case reflect.Float32, reflect.Float64:
		return func(v reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberN{Value: formatFloat(v)}, nil
		}, numberDecoder(parseFloat)
	case reflect.Struct:
		return e.structure(t)
	case reflect.Map:
		return e.mapping(t)
	case reflect.Slice, reflect.Array:
		return e.sequence(t)
	case reflect.Interface:
		if t.NumMethod() == 0 {
			return func(v reflect.Value) (types.AttributeValue, error) {
					if v.IsNil() {
						return nil, nil
					}
					x := v.Elem()
					return e.load(x.Type()).encode(x)
				}, func(av types.AttributeValue, v reflect.Value) error {
					x, err := decodeDynamicValue(av)
					if err != nil {
						return err
					}
					if x == nil {
						v.SetZero()
					} else {
						v.Set(reflect.ValueOf(x))
					}
					return nil
				}
		}
		return func(v reflect.Value) (types.AttributeValue, error) {
			if v.IsNil() {
				return nil, nil
			}
			return nil, fmt.Errorf("reflectcodec: unsupported populated interface %s", t)
		}, unsupportedDecoder(t)
	default:
		return func(reflect.Value) (types.AttributeValue, error) {
			return nil, fmt.Errorf("reflectcodec: unsupported type %s", t)
		}, unsupportedDecoder(t)
	}
}

func numberDecoder(parse func(string, reflect.Value) error) decoder {
	return func(av types.AttributeValue, v reflect.Value) error {
		x, ok := av.(*types.AttributeValueMemberN)
		if !ok || x == nil {
			return expected("N", av)
		}
		return parse(x.Value, v)
	}
}

func expected(member string, av types.AttributeValue) error {
	return fmt.Errorf("reflectcodec: expected %s, got %T", member, av)
}

func unsupportedDecoder(t reflect.Type) decoder {
	return func(types.AttributeValue, reflect.Value) error {
		return fmt.Errorf("reflectcodec: unsupported decode type %s", t)
	}
}
