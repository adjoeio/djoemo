package reflectcodec

import (
	"fmt"
	"reflect"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func (e *engine) mapping(t reflect.Type) (encoder, decoder) {
	members := membershipDecoder(t)
	if t.Key().Kind() != reflect.String {
		decode := unsupportedDecoder(t)
		if members != nil {
			decode = func(av types.AttributeValue, v reflect.Value) error {
				if handled, err := members(av, v); handled {
					return err
				}
				return expected("NS", av)
			}
		}
		return func(reflect.Value) (types.AttributeValue, error) {
			return nil, fmt.Errorf("reflectcodec: unsupported map key %s", t.Key())
		}, decode
	}
	child := e.build(t.Elem())
	keyType, valueType := t.Key(), t.Elem()
	return func(v reflect.Value) (types.AttributeValue, error) {
			if v.IsNil() {
				return nil, nil
			}
			m := make(map[string]types.AttributeValue, v.Len())
			// alloc copy of every entry, reusing is safe as encoders return attributes that own their
			// data, never a reference into the value they were given
			key, value := reflect.New(keyType).Elem(), reflect.New(valueType).Elem()
			iter := v.MapRange()
			for iter.Next() {
				key.SetIterKey(iter)
				value.SetIterValue(iter)
				av, err := child.encode(value)
				if err != nil {
					return nil, fmt.Errorf("map key %s: %w", key.String(), err)
				}
				if av != nil {
					m[key.String()] = av
				}
			}
			return &types.AttributeValueMemberM{Value: m}, nil
		}, func(av types.AttributeValue, v reflect.Value) error {
			x, ok := av.(*types.AttributeValueMemberM)
			if !ok || x == nil {
				if members != nil {
					if handled, err := members(av, v); handled {
						return err
					}
				}
				return expected("M", av)
			}
			fresh := reflect.MakeMapWithSize(t, len(x.Value))
			// copy kv into the map so nothing leaks
			value, k := reflect.New(valueType).Elem(), reflect.New(keyType).Elem()
			for key, av := range x.Value {
				value.SetZero()
				if err := child.decode(av, value); err != nil {
					return fmt.Errorf("map key %s: %w", key, err)
				}
				k.SetString(key)
				fresh.SetMapIndex(k, value)
			}
			v.Set(fresh)
			return nil
		}
}

func (e *engine) sequence(t reflect.Type) (encoder, decoder) {
	array := t.Kind() == reflect.Array
	length := 0
	if array {
		length = t.Len()
	}
	allocate := func(n int) (reflect.Value, error) {
		if array {
			if n > length {
				return reflect.Value{}, fmt.Errorf("reflectcodec: array overflow for %s", t)
			}
			return reflect.New(t).Elem(), nil
		}
		return reflect.MakeSlice(t, n, n), nil
	}
	if t.Elem().Kind() == reflect.Uint8 {
		return func(v reflect.Value) (types.AttributeValue, error) {
				if v.Len() == 0 {
					return nil, nil
				}
				// attribute gets its own copy, so changing the caller's bytes would not change encoded item
				b := make([]byte, v.Len())
				reflect.Copy(reflect.ValueOf(b), v)
				return &types.AttributeValueMemberB{Value: b}, nil
			}, func(av types.AttributeValue, v reflect.Value) error {
				x, ok := av.(*types.AttributeValueMemberB)
				if !ok || x == nil {
					return expected("B", av)
				}
				fresh, err := allocate(len(x.Value))
				if err != nil {
					return err
				}
				reflect.Copy(fresh, reflect.ValueOf(x.Value))
				v.Set(fresh)
				return nil
			}
	}
	child := e.build(t.Elem())
	return func(v reflect.Value) (types.AttributeValue, error) {
			list := make([]types.AttributeValue, 0, v.Len())
			for i := 0; i < v.Len(); i++ {
				av, err := child.encode(v.Index(i))
				if err != nil {
					return nil, fmt.Errorf("index %d: %w", i, err)
				}
				if av != nil {
					list = append(list, av)
				}
			}
			return &types.AttributeValueMemberL{Value: list}, nil
		}, func(av types.AttributeValue, v reflect.Value) error {
			list, err := convertListValues(av)
			if err != nil {
				return err
			}
			fresh, err := allocate(len(list))
			if err != nil {
				return err
			}
			for i, av := range list {
				if err := child.decode(av, fresh.Index(i)); err != nil {
					return fmt.Errorf("index %d: %w", i, err)
				}
			}
			v.Set(fresh)
			return nil
		}
}
