package reflectcodec

import (
	"fmt"
	"reflect"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func setEncoder(t reflect.Type) encoder {
	if t.Kind() != reflect.Slice && t.Kind() != reflect.Array && t.Kind() != reflect.Map {
		return func(reflect.Value) (types.AttributeValue, error) {
			return nil, fmt.Errorf("reflectcodec: unsupported set type %s", t)
		}
	}
	key := t.Elem()
	mapping := t.Kind() == reflect.Map
	if mapping {
		key = t.Key()
	}
	var format func(reflect.Value) string
	strings := false
	switch key.Kind() {
	case reflect.String:
		strings = true
		format = reflect.Value.String
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		format = formatInt
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		format = formatUint
	case reflect.Float32, reflect.Float64:
		format = formatFloat
	default:
		return func(reflect.Value) (types.AttributeValue, error) {
			return nil, fmt.Errorf("reflectcodec: unsupported set element %s", key)
		}
	}
	boolValues := mapping && t.Elem().Kind() == reflect.Bool
	return func(v reflect.Value) (types.AttributeValue, error) {
		if v.Len() == 0 {
			return nil, nil
		}
		values := make([]string, 0, v.Len())
		if mapping {
			iter := v.MapRange()
			for iter.Next() {
				if boolValues && !iter.Value().Bool() {
					continue
				}
				values = append(values, format(iter.Key()))
			}
		} else {
			for i := 0; i < v.Len(); i++ {
				values = append(values, format(v.Index(i)))
			}
		}
		if strings {
			return &types.AttributeValueMemberSS{Value: values}, nil
		}
		return &types.AttributeValueMemberNS{Value: values}, nil
	}
}

// membershipDecoder reads a string or number set into map[K]bool or map[K]struct{}, depending on the tag
func membershipDecoder(t reflect.Type) func(types.AttributeValue, reflect.Value) (bool, error) {
	var member reflect.Value
	switch {
	case t.Elem().Kind() == reflect.Bool:
		member = reflect.New(t.Elem()).Elem()
		member.SetBool(true)
	case t.Elem() == reflect.TypeFor[struct{}]():
		member = reflect.Zero(t.Elem())
	default:
		return nil
	}
	key := t.Key()
	var parse func(string, reflect.Value) error
	switch key.Kind() {
	case reflect.String:
		parse = func(text string, v reflect.Value) error { v.SetString(text); return nil }
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		parse = parseInt
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		parse = parseUint
	case reflect.Float32, reflect.Float64:
		parse = parseFloat
	default:
		return nil
	}
	return func(av types.AttributeValue, v reflect.Value) (bool, error) {
		var values []string
		var numbers bool
		switch x := av.(type) {
		case *types.AttributeValueMemberSS:
			if x == nil {
				return false, nil
			}
			values = x.Value
		case *types.AttributeValueMemberNS:
			if x == nil {
				return false, nil
			}
			values, numbers = x.Value, true
		default:
			return false, nil
		}
		if numbers == (key.Kind() == reflect.String) {
			return true, fmt.Errorf("reflectcodec: cannot decode %T into %s", av, t)
		}
		fresh := reflect.MakeMapWithSize(t, len(values))
		for i, text := range values {
			k := reflect.New(key).Elem()
			if err := parse(text, k); err != nil {
				return true, fmt.Errorf("set member %d: %w", i, err)
			}
			fresh.SetMapIndex(k, member)
		}
		v.Set(fresh)
		return true, nil
	}
}
