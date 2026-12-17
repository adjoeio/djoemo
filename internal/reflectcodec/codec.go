package reflectcodec

import (
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"sync"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Hook overrides encode/decode operations for a type. Callbacks must
// be safe for concurrent use
type Hook struct {
	Encode func(reflect.Value) (types.AttributeValue, error)
	Decode func(types.AttributeValue, reflect.Value) error
	IsZero func(reflect.Value) bool
}

type (
	encoder func(reflect.Value) (types.AttributeValue, error)
	decoder func(types.AttributeValue, reflect.Value) error
	plan    struct {
		encode encoder
		decode decoder
		zero   func(reflect.Value) bool
	}
)

type engine struct {
	ready sync.Map
	mu    sync.Mutex
	plans map[reflect.Type]*plan
	hooks map[reflect.Type]Hook
}

func New(hooks map[reflect.Type]Hook) *engine {
	e := &engine{plans: make(map[reflect.Type]*plan), hooks: make(map[reflect.Type]Hook, len(hooks))}
	maps.Copy(e.hooks, hooks)
	return e
}

func (e *engine) load(t reflect.Type) *plan {
	if p, ok := e.ready.Load(t); ok {
		return p.(*plan)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	p := e.build(t)

	for typ, built := range e.plans {
		e.ready.Store(typ, built)
	}
	return p
}

// build assigns respective encoder and decoder to the type, that live in the plan struct
func (e *engine) build(t reflect.Type) *plan {
	if p := e.plans[t]; p != nil {
		return p
	}
	p := &plan{}
	e.plans[t] = p
	hook := e.hooks[t]
	p.zero = e.zero(t)
	p.encode, p.decode = hook.Encode, hook.Decode
	if p.encode == nil {
		p.encode = customEncoder(t)
	}
	if p.decode == nil {
		p.decode = customDecoder(t)
	}
	if p.encode != nil && p.decode != nil {
		return p
	}
	encode, decode := e.defaults(t)
	if p.encode == nil {
		p.encode = encode
	}
	if p.decode != nil {
		return p
	}
	p.decode = decode
	if !t.Implements(reflect.TypeFor[types.AttributeValue]()) {
		switch t.Kind() {
		case reflect.String, reflect.Bool,
			reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
			reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
			reflect.Float32, reflect.Float64, reflect.Struct, reflect.Pointer,
			reflect.Map, reflect.Slice, reflect.Array:
			decode := p.decode
			p.decode = func(av types.AttributeValue, v reflect.Value) error {
				if av == nil {
					return fmt.Errorf("reflectcodec: nil attribute for %s", t)
				}
				if null, ok := av.(*types.AttributeValueMemberNULL); ok {
					if null == nil {
						return fmt.Errorf("reflectcodec: nil NULL attribute")
					}
					v.SetZero()
					return nil
				}
				return decode(av, v)
			}
		}
	}
	return p
}

func (e *engine) EncodeValue(input any) (types.AttributeValue, error) {
	if v, ok := input.(uintptr); ok {
		return &types.AttributeValueMemberN{Value: strconv.FormatUint(uint64(v), 10)}, nil
	}
	v := reflect.ValueOf(input)
	if !v.IsValid() {
		return nil, fmt.Errorf("reflectcodec: nil value input")
	}
	// nil checks
	if e.hooks[v.Type()].Encode == nil {
		switch v.Kind() {
		case reflect.Map, reflect.Slice:
			if v.IsNil() {
				return nil, fmt.Errorf("reflectcodec: nil value input %T", input)
			}
		case reflect.Pointer:
			if v.IsNil() {
				// only a pointer-receiver marshaler can encode a nil pointer
				av, err := e.load(v.Type()).encode(v)
				if err == nil && av == nil {
					err = fmt.Errorf("reflectcodec: nil value input %T", input)
				}
				return av, err
			}
		}
	}
	return e.load(v.Type()).encode(v)
}

func (e *engine) EncodeItem(input any) (map[string]types.AttributeValue, error) {
	av, err := e.EncodeValue(input)
	if err != nil {
		return nil, err
	}
	m, ok := av.(*types.AttributeValueMemberM)
	if !ok || m == nil {
		return nil, fmt.Errorf("reflectcodec: expected item map, got %T", av)
	}
	return m.Value, nil
}

func destination(out any) (reflect.Value, error) {
	v := reflect.ValueOf(out)
	if !v.IsValid() || v.Kind() != reflect.Pointer || v.IsNil() {
		return reflect.Value{}, fmt.Errorf("reflectcodec: expected nonnil output pointer, got %T", out)
	}
	return v.Elem(), nil
}

func (e *engine) DecodeItem(item map[string]types.AttributeValue, out any) error {
	v, err := destination(out)
	if err != nil {
		return err
	}
	fresh := reflect.New(v.Type()).Elem()
	if err := e.load(v.Type()).decode(&types.AttributeValueMemberM{Value: item}, fresh); err != nil {
		return err
	}
	v.Set(fresh)
	return nil
}

func (e *engine) EncodeItems(input any) ([]map[string]types.AttributeValue, error) {
	v := reflect.ValueOf(input)
	if v.IsValid() && v.Kind() == reflect.Pointer && !v.IsNil() {
		v = v.Elem()
	}
	if !v.IsValid() || v.Kind() != reflect.Slice || v.IsNil() {
		return nil, fmt.Errorf("reflectcodec: expected nonnil batch slice, got %T", input)
	}
	p := e.load(v.Type().Elem())
	items := make([]map[string]types.AttributeValue, v.Len())
	for i := range items {
		av, err := p.encode(v.Index(i))
		if err != nil {
			return nil, fmt.Errorf("index %d: %w", i, err)
		}
		m, ok := av.(*types.AttributeValueMemberM)
		if !ok || m == nil {
			return nil, fmt.Errorf("reflectcodec: index %d: expected item map, got %T", i, av)
		}
		items[i] = m.Value
	}
	return items, nil
}

func (e *engine) DecodeItems(items []map[string]types.AttributeValue, out any) error {
	v, err := destination(out)
	if err != nil {
		return err
	}
	if v.Kind() != reflect.Slice {
		return fmt.Errorf("reflectcodec: expected batch slice output, got %T", out)
	}
	p := e.load(v.Type().Elem())
	fresh := reflect.MakeSlice(v.Type(), len(items), len(items))
	for i, item := range items {
		if err := p.decode(&types.AttributeValueMemberM{Value: item}, fresh.Index(i)); err != nil {
			return fmt.Errorf("index %d: %w", i, err)
		}
	}
	v.Set(fresh)
	return nil
}
