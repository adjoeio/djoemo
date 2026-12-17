package reflectcodec

import (
	"encoding"
	"fmt"
	"reflect"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type field struct {
	indices []int
	name    string
	plan    *plan
	encode  encoder
	omit    bool
	// scalar is set for fields whose attribute the struct encoder builds itself,
	// in a block shared by the whole item instead of one allocation per field
	scalar scalarKind
}

type scalarKind uint8

const (
	notScalar scalarKind = iota
	scalarString
	scalarInt
	scalarUint
	scalarFloat
)

func (e *engine) scalarOf(t reflect.Type, hasSetTag bool) scalarKind {
	if hasSetTag || e.hooks[t].Encode != nil || customEncoder(t) != nil || t.Implements(reflect.TypeFor[types.AttributeValue]()) {
		return notScalar
	}
	switch t.Kind() {
	case reflect.String:
		return scalarString
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return scalarInt
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return scalarUint
	case reflect.Float32, reflect.Float64:
		return scalarFloat
	default:
		return notScalar
	}
}

func (e *engine) fields(t reflect.Type) []field {
	var fields []field
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		tags := strings.Split(f.Tag.Get("dynamo"), ",")
		if tags[0] == "-" {
			continue
		}
		// An embedded struct is inlined even when its type is unexported: its
		// exported fields are promoted and stay settable, as in v1.
		if f.Anonymous && f.Type.Kind() == reflect.Struct {
			for _, inner := range e.fields(f.Type) {
				inner.indices = append([]int{i}, inner.indices...)
				exists := false
				for _, previous := range fields {
					if previous.name == inner.name {
						exists = true
						break
					}
				}
				if !exists {
					fields = append(fields, inner)
				}
			}
			continue
		}
		if !f.IsExported() {
			continue
		}
		name := tags[0]
		if name == "" {
			name = f.Name
		}
		p := e.build(f.Type)
		entry := field{indices: []int{i}, name: name, plan: p}
		hasSetTag := false
		for _, tag := range tags[1:] {
			switch tag {
			case "omitempty":
				entry.omit = true
			case "set":
				hasSetTag = true
				entry.encode = setEncoder(f.Type)
			}
		}
		entry.scalar = e.scalarOf(f.Type, hasSetTag)
		for j, previous := range fields {
			if previous.name == name {
				fields = append(fields[:j], fields[j+1:]...)
				break
			}
		}
		fields = append(fields, entry)
	}
	return fields
}

func (e *engine) structure(t reflect.Type) (encoder, decoder) {
	fields := e.fields(t)
	var stringCount, numberCount int
	for _, f := range fields {
		switch f.scalar {
		case scalarString:
			stringCount++
		case scalarInt, scalarUint, scalarFloat:
			numberCount++
		}
	}
	return func(v reflect.Value) (types.AttributeValue, error) {
			m := make(map[string]types.AttributeValue, len(fields))
			// The S and N attributes of plain string and number fields come from
			// two blocks per item, so an item costs a few allocations rather than
			// one per field. Each attribute is still a separate value.
			var stringBlock []types.AttributeValueMemberS
			var numberBlock []types.AttributeValueMemberN
			if stringCount > 0 {
				stringBlock = make([]types.AttributeValueMemberS, 0, stringCount)
			}
			if numberCount > 0 {
				numberBlock = make([]types.AttributeValueMemberN, 0, numberCount)
			}
			for _, f := range fields {
				value := v.FieldByIndex(f.indices)
				if f.omit && f.plan.zero(value) {
					continue
				}
				switch f.scalar {
				case scalarString:
					// Empty strings are omitted, as in the string encoder.
					if value.Len() > 0 {
						stringBlock = append(stringBlock, types.AttributeValueMemberS{Value: value.String()})
						m[f.name] = &stringBlock[len(stringBlock)-1]
					}
					continue
				case scalarInt:
					numberBlock = append(numberBlock, types.AttributeValueMemberN{Value: formatInt(value)})
					m[f.name] = &numberBlock[len(numberBlock)-1]
					continue
				case scalarUint:
					numberBlock = append(numberBlock, types.AttributeValueMemberN{Value: formatUint(value)})
					m[f.name] = &numberBlock[len(numberBlock)-1]
					continue
				case scalarFloat:
					numberBlock = append(numberBlock, types.AttributeValueMemberN{Value: formatFloat(value)})
					m[f.name] = &numberBlock[len(numberBlock)-1]
					continue
				}
				encode := f.encode
				if encode == nil {
					encode = f.plan.encode
				}
				av, err := encode(value)
				if err != nil {
					return nil, fmt.Errorf("%s: %w", f.name, err)
				}
				if av != nil {
					m[f.name] = av
				}
			}
			return &types.AttributeValueMemberM{Value: m}, nil
		}, func(av types.AttributeValue, v reflect.Value) error {
			x, ok := av.(*types.AttributeValueMemberM)
			if !ok || x == nil {
				return expected("M", av)
			}
			for _, f := range fields {
				if av, exists := x.Value[f.name]; exists {
					if err := f.plan.decode(av, v.FieldByIndex(f.indices)); err != nil {
						return fmt.Errorf("%s: %w", f.name, err)
					}
				}
			}
			return nil
		}
}

func (e *engine) zero(t reflect.Type) func(reflect.Value) bool {
	if hook := e.hooks[t].IsZero; hook != nil {
		return hook
	}
	if t.Implements(reflect.TypeFor[interface{ IsZero() bool }]()) {
		if t.Kind() == reflect.Pointer {
			return func(v reflect.Value) bool { return v.IsNil() || v.Interface().(interface{ IsZero() bool }).IsZero() }
		}
		return func(v reflect.Value) bool { return v.Interface().(interface{ IsZero() bool }).IsZero() }
	}
	if t.Implements(reflect.TypeFor[encoding.TextMarshaler]()) {
		return func(reflect.Value) bool { return false }
	}
	switch t.Kind() {
	case reflect.Struct:
		checks := make([]func(reflect.Value) bool, t.NumField())
		for i := range checks {
			// Values read through an unexported field cannot be passed to
			// IsZero methods or hooks, so those fields compare structurally.
			if f := t.Field(i); f.IsExported() {
				checks[i] = e.zero(f.Type)
			} else {
				checks[i] = reflect.Value.IsZero
			}
		}
		return func(v reflect.Value) bool {
			for i, check := range checks {
				if !check(v.Field(i)) {
					return false
				}
			}
			return true
		}
	case reflect.Array:
		check := e.zero(t.Elem())
		return func(v reflect.Value) bool {
			for i := 0; i < v.Len(); i++ {
				if !check(v.Index(i)) {
					return false
				}
			}
			return true
		}
	default:
		return reflect.Value.IsZero
	}
}
