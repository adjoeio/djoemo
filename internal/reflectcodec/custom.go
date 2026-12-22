package reflectcodec

import (
	"encoding"
	"fmt"
	"reflect"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type attributeMarshaler interface {
	MarshalDynamoDBAttributeValue() (types.AttributeValue, error)
}

type attributeUnmarshaler interface {
	UnmarshalDynamoDBAttributeValue(types.AttributeValue) error
}

type dynamoMarshaler interface {
	MarshalDynamo() (types.AttributeValue, error)
}

type dynamoUnmarshaler interface {
	UnmarshalDynamo(types.AttributeValue) error
}

type dynamoV2Marshaler interface {
	MarshalDynamoV2() (types.AttributeValue, error)
}

type dynamoV2Unmarshaler interface {
	UnmarshalDynamoV2(types.AttributeValue) error
}

func customReceiver(t, contract reflect.Type) reflect.Type {
	if t.Implements(contract) {
		return t
	}
	if t.Kind() != reflect.Pointer && reflect.PointerTo(t).Implements(contract) {
		return reflect.PointerTo(t)
	}
	return nil
}

func customEncoder(t reflect.Type) encoder {
	for _, contract := range []reflect.Type{
		reflect.TypeFor[dynamoV2Marshaler](),
		reflect.TypeFor[attributeMarshaler](), reflect.TypeFor[dynamoMarshaler](),
		reflect.TypeFor[encoding.TextMarshaler](),
	} {
		if contract == reflect.TypeFor[encoding.TextMarshaler]() {
			if err := unsupportedMethod(t, []string{"MarshalDynamoV2", "MarshalDynamoDBAttributeValue", "MarshalDynamo"}); err != nil {
				return func(reflect.Value) (types.AttributeValue, error) { return nil, err }
			}
		}
		receiver := customReceiver(t, contract)
		if receiver == nil {
			continue
		}
		// v1 compatible invoked pointer-receiver marshalers on nil pointers, and stored
		// rows hold what they returned. A value-receiver method cannot run on
		// nil, so those pointers are omitted.
		nilReceiver := t.Kind() == reflect.Pointer && !t.Elem().Implements(contract)
		return func(v reflect.Value) (types.AttributeValue, error) {
			if v.Kind() == reflect.Pointer && v.IsNil() && !nilReceiver {
				return nil, nil
			}
			if receiver != t {
				// A pointer-receiver marshaler needs an addressable value. Fields of
				// a struct passed by pointer already are; anything else, such as a
				// map value or a struct passed by value, is copied first.
				if v.CanAddr() {
					v = v.Addr()
				} else {
					copy := reflect.New(t)
					copy.Elem().Set(v)
					v = copy
				}
			}
			switch contract {
			case reflect.TypeFor[dynamoV2Marshaler]():
				return v.Interface().(dynamoV2Marshaler).MarshalDynamoV2()
			case reflect.TypeFor[attributeMarshaler]():
				return v.Interface().(attributeMarshaler).MarshalDynamoDBAttributeValue()
			case reflect.TypeFor[dynamoMarshaler]():
				return v.Interface().(dynamoMarshaler).MarshalDynamo()
			default:
				text, err := v.Interface().(encoding.TextMarshaler).MarshalText()
				if err != nil {
					return nil, err
				}
				return &types.AttributeValueMemberS{Value: string(text)}, nil
			}
		}
	}
	return nil
}

func customDecoder(t reflect.Type) decoder {
	for _, contract := range []reflect.Type{
		reflect.TypeFor[dynamoV2Unmarshaler](),
		reflect.TypeFor[attributeUnmarshaler](), reflect.TypeFor[dynamoUnmarshaler](),
		reflect.TypeFor[encoding.TextUnmarshaler](),
	} {
		if contract == reflect.TypeFor[encoding.TextUnmarshaler]() {
			if err := unsupportedMethod(t, []string{"UnmarshalDynamoV2", "UnmarshalDynamoDBAttributeValue", "UnmarshalDynamo"}); err != nil {
				return func(types.AttributeValue, reflect.Value) error { return err }
			}
		}
		receiver := customReceiver(t, contract)
		if receiver == nil {
			continue
		}
		return func(av types.AttributeValue, v reflect.Value) error {
			if av == nil || (reflect.ValueOf(av).Kind() == reflect.Pointer && reflect.ValueOf(av).IsNil()) {
				return fmt.Errorf("reflectcodec: nil attribute for %s", t)
			}
			if v.Kind() == reflect.Pointer && v.IsNil() {
				v.Set(reflect.New(t.Elem()))
			}
			if receiver != t {
				v = v.Addr()
			}
			switch contract {
			case reflect.TypeFor[dynamoV2Unmarshaler]():
				return v.Interface().(dynamoV2Unmarshaler).UnmarshalDynamoV2(av)
			case reflect.TypeFor[attributeUnmarshaler]():
				return v.Interface().(attributeUnmarshaler).UnmarshalDynamoDBAttributeValue(av)
			case reflect.TypeFor[dynamoUnmarshaler]():
				return v.Interface().(dynamoUnmarshaler).UnmarshalDynamo(av)
			default:
				text, ok := av.(*types.AttributeValueMemberS)
				if !ok {
					return expected("S", av)
				}
				return v.Interface().(encoding.TextUnmarshaler).UnmarshalText([]byte(text.Value))
			}
		}
	}
	return nil
}

func unsupportedMethod(t reflect.Type, names []string) error {
	for _, name := range names {
		for _, receiver := range []reflect.Type{t, reflect.PointerTo(t)} {
			if method, ok := receiver.MethodByName(name); ok {
				operation := "Encode"
				if name[0] == 'U' {
					operation = "Decode"
				}
				return fmt.Errorf("reflectcodec: %s has unsupported %s signature %s; register Hook.%s for %s using SDK v2 attributes", t, name, method.Type, operation, t)
			}
		}
	}
	return nil
}
