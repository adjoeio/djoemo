package djoemo

import (
	"fmt"
	"reflect"

	"github.com/adjoeio/djoemo/v2/internal/reflectcodec"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Hook overrides operations for an exact Go type. Decode receives a settable
// destination, including for pointers. Callbacks must be safe for concurrent use;
// nil callbacks retain the built-in behavior.
type Hook = reflectcodec.Hook

var defaultCodec = NewCachedCodec(nil)

// NewCachedCodec returns a codec with an independent, lazy type-plan cache.
// It copies hooks and includes DjoemoTime value and pointer hooks; caller callbacks
// override the built-ins. Cyclic values are unsupported.
func NewCachedCodec(hooks map[reflect.Type]Hook) Codec {
	merged := map[reflect.Type]Hook{
		reflect.TypeFor[DjoemoTime](): {
			Encode: func(v reflect.Value) (types.AttributeValue, error) {
				dt := v.Interface().(DjoemoTime)
				return dt.MarshalDynamoDBAttributeValue()
			},
			Decode: decodeCachedTime,
		},
		reflect.TypeFor[*DjoemoTime](): {
			Encode: func(v reflect.Value) (types.AttributeValue, error) {
				return v.Interface().(*DjoemoTime).MarshalDynamoDBAttributeValue()
			},
			Decode: decodeCachedTime,
		},
	}
	for t, hook := range hooks {
		base := merged[t]
		if hook.Encode != nil {
			base.Encode = hook.Encode
		}
		if hook.Decode != nil {
			base.Decode = hook.Decode
		}
		if hook.IsZero != nil {
			base.IsZero = hook.IsZero
		}
		merged[t] = base
	}
	e := reflectcodec.New(merged)
	return Codec{
		EncodeItem: e.EncodeItem, DecodeItem: e.DecodeItem,
		EncodeItems: e.EncodeItems, DecodeItems: e.DecodeItems,
		EncodeValue: e.EncodeValue,
	}
}

func decodeCachedTime(av types.AttributeValue, v reflect.Value) error {
	if av == nil || (reflect.ValueOf(av).Kind() == reflect.Pointer && reflect.ValueOf(av).IsNil()) {
		return fmt.Errorf("djoemo: nil timestamp attribute %T", av)
	}
	var dt DjoemoTime
	if err := dt.UnmarshalDynamoDBAttributeValue(av); err != nil {
		return err
	}
	if v.Kind() == reflect.Pointer {
		v.Set(reflect.ValueOf(&dt))
	} else {
		v.Set(reflect.ValueOf(dt))
	}
	return nil
}
