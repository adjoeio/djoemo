package reflectcodec

import (
	"reflect"
	"strconv"
)

func formatInt(v reflect.Value) string { return strconv.FormatInt(v.Int(), 10) }

func formatUint(v reflect.Value) string { return strconv.FormatUint(v.Uint(), 10) }

func formatFloat(v reflect.Value) string { return strconv.FormatFloat(v.Float(), 'f', -1, 64) }

func parseInt(text string, v reflect.Value) error {
	n, err := strconv.ParseInt(text, 10, v.Type().Bits())
	if err != nil {
		return err
	}
	v.SetInt(n)
	return nil
}

func parseUint(text string, v reflect.Value) error {
	n, err := strconv.ParseUint(text, 10, v.Type().Bits())
	if err != nil {
		return err
	}
	v.SetUint(n)
	return nil
}

func parseFloat(text string, v reflect.Value) error {
	n, err := strconv.ParseFloat(text, v.Type().Bits())
	if err != nil {
		return err
	}
	v.SetFloat(n)
	return nil
}
