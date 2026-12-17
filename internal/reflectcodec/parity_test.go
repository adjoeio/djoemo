package reflectcodec_test

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/adjoeio/djoemo/v2/internal/reflectcodec"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type setMaps struct {
	Members map[string]struct{} `dynamo:",set"`
	Flags   map[Named]bool      `dynamo:",set"`
	Numbers map[int]struct{}    `dynamo:",set"`
	Ratios  map[float64]bool    `dynamo:",set"`
}

func TestSetTaggedMapsRoundTrip(t *testing.T) {
	c := reflectcodec.New(nil)
	in := setMaps{
		Members: map[string]struct{}{"a": {}},
		Flags:   map[Named]bool{"on": true},
		Numbers: map[int]struct{}{-2: {}},
		Ratios:  map[float64]bool{1.5: true},
	}

	item, err := c.EncodeItem(in)
	if err != nil {
		t.Fatal(err)
	}
	var out setMaps
	decodeErr := c.DecodeItem(item, &out)

	want := map[string]types.AttributeValue{
		"Members": &types.AttributeValueMemberSS{Value: []string{"a"}},
		"Flags":   &types.AttributeValueMemberSS{Value: []string{"on"}},
		"Numbers": &types.AttributeValueMemberNS{Value: []string{"-2"}},
		"Ratios":  &types.AttributeValueMemberNS{Value: []string{"1.5"}},
	}
	if !reflect.DeepEqual(item, want) {
		t.Fatalf("wire mismatch:\ngot %#v\nwant %#v", item, want)
	}
	if decodeErr != nil || !reflect.DeepEqual(out, in) {
		t.Fatalf("out=%#v err=%v", out, decodeErr)
	}
}

func TestSetAttributesDecodeOnlyIntoMatchingMembershipMaps(t *testing.T) {
	c := reflectcodec.New(nil)
	strings := &types.AttributeValueMemberSS{Value: []string{"a"}}
	for name, tc := range map[string]struct {
		av  types.AttributeValue
		out any
	}{
		"string set into counted map":   {strings, &struct{ Value map[string]int }{map[string]int{"kept": 1}}},
		"string set into numeric keys":  {strings, &struct{ Value map[int]struct{} }{map[int]struct{}{7: {}}}},
		"number set into string keys":   {&types.AttributeValueMemberNS{Value: []string{"1"}}, &struct{ Value map[string]bool }{map[string]bool{"kept": true}}},
		"malformed number set member":   {&types.AttributeValueMemberNS{Value: []string{"1", "x"}}, &struct{ Value map[int]struct{} }{map[int]struct{}{7: {}}}},
		"overflowing number set member": {&types.AttributeValueMemberNS{Value: []string{"300"}}, &struct{ Value map[int8]bool }{map[int8]bool{7: true}}},
	} {
		t.Run(name, func(t *testing.T) {
			before := reflect.ValueOf(tc.out).Elem().Field(0).Len()

			err := c.DecodeItem(map[string]types.AttributeValue{"Value": tc.av}, tc.out)

			if after := reflect.ValueOf(tc.out).Elem().Field(0).Len(); err == nil || after != before {
				t.Fatalf("err=%v entries before=%d after=%d", err, before, after)
			}
		})
	}
	var flags struct{ Value map[string]bool }
	plain := &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"off": &types.AttributeValueMemberBOOL{Value: false}}}
	if err := c.DecodeItem(map[string]types.AttributeValue{"Value": plain}, &flags); err != nil || len(flags.Value) != 1 || flags.Value["off"] {
		t.Fatalf("map attribute no longer decodes as a map: %#v err=%v", flags, err)
	}
}

type hidden struct {
	Shared   string
	Promoted int
}

type withHidden struct {
	hidden
	Shared string
}

func TestUnexportedEmbeddedStructsAreInlined(t *testing.T) {
	c := reflectcodec.New(nil)
	in := withHidden{hidden: hidden{Shared: "inner", Promoted: 7}, Shared: "outer"}

	item, err := c.EncodeItem(in)
	if err != nil {
		t.Fatal(err)
	}
	var out withHidden
	decodeErr := c.DecodeItem(item, &out)

	want := map[string]types.AttributeValue{
		"Shared":   &types.AttributeValueMemberS{Value: "outer"},
		"Promoted": &types.AttributeValueMemberN{Value: "7"},
	}
	if !reflect.DeepEqual(item, want) {
		t.Fatalf("wire mismatch:\ngot %#v\nwant %#v", item, want)
	}
	if decodeErr != nil || out.Shared != "outer" || out.Promoted != 7 || out.hidden.Shared != "" {
		t.Fatalf("out=%#v err=%v", out, decodeErr)
	}
}

type clock struct {
	at time.Time
	N  int
}

func TestOmitEmptyStructWithUnexportedZeroerField(t *testing.T) {
	c := reflectcodec.New(nil)
	type record struct {
		ID string
		In clock `dynamo:",omitempty"`
	}
	for name, tc := range map[string]struct {
		in      clock
		present bool
	}{
		"zero":                     {clock{}, false},
		"exported field set":       {clock{N: 1}, true},
		"only unexported time set": {clock{at: time.Unix(1, 0)}, true},
	} {
		t.Run(name, func(t *testing.T) {
			item, err := c.EncodeItem(record{ID: "x", In: tc.in})

			if _, present := item["In"]; err != nil || present != tc.present {
				t.Fatalf("item=%#v err=%v", item, err)
			}
		})
	}
}

type nilAwareStamp struct{ N int }

func (s *nilAwareStamp) MarshalDynamoV2() (types.AttributeValue, error) {
	if s == nil {
		return &types.AttributeValueMemberN{Value: "0"}, nil
	}
	return &types.AttributeValueMemberN{Value: "7"}, nil
}

type valueEnum int

func (e valueEnum) MarshalDynamoV2() (types.AttributeValue, error) {
	return &types.AttributeValueMemberN{Value: "9"}, nil
}

// v1 handed nil pointers to pointer-receiver marshalers, so rows already hold
// their output; a value-receiver method cannot run on nil and stays omitted.
func TestNilPointersReachOnlyPointerReceiverMarshalers(t *testing.T) {
	c := reflectcodec.New(nil)
	type record struct {
		Stamp   *nilAwareStamp
		Omitted *nilAwareStamp `dynamo:",omitempty"`
		Enum    *valueEnum
	}

	item, err := c.EncodeItem(record{})
	if err != nil {
		t.Fatal(err)
	}
	var nilStamp *nilAwareStamp
	topLevel, topErr := c.EncodeValue(nilStamp)
	var nilEnum *valueEnum
	_, enumErr := c.EncodeValue(nilEnum)

	want := map[string]types.AttributeValue{"Stamp": &types.AttributeValueMemberN{Value: "0"}}
	if !reflect.DeepEqual(item, want) {
		t.Fatalf("item=%#v", item)
	}
	if topErr != nil || !reflect.DeepEqual(topLevel, &types.AttributeValueMemberN{Value: "0"}) {
		t.Fatalf("top-level nil pointer: %#v err=%v", topLevel, topErr)
	}
	if enumErr == nil {
		t.Fatal("top-level nil pointer accepted for a value-receiver marshaler")
	}
}

type mapEntry struct {
	Name  string
	Tags  []string
	Inner *mapEntry
}

// Map encoding reuses one key and one value for every entry, so each encoded
// entry must own its data rather than point back at the shared values.
func TestMapEntriesEncodeIndependently(t *testing.T) {
	c := reflectcodec.New(nil)
	// Every Tags is set: a nil slice encodes as an empty list and comes back as
	// an empty slice, which DeepEqual would report as a difference.
	in := map[string]mapEntry{
		"a": {Name: "first", Tags: []string{"x"}, Inner: &mapEntry{Name: "inner-a", Tags: []string{"ia"}}},
		"b": {Name: "second", Tags: []string{"y", "z"}},
		"c": {Name: "third", Tags: []string{}, Inner: &mapEntry{Name: "inner-c", Tags: []string{"ic"}}},
	}

	av, err := c.EncodeValue(in)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]mapEntry
	decodeErr := c.DecodeItem(av.(*types.AttributeValueMemberM).Value, &out)

	if decodeErr != nil || !reflect.DeepEqual(out, in) {
		t.Fatalf("out=%#v err=%v", out, decodeErr)
	}
}

func TestBinaryAttributesOwnTheirBytes(t *testing.T) {
	c := reflectcodec.New(nil)
	type record struct {
		Slice []byte
		Array [3]byte
	}
	in := record{Slice: []byte{1, 2, 3}, Array: [3]byte{4, 5, 6}}

	item, err := c.EncodeItem(in)
	if err != nil {
		t.Fatal(err)
	}
	in.Slice[0], in.Array[0] = 9, 9
	var out record
	decodeErr := c.DecodeItem(item, &out)
	item["Slice"].(*types.AttributeValueMemberB).Value[1] = 9

	if decodeErr != nil || !reflect.DeepEqual(out, record{Slice: []byte{1, 2, 3}, Array: [3]byte{4, 5, 6}}) {
		t.Fatalf("out=%#v err=%v", out, decodeErr)
	}
}

type textName string

func (n textName) MarshalText() ([]byte, error) { return []byte("text:" + string(n)), nil }

func (n *textName) UnmarshalText(b []byte) error {
	*n = textName(strings.TrimPrefix(string(b), "text:"))
	return nil
}

type hooked int

type scalars struct {
	S     string
	Empty string
	I     int
	I8    int8
	U     uint64
	F32   float32
	F64   float64
	Neg   int64
	Text  textName
	Hook  hooked
	Set   []string `dynamo:",set"`
	Omit  int      `dynamo:",omitempty"`
	Named Named
}

// Plain strings and numbers are built inline by the struct encoder. They must
// produce what each field's own encoder produces, and every other field must
// still go through its own encoder.
func TestInlineScalarsMatchFieldEncoders(t *testing.T) {
	hooks := map[reflect.Type]reflectcodec.Hook{reflect.TypeFor[hooked](): {
		Encode: func(v reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberS{Value: "hook:" + strconv.FormatInt(v.Int(), 10)}, nil
		},
		Decode: func(av types.AttributeValue, v reflect.Value) error {
			n, err := strconv.ParseInt(strings.TrimPrefix(av.(*types.AttributeValueMemberS).Value, "hook:"), 10, 64)
			v.SetInt(n)
			return err
		},
	}}
	c := reflectcodec.New(hooks)
	in := scalars{S: "s", I: -7, I8: 8, U: 18446744073709551615, F32: 1.5, F64: 0.1, Neg: -1, Text: "t", Hook: 3, Set: []string{"a"}, Named: "n"}

	item, err := c.EncodeItem(in)
	if err != nil {
		t.Fatal(err)
	}
	var out scalars
	decodeErr := c.DecodeItem(item, &out)

	want := map[string]types.AttributeValue{
		"S": &types.AttributeValueMemberS{Value: "s"}, "I": &types.AttributeValueMemberN{Value: "-7"},
		"I8": &types.AttributeValueMemberN{Value: "8"}, "U": &types.AttributeValueMemberN{Value: "18446744073709551615"},
		"F32": &types.AttributeValueMemberN{Value: "1.5"}, "F64": &types.AttributeValueMemberN{Value: "0.1"},
		"Neg": &types.AttributeValueMemberN{Value: "-1"}, "Text": &types.AttributeValueMemberS{Value: "text:t"},
		"Hook": &types.AttributeValueMemberS{Value: "hook:3"}, "Set": &types.AttributeValueMemberSS{Value: []string{"a"}},
		"Named": &types.AttributeValueMemberS{Value: "n"},
	}
	if !reflect.DeepEqual(item, want) {
		t.Fatalf("wire mismatch:\ngot  %#v\nwant %#v", item, want)
	}
	if decodeErr != nil || !reflect.DeepEqual(out, in) {
		t.Fatalf("out=%#v err=%v", out, decodeErr)
	}
	item["S"].(*types.AttributeValueMemberS).Value = "changed"
	item["I"].(*types.AttributeValueMemberN).Value = "99"
	if item["Named"].(*types.AttributeValueMemberS).Value != "n" || item["I8"].(*types.AttributeValueMemberN).Value != "8" {
		t.Fatal("inline attributes share storage")
	}
}

// Map decoding reuses one temporary value for every entry. An attribute that
// leaves a field out must not inherit that field from the previous entry.
func TestMapEntriesDecodeWithoutLeftovers(t *testing.T) {
	c := reflectcodec.New(nil)
	item := map[string]types.AttributeValue{"Entries": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
		"full": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
			"Name": &types.AttributeValueMemberS{Value: "full"},
			"Tags": &types.AttributeValueMemberL{Value: []types.AttributeValue{&types.AttributeValueMemberS{Value: "x"}}},
			"Inner": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
				"Name": &types.AttributeValueMemberS{Value: "inner"},
			}},
		}},
		"empty": &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{}},
	}}}
	var out struct{ Entries map[string]mapEntry }

	// Map iteration order is random, so decode often enough to see both orders.
	for range 50 {
		if err := c.DecodeItem(item, &out); err != nil {
			t.Fatal(err)
		}
		if empty := out.Entries["empty"]; empty.Name != "" || empty.Tags != nil || empty.Inner != nil {
			t.Fatalf("empty entry inherited fields: %#v", empty)
		}
		full := out.Entries["full"]
		if full.Name != "full" || len(full.Tags) != 1 || full.Inner == nil || full.Inner.Name != "inner" {
			t.Fatalf("full entry lost fields: %#v", full)
		}
	}
}

// Fields, list elements, inline struct fields and set members share one number
// rule per kind, so the same values must write the same N text in all of them.
func TestNumbersWriteTheSameTextEverywhere(t *testing.T) {
	c := reflectcodec.New(nil)
	type record struct {
		I       int64
		U       uint64
		F       float64
		Small   float32
		Ints    []int64
		Uints   []uint64
		Floats  []float64
		IntSet  []int64   `dynamo:",set"`
		UintSet []uint64  `dynamo:",set"`
		FltSet  []float64 `dynamo:",set"`
		Nested  struct{ F float64 }
	}
	// 1.5e-7 is where the 'f' and 'g' formats differ, so a diverging rule shows.
	i, u, f, small := int64(-9007199254740993), uint64(18446744073709551615), 1.5e-7, float32(0.3)
	in := record{I: i, U: u, F: f, Small: small, Ints: []int64{i}, Uints: []uint64{u}, Floats: []float64{f},
		IntSet: []int64{i}, UintSet: []uint64{u}, FltSet: []float64{f}}
	in.Nested.F = f

	item, err := c.EncodeItem(in)
	if err != nil {
		t.Fatal(err)
	}
	var out record
	decodeErr := c.DecodeItem(item, &out)

	text := func(av types.AttributeValue) string { return av.(*types.AttributeValueMemberN).Value }
	first := func(av types.AttributeValue) string { return text(av.(*types.AttributeValueMemberL).Value[0]) }
	member := func(av types.AttributeValue) string { return av.(*types.AttributeValueMemberNS).Value[0] }
	for name, got := range map[string][]string{
		"int":   {text(item["I"]), first(item["Ints"]), member(item["IntSet"])},
		"uint":  {text(item["U"]), first(item["Uints"]), member(item["UintSet"])},
		"float": {text(item["F"]), first(item["Floats"]), member(item["FltSet"]), text(item["Nested"].(*types.AttributeValueMemberM).Value["F"])},
	} {
		for _, g := range got[1:] {
			if g != got[0] {
				t.Fatalf("%s written as %q", name, got)
			}
		}
	}
	if text(item["I"]) != "-9007199254740993" || text(item["U"]) != "18446744073709551615" || text(item["F"]) != "0.00000015" || text(item["Small"]) != "0.30000001192092896" {
		t.Fatalf("unexpected number text: I=%s U=%s F=%s Small=%s", text(item["I"]), text(item["U"]), text(item["F"]), text(item["Small"]))
	}
	if decodeErr != nil || !reflect.DeepEqual(out, in) {
		t.Fatalf("out=%#v err=%v", out, decodeErr)
	}
}

// A number that does not fit its destination type is an error, not a wrapped value.
func TestNumberOverflowIsRejected(t *testing.T) {
	c := reflectcodec.New(nil)
	type record struct {
		I8 int8
		U8 uint8
		F  float32
	}
	for name, text := range map[string]string{"I8": "128", "U8": "-1", "F": "1e40"} {
		t.Run(name, func(t *testing.T) {
			var out record

			err := c.DecodeItem(map[string]types.AttributeValue{name: &types.AttributeValueMemberN{Value: text}}, &out)

			if err == nil {
				t.Fatalf("%s=%s accepted as %#v", name, text, out)
			}
		})
	}
}
