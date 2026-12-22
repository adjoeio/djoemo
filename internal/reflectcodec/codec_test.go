package reflectcodec_test

import (
	"reflect"
	"sync"
	"testing"

	"github.com/adjoeio/djoemo/v2/internal/reflectcodec"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type Named string
type Embedded struct {
	Shared   string
	Promoted int
}
type Nested struct{ Value int }
type Sample struct {
	Embedded
	Shared      string `dynamo:"Shared"`
	Ignored     string `dynamo:"-"`
	Empty       string
	NilMap      map[Named]int
	EmptyMap    map[Named]int
	NilList     []int
	OmittedList []int `dynamo:",omitempty"`
	EmptyList   []int `dynamo:",omitempty"`
	Bytes       []byte
	Set         []Named `dynamo:"names,set"`
	Numbers     []int   `dynamo:",set"`
	Pointer     *Nested
	Dynamic     map[Named]any
}

func TestFieldAndCollectionWireContract(t *testing.T) {
	c := reflectcodec.New(nil)
	in := Sample{Embedded: Embedded{Shared: "shadowed", Promoted: 7}, Shared: "outer", Ignored: "skip",
		EmptyMap: map[Named]int{}, EmptyList: []int{}, Bytes: []byte{1, 2}, Set: []Named{"", "a"},
		Numbers: []int{0, -2}, Pointer: &Nested{Value: 3}, Dynamic: map[Named]any{"nil": nil, "empty": "", "kept": 4}}
	got, err := c.EncodeItem(in)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]types.AttributeValue{
		"Shared": &types.AttributeValueMemberS{Value: "outer"}, "Promoted": &types.AttributeValueMemberN{Value: "7"},
		"EmptyMap":  &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{}},
		"NilList":   &types.AttributeValueMemberL{Value: []types.AttributeValue{}},
		"EmptyList": &types.AttributeValueMemberL{Value: []types.AttributeValue{}},
		"Bytes":     &types.AttributeValueMemberB{Value: []byte{1, 2}},
		"names":     &types.AttributeValueMemberSS{Value: []string{"", "a"}},
		"Numbers":   &types.AttributeValueMemberNS{Value: []string{"0", "-2"}},
		"Pointer":   &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"Value": &types.AttributeValueMemberN{Value: "3"}}},
		"Dynamic":   &types.AttributeValueMemberM{Value: map[string]types.AttributeValue{"kept": &types.AttributeValueMemberN{Value: "4"}}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("wire mismatch:\ngot %#v\nwant %#v", got, want)
	}
	in.Bytes[0] = 99
	if got["Bytes"].(*types.AttributeValueMemberB).Value[0] != 1 {
		t.Fatal("encode retained binary input")
	}
	var out Sample
	if err := c.DecodeItem(got, &out); err != nil {
		t.Fatal(err)
	}
	if out.Shared != "outer" || out.Embedded.Shared != "" || out.Pointer.Value != 3 || out.Dynamic["kept"] != float64(4) {
		t.Fatalf("unexpected decoded model: %#v", out)
	}
	got["Bytes"].(*types.AttributeValueMemberB).Value[0] = 77
	if out.Bytes[0] != 1 {
		t.Fatal("decode retained binary input")
	}
}

type Node struct {
	Value  int8
	Next   *Node
	Values []int
}

func TestMalformedDecodePreservesReusedDestinations(t *testing.T) {
	c := reflectcodec.New(nil)
	good := map[string]types.AttributeValue{"Value": &types.AttributeValueMemberN{Value: "9"}}
	bad := map[string]types.AttributeValue{"Value": &types.AttributeValueMemberN{Value: "128"}}
	original := &Node{Value: 42, Next: &Node{Value: 3}, Values: []int{5}}
	out := original
	if err := c.DecodeItem(bad, &out); err == nil {
		t.Fatal("overflow accepted")
	}
	if out != original || out.Value != 42 || out.Next.Value != 3 {
		t.Fatal("failed decode mutated existing pointers")
	}
	batch := []*Node{original}
	if err := c.DecodeItems([]map[string]types.AttributeValue{good, bad}, &batch); err == nil {
		t.Fatal("malformed batch accepted")
	}
	if len(batch) != 1 || batch[0] != original || original.Value != 42 {
		t.Fatal("failed batch changed existing backing array")
	}
	if err := c.DecodeItem(good, &out); err != nil {
		t.Fatal(err)
	}
	if out == original || out.Value != 9 || out.Next != nil || out.Values != nil {
		t.Fatal("successful decode did not replace with fresh model")
	}
}

func TestConcurrentFirstUseOfRecursivePlans(t *testing.T) {
	c := reflectcodec.New(nil)
	start := make(chan struct{})
	errors := make(chan error, 32)
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 20 {
				in := Node{Value: 1, Next: &Node{Value: 2, Values: []int{}}, Values: []int{3}}
				item, err := c.EncodeItem(in)
				if err != nil {
					errors <- err
					return
				}
				next := item["Next"].(*types.AttributeValueMemberM)
				next.Value["Next"] = &types.AttributeValueMemberNULL{Value: true}
				var out Node
				if err := c.DecodeItem(item, &out); err != nil {
					errors <- err
					return
				}
				if !reflect.DeepEqual(in, out) {
					t.Error("recursive round trip lost data")
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errors)
	for err := range errors {
		t.Error(err)
	}
}
