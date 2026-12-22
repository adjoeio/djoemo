package benchmarks

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/adjoeio/djoemo/v2/benchmarks/model"
)

type capturedRequest struct {
	TableName         string
	Key               json.RawMessage
	Item              json.RawMessage
	Limit             int
	ExclusiveStartKey json.RawMessage
}

func (f *repositoryFixture[T]) captured(tb testing.TB) capturedRequest {
	tb.Helper()
	if f.wire.calls != 1 {
		tb.Fatalf("%s: got %d requests, want exactly one", f.wire.op, f.wire.calls)
	}
	var request capturedRequest
	if err := json.Unmarshal(f.wire.request, &request); err != nil {
		tb.Fatal(err)
	}
	if request.TableName != f.table {
		tb.Fatalf("table=%q want=%q", request.TableName, f.table)
	}
	return request
}

func newRepositoryFixture[T benchmarkModel](tb testing.TB, value T, table string) *repositoryFixture[T] {
	tb.Helper()
	r1, r2, w := newClients(tb)
	f := &repositoryFixture[T]{v1: r1, v2: r2, wire: w, ctx: context.Background(), table: table, want: []T{value}}
	switch row := any(value).(type) {
	case model.Article:
		f.id = row.ID
	case model.Account:
		f.id = row.ID
	}
	if f.id == "" || reflect.ValueOf(value).IsZero() {
		tb.Fatal("empty fixture")
	}
	w.op, w.response, w.capture, w.calls = "PutItem", []byte(`{}`), true, 0
	if err := f.putV1(); err != nil {
		tb.Fatal(err)
	}
	f.item = bytes.Clone(f.captured(tb).Item)
	var item map[string]json.RawMessage
	if err := json.Unmarshal(f.item, &item); err != nil {
		tb.Fatal(err)
	}
	wantID, err := json.Marshal(struct{ S string }{f.id})
	if err != nil {
		tb.Fatal(err)
	}
	if len(item) == 0 || !reflect.DeepEqual(semanticJSON(tb, item["ID"]), semanticJSON(tb, wantID)) {
		tb.Fatal("captured item has an empty or incorrect ID")
	}
	w.op, w.response = "GetItem", append(append([]byte(`{"Item":`), f.item...), '}')
	tb.Logf("%s: item=%d bytes, response=%d bytes, rows=1", table, len(f.item), len(w.response))
	return f
}

// Compare the complete protocol JSON; only DynamoDB sets ignore element order.
func semanticJSON(tb testing.TB, raw []byte) any {
	tb.Helper()
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		tb.Fatal(err)
	}
	var normalize func(any)
	normalize = func(value any) {
		switch value := value.(type) {
		case map[string]any:
			for key, child := range value {
				if key == "SS" || key == "NS" || key == "BS" {
					if set, ok := child.([]any); ok {
						sort.Slice(set, func(i, j int) bool { return set[i].(string) < set[j].(string) })
					}
				}
				normalize(child)
			}
		case []any:
			for _, child := range value {
				normalize(child)
			}
		}
	}
	normalize(value)
	return value
}

func (f *repositoryFixture[T]) verifyPuts(tb testing.TB) {
	tb.Helper()
	f.wire.op, f.wire.response = "PutItem", []byte(`{}`)
	for i, put := range []func() error{f.putV1, f.putV2} {
		f.wire.capture, f.wire.calls, f.wire.request = true, 0, nil
		if err := put(); err != nil {
			tb.Fatalf("v%d put: %v", i+1, err)
		}
		actual := f.captured(tb).Item
		if !reflect.DeepEqual(semanticJSON(tb, f.item), semanticJSON(tb, actual)) {
			tb.Fatalf("v%d complete PutItem JSON differs:\ngot: %s\nwant v1: %s", i+1, actual, f.item)
		}
	}
	f.wire.op, f.wire.response = "GetItem", append(append([]byte(`{"Item":`), f.item...), '}')
	f.verifyReads(tb)
}

func (f *repositoryFixture[T]) verifyReads(tb testing.TB) {
	tb.Helper()
	for i, read := range []func() ([]T, error){f.readV1, f.readV2} {
		f.wire.capture, f.wire.calls, f.wire.request = true, 0, nil
		rows, err := read()
		if err != nil {
			tb.Fatalf("v%d read: %v", i+1, err)
		}
		request := f.captured(tb)
		if f.scan {
			if request.Limit != len(f.want) || len(request.Key) != 0 || len(request.ExclusiveStartKey) != 0 {
				tb.Fatalf("v%d incorrect scan request: %+v", i+1, request)
			}
		} else {
			key, err := json.Marshal(map[string]map[string]string{"ID": {"S": f.id}})
			if err != nil {
				tb.Fatal(err)
			}
			if !reflect.DeepEqual(semanticJSON(tb, request.Key), semanticJSON(tb, key)) {
				tb.Fatalf("v%d incorrect GetItem key: %s", i+1, request.Key)
			}
		}
		if len(rows) == 0 || len(rows) != len(f.want) || !reflect.DeepEqual(rows, f.want) {
			tb.Fatalf("v%d decoded output differs from original models:\ngot: %#v\nwant: %#v", i+1, rows, f.want)
		}
		for j := range rows {
			if reflect.ValueOf(rows[j]).IsZero() {
				tb.Fatalf("v%d empty row %d", i+1, j)
			}
		}
	}
}

func newArticleScan(tb testing.TB) *repositoryFixture[model.Article] {
	tb.Helper()
	f := newRepositoryFixture(tb, model.NewArticle(0), "article")
	// Clone the captured write, changing only its validated, unique JSON string ID.
	idJSON, err := json.Marshal(f.id)
	if err != nil {
		tb.Fatal(err)
	}
	if bytes.Count(f.item, idJSON) != 1 {
		tb.Fatal("fixture ID must occur exactly once in captured item")
	}
	base := f.want[0]
	firstID := fmt.Sprintf("%s-scan-%06d", base.ID, 0)
	firstIDJSON, err := json.Marshal(firstID)
	if err != nil {
		tb.Fatal(err)
	}
	itemBytes := len(f.item) - len(idJSON) + len(firstIDJSON)
	count := ((1 << 20) - 128) / (itemBytes + 1)
	if count < 2 {
		tb.Fatal("article fixture too large for a multirow scan")
	}
	body := make([]byte, 0, 1<<20)
	body = append(body, `{"Items":[`...)
	f.want = make([]model.Article, count)
	ids := make(map[string]bool, count)
	for i := range f.want {
		row := base
		row.ID = fmt.Sprintf("%s-scan-%06d", base.ID, i)
		if row.ID == "" || ids[row.ID] {
			tb.Fatalf("empty or duplicate scan ID at row %d", i)
		}
		ids[row.ID], f.want[i] = true, row
		replacement, err := json.Marshal(row.ID)
		if err != nil {
			tb.Fatal(err)
		}
		if i > 0 {
			body = append(body, ',')
		}
		body = append(body, bytes.Replace(f.item, idJSON, replacement, 1)...)
	}
	body = fmt.Appendf(body, `],"Count":%d,"ScannedCount":%d}`, count, count)
	if len(body) > 1<<20 || len(body) < (1<<20)-itemBytes-128 {
		tb.Fatalf("scan response is not approximately 1 MiB: %d bytes", len(body))
	}
	f.scan, f.wire.op, f.wire.response = true, "Scan", body
	tb.Logf("article scan: item=%d bytes, response=%d bytes, distinct rows=%d", len(f.item), len(body), count)
	return f
}

func TestParity(t *testing.T) {
	t.Run("article", func(t *testing.T) {
		newRepositoryFixture(t, model.NewArticle(0), "article").verifyPuts(t)
	})
	t.Run("account", func(t *testing.T) {
		newRepositoryFixture(t, model.NewAccount(0), "account").verifyPuts(t)
	})
	t.Run("article_scan_1MiB", func(t *testing.T) {
		newArticleScan(t).verifyReads(t)
	})
}
