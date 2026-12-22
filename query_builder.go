package djoemo

type Operator string

const (
	Equal          Operator = "EQ"
	NotEqual       Operator = "NE"
	Less           Operator = "LT"
	LessOrEqual    Operator = "LE"
	Greater        Operator = "GT"
	GreaterOrEqual Operator = "GE"
	BeginsWith     Operator = "BEGINS_WITH"
	Between        Operator = "BETWEEN"
)

type query struct {
	key
	rangeOp    Operator
	descending bool
	limit      *int64
}

func Query() *query                               { return &query{} }
func (q *query) WithTableName(v string) *query    { q.tableName = v; return q }
func (q *query) WithHashKeyName(v string) *query  { q.hashKeyName = &v; return q }
func (q *query) WithRangeKeyName(v string) *query { q.rangeKeyName = &v; return q }
func (q *query) WithHashKey(v any) *query         { q.hashKey = v; return q }
func (q *query) WithRangeKey(v any) *query        { q.rangeKey = v; return q }
func (q *query) WithRangeOp(v Operator) *query    { q.rangeOp = v; return q }
func (q *query) WithLimit(v int64) *query         { q.limit = &v; return q }
func (q *query) WithDescending() *query           { q.descending = true; return q }
func (q *query) RangeOp() Operator {
	if q.rangeOp == "" {
		return Equal
	}
	return q.rangeOp
}
func (q *query) Limit() *int64    { return q.limit }
func (q *query) Descending() bool { return q.descending }
