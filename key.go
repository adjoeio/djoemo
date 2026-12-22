package djoemo

type key struct {
	tableName    string
	hashKeyName  *string
	rangeKeyName *string
	hashKey      any
	rangeKey     any
}

func Key() *key                               { return &key{} }
func (k *key) WithTableName(v string) *key    { k.tableName = v; return k }
func (k *key) WithHashKeyName(v string) *key  { k.hashKeyName = &v; return k }
func (k *key) WithRangeKeyName(v string) *key { k.rangeKeyName = &v; return k }
func (k *key) WithHashKey(v any) *key         { k.hashKey = v; return k }
func (k *key) WithRangeKey(v any) *key        { k.rangeKey = v; return k }
func (k *key) TableName() string              { return k.tableName }
func (k *key) HashKeyName() *string           { return k.hashKeyName }
func (k *key) RangeKeyName() *string          { return k.rangeKeyName }
func (k *key) HashKey() any                   { return k.hashKey }
func (k *key) RangeKey() any                  { return k.rangeKey }

// validTable checks what a put needs from a key: the item carries its own key
// attributes, so callers may pass a key that only names the table.
func validTable(k KeyInterface) error {
	switch {
	case k == nil || k.TableName() == "":
		return ErrInvalidTableName
	case k.HashKeyName() == nil || *k.HashKeyName() == "":
		return ErrInvalidHashKeyName
	}
	return nil
}

func validKey(k KeyInterface) error {
	if err := validTable(k); err != nil {
		return err
	}
	if k.HashKey() == nil {
		return ErrInvalidHashKeyValue
	}
	if value, ok := k.HashKey().(string); ok && value == "" {
		return ErrInvalidHashKeyValue
	}
	return nil
}

// rangeKey returns the range attribute of a valid key, or an empty name when the
// key addresses a hash-only table. v1 models of hash-only tables report an empty
// range name and value rather than none, so that shape counts as absent.
// ignoreEmptyValue also drops a named range whose value is an empty string.
func rangeKey(k KeyInterface, ignoreEmptyValue bool) (name string, value any, err error) {
	if pointer := k.RangeKeyName(); pointer != nil {
		name = *pointer
	}
	value = k.RangeKey()
	text, isText := value.(string)
	emptyText := isText && text == ""
	switch {
	case name == "" && (value == nil || emptyText):
		return "", nil, nil
	case name == "":
		return "", nil, ErrInvalidRangeKey
	case emptyText && ignoreEmptyValue:
		return "", nil, nil
	case value == nil || emptyText || name == *k.HashKeyName():
		return "", nil, ErrInvalidRangeKey
	}
	return name, value, nil
}
