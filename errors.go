package djoemo

import "errors"

var (
	ErrInvalidTableName        = errors.New("invalid table name")
	ErrInvalidHashKeyName      = errors.New("invalid hash key name")
	ErrInvalidHashKeyValue     = errors.New("invalid hash key value")
	ErrNoItemFound             = errors.New("no item found")
	ErrInvalidSliceType        = errors.New("invalid type expected slice")
	ErrInvalidPointerSliceType = errors.New("invalid type expected pointer of slice")
	ErrInvalidBatchRequest     = errors.New("batch request with multiple tables")
	ErrNotModel                = errors.New("items to use with OptimisticLock must implement the ModelInterface")
	ErrNilAttributeValue       = errors.New("codec returned a nil attribute value")
	ErrInvalidRangeKey         = errors.New("invalid range key name or value")
)

const TableName = "TableName"
