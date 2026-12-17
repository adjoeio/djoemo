package djoemo

import "context"

type KeyInterface interface {
	TableName() string
	HashKeyName() *string
	RangeKeyName() *string
	HashKey() any
	RangeKey() any
}

type QueryInterface interface {
	KeyInterface
	RangeOp() Operator
	Limit() *int64
	Descending() bool
}

type ModelInterface interface {
	GetVersion() uint
	IncreaseVersion()
	InitCreatedAt()
	InitUpdatedAt()
}

type IteratorInterface interface {
	NextItem(any) bool
	Err() error
}

type RepositoryInterface interface {
	WithLog(LogInterface)
	WithMetrics(MetricsInterface)
	GetItemWithContext(context.Context, KeyInterface, any) (bool, error)
	SaveItemWithContext(context.Context, KeyInterface, any) error
	DeleteItemWithContext(context.Context, KeyInterface) error
	OptimisticLockSaveWithContext(context.Context, KeyInterface, any) (bool, error)
	ConditionalUpdateWithContext(context.Context, KeyInterface, any, string, ...any) (bool, error)
	UpdateWithContext(context.Context, UpdateExpression, KeyInterface, map[string]any) error
	UpdateWithUpdateExpressions(context.Context, KeyInterface, UpdateExpressions) error
	UpdateWithUpdateExpressionsAndReturnValue(context.Context, KeyInterface, any, UpdateExpressions) error
	ConditionalUpdateWithUpdateExpressionsAndReturnValue(context.Context, KeyInterface, any, UpdateExpressions, string, ...any) (bool, error)
	SaveItemsWithContext(context.Context, KeyInterface, any) error
	DeleteItemsWithContext(context.Context, []KeyInterface) error
	GetItemsWithContext(context.Context, KeyInterface, any) (bool, error)
	QueryWithContext(context.Context, QueryInterface, any) error
	GIndex(string) GlobalIndexInterface
	ScanIteratorWithContext(context.Context, KeyInterface, int64) (IteratorInterface, error)
	BatchGetItemsWithContext(context.Context, []KeyInterface, any) (bool, error)
}

type GlobalIndexInterface interface {
	WithLog(LogInterface)
	WithMetrics(MetricsInterface)
	GetItemWithContext(context.Context, KeyInterface, any) (bool, error)
	GetItemsWithContext(context.Context, KeyInterface, any) (bool, error)
	GetItemsWithRangeWithContext(context.Context, KeyInterface, any) (bool, error)
	QueryWithContext(context.Context, QueryInterface, any) error
}
