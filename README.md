# djoemo v2

```go
import "github.com/adjoeio/djoemo/v2"
```

djoemo is a repository-style wrapper around the AWS SDK v2 DynamoDB client. It covers
key-based reads and writes, update expressions, conditional writes, queries, GSI reads,
scans and batches with retry. Items are encoded with cached reflection, so models need
no registration or generated code.

## Install

```sh
go get github.com/adjoeio/djoemo/v2@<commit>
```

Until the first v2 tag, pin a commit. After that, `go get github.com/adjoeio/djoemo/v2`
picks the latest release.

## Example

```go
package main

import (
	"context"
	"fmt"

	"github.com/adjoeio/djoemo/v2"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

type User struct {
	UserUUID string
	Email    string
}

func main() {
	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		panic(err)
	}

	repo := djoemo.NewRepository(dynamodb.NewFromConfig(cfg))
	key := djoemo.Key().
		WithTableName("Users").
		WithHashKeyName("UserUUID").
		WithHashKey("user-123")

	var user User
	found, err := repo.GetItemWithContext(ctx, key, &user)
	if err != nil {
		panic(err)
	}
	if found {
		fmt.Println(user.Email)
	}
}
```

djoemo does not create the client. Credentials, region and endpoint come from the
AWS SDK configuration.

## Operations

```go
key := djoemo.Key().WithTableName("user").WithHashKeyName("UserUUID").WithHashKey("123")
q := djoemo.Query().WithTableName("user").WithHashKeyName("UserUUID").WithHashKey("123").
	WithRangeKeyName("Email").WithRangeKey("user@").WithRangeOp(djoemo.BeginsWith).WithLimit(50)

found, err := repo.GetItemWithContext(ctx, key, &user)
err = repo.SaveItemWithContext(ctx, key, &user)
err = repo.DeleteItemWithContext(ctx, key)
found, err = repo.GetItemsWithContext(ctx, key, &users) // all items with this hash key
err = repo.QueryWithContext(ctx, q, &users)
```

- `found == false` with a nil error means there is no item. It is not a failure.
- The range operators are `Equal` (the default), `Less`, `LessOrEqual`, `Greater`,
  `GreaterOrEqual`, `BeginsWith` and `Between`, which takes a two-element slice.
  `WithDescending()` reverses the order.
- `OptimisticLockSaveWithContext` (for models implementing `ModelInterface`) and
  `ConditionalUpdateWithContext` return `false, nil` when the condition fails. Only
  `true, nil` means the write happened.

### Updates

```go
err = repo.UpdateWithUpdateExpressions(ctx, key, djoemo.UpdateExpressions{
	djoemo.Set:     {"Email": "new@example.com"},
	djoemo.Add:     {"LoginCount": 1},
	djoemo.SetExpr: {"'Score' = 'Score' + ?": []any{10}},
})
```

The expression kinds are `Set`, `SetIfNotExists`, `SetSet`, `Add` and `SetExpr`. `SetSet`
stores the value as a set, and an empty set removes the attribute. In `SetExpr` keys and
in condition expressions, `'Name'` quotes an attribute name, `?` takes the next argument
as a value and `$` takes it as a name. The `...AndReturnValue` variants decode the
updated item into a destination.

### Batches, scans and indexes

```go
found, err := repo.BatchGetItemsWithContext(ctx, keys, &users)
err = repo.SaveItemsWithContext(ctx, key, items)
err = repo.DeleteItemsWithContext(ctx, keys)

it, err := repo.ScanIteratorWithContext(ctx, key, 0) // 0 means no page limit
if err != nil {
	return err
}
for it.NextItem(&user) {
	// use user
}
if err := it.Err(); err != nil { // set only when the scan stopped early
	return err
}

index := repo.GIndex("UserEmailIndex")
found, err = index.GetItemsWithContext(ctx, key, &users)
found, err = index.GetItemWithContext(ctx, key, &user) // ErrTooMany if several match
err = index.QueryWithContext(ctx, q, &users)
```

Batch keys must share the table and the key shape. djoemo splits requests at DynamoDB's
limits of 100 reads and 25 writes, and retries unprocessed items with jittered backoff
for up to 5 seconds. After that the call returns `ErrBatchRetryExhausted`, and some
writes may already have been applied.

## Encoding

A field is stored under its Go name, or under the name in a `dynamo:"Name"` tag.
`dynamo:"-"` skips it, `,omitempty` leaves out zero values, and `,set` stores a string or
number collection as a DynamoDB set, which decodes into a slice, `map[K]bool` or
`map[K]struct{}`. Other guregu tag options are ignored. Empty strings and binary values,
nil maps and nil pointers are left out, and nil slices are written as empty lists.

A type can encode itself with these methods, plus the matching `Unmarshal...` methods.
They are checked in this order:

```go
MarshalDynamoV2() (types.AttributeValue, error)
MarshalDynamoDBAttributeValue() (types.AttributeValue, error)
MarshalDynamo() (types.AttributeValue, error)
```

`types` is the AWS SDK v2 package. A method with the AWS SDK v1 signature returns an error
that names the type. Add `MarshalDynamoV2` and `UnmarshalDynamoV2` next to it, and
v1 callers keep using the old methods. `encoding.TextMarshaler` types are stored as
strings, which includes `time.Time`. `DjoemoTime` stores Unix nanoseconds as a number.

For types you cannot add methods to, register a hook. Hooks win over methods and must be
safe for concurrent use:

```go
codec := djoemo.NewCachedCodec(map[reflect.Type]djoemo.Hook{
	reflect.TypeFor[AppID](): {
		Encode: func(v reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberS{Value: v.String()}, nil
		},
	},
})
repo := djoemo.NewRepository(client, codec)
```

To replace encoding completely, pass a `Codec` with your own functions. It must set every
function that your calls use.

## Migrating from v1

- v1 (`github.com/adjoeio/djoemo`) is a separate module with its own types. Its fixes go
  to the `v0` branch.
- `NewRepository` takes an AWS SDK v2 client instead of `dynamodbiface.DynamoDBAPI`.
  v2 does not depend on guregu/dynamo or AWS SDK v1.
- Iterators have `Err()`, and Prometheus metrics moved to the `prommetrics` package.
- For the supported types and tags, v2 writes the attributes v1 wrote, so each reads
  the other's rows. Hash-only keys from v1 models (`WithRangeKeyName("")`) work,
  `SaveItemWithContext(ctx, new(Model).Key(), item)` still works, and a nil pointer is
  still passed to a pointer-receiver marshaler.

## Metrics

```go
repo.WithMetrics(prommetrics.New(registry, nil)) // nil uses prommetrics.DefaultConfig()
```

`prommetrics` records a counter and a histogram per operation (`read`, `commit`,
`update`, `delete`), labelled `status`, `table` and `source`. `source` is the value set
with `djoemo.WithSourceLabel(ctx, ...)`, or else the caller's `file.go:line`. Recording
never fails a DynamoDB call. `WithMetrics` accepts any `MetricsInterface`.

## Testing

`Client` is an interface of the DynamoDB methods djoemo calls. Embed it in a fake and
implement only the methods your test uses, so tests need no DynamoDB.

## Benchmarks

Comparisons with v1 and between revisions are in [`benchmarks/`](benchmarks/README.md).
