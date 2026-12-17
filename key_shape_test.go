package djoemo

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type keyShapeClient struct {
	Client
	keys       []map[string]types.AttributeValue
	conditions []string
	puts       int
}

func (c *keyShapeClient) DeleteItem(_ context.Context, in *dynamodb.DeleteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	c.keys = append(c.keys, in.Key)
	return &dynamodb.DeleteItemOutput{}, nil
}

func (c *keyShapeClient) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	c.keys = append(c.keys, in.Key)
	return &dynamodb.UpdateItemOutput{}, nil
}

func (c *keyShapeClient) BatchGetItem(_ context.Context, in *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	c.keys = append(c.keys, in.RequestItems["items"].Keys...)
	return &dynamodb.BatchGetItemOutput{}, nil
}

func (c *keyShapeClient) BatchWriteItem(_ context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	for _, write := range in.RequestItems["items"] {
		if write.DeleteRequest != nil {
			c.keys = append(c.keys, write.DeleteRequest.Key)
		} else {
			c.puts++
		}
	}
	return &dynamodb.BatchWriteItemOutput{}, nil
}

func (c *keyShapeClient) PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	c.puts++
	return &dynamodb.PutItemOutput{}, nil
}

func (c *keyShapeClient) Query(_ context.Context, in *dynamodb.QueryInput, _ ...func(*dynamodb.Options)) (*dynamodb.QueryOutput, error) {
	c.conditions = append(c.conditions, *in.KeyConditionExpression)
	return &dynamodb.QueryOutput{}, nil
}

// v1 models of hash-only tables build keys with an empty range name and value.
func hashOnlyKeyShapes() map[string]KeyInterface {
	base := func() *key { return Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one") }
	return map[string]KeyInterface{
		"no range":                   base(),
		"empty range name and value": base().WithRangeKeyName("").WithRangeKey(""),
		"empty range name only":      base().WithRangeKeyName(""),
	}
}

func TestHashOnlyKeyShapesReachEveryOperation(t *testing.T) {
	ctx := context.Background()
	for name, key := range hashOnlyKeyShapes() {
		t.Run(name, func(t *testing.T) {
			client := &keyShapeClient{}
			repo := NewRepository(client)
			var out []struct{ ID string }

			if err := repo.DeleteItemWithContext(ctx, key); err != nil {
				t.Fatalf("delete: %v", err)
			}
			if err := repo.UpdateWithContext(ctx, Set, key, map[string]any{"Count": 1}); err != nil {
				t.Fatalf("update: %v", err)
			}
			mixed := []KeyInterface{key, Key().WithTableName("items").WithHashKeyName("id").WithHashKey("two")}
			if _, err := repo.BatchGetItemsWithContext(ctx, mixed, &out); err != nil {
				t.Fatalf("batch get: %v", err)
			}
			if err := repo.DeleteItemsWithContext(ctx, mixed); err != nil {
				t.Fatalf("batch delete: %v", err)
			}

			if len(client.keys) != 6 {
				t.Fatalf("requests carried %d keys, want 6", len(client.keys))
			}
			for i, sent := range client.keys {
				if _, ok := sent["id"].(*types.AttributeValueMemberS); !ok || len(sent) != 1 {
					t.Fatalf("key %d = %v, want only the hash attribute", i, sent)
				}
			}
		})
	}
}

func TestQueryIgnoresEmptyRangeNameOfHashOnlyModels(t *testing.T) {
	client := &keyShapeClient{}
	q := Query().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKeyName("").WithRangeKey("")
	var out []struct{ ID string }

	err := NewRepository(client).QueryWithContext(context.Background(), q, &out)

	if err != nil || len(client.conditions) != 1 || client.conditions[0] != "#h = :h" {
		t.Fatalf("err=%v conditions=%v", err, client.conditions)
	}
}

// A put carries its key inside the item, so callers pass a key that only names
// the table, as v1 call sites do with an empty model's Key().
func TestSavesNeedOnlyTableAndHashKeyName(t *testing.T) {
	ctx := context.Background()
	items := []struct{ ID string }{{"one"}, {"two"}}
	for name, key := range map[string]KeyInterface{
		"empty hash value": Key().WithTableName("items").WithHashKeyName("id").WithHashKey(""),
		"nil hash value":   Key().WithTableName("items").WithHashKeyName("id"),
	} {
		t.Run(name, func(t *testing.T) {
			client := &keyShapeClient{}
			repo := NewRepository(client)

			if err := repo.SaveItemsWithContext(ctx, key, items); err != nil {
				t.Fatalf("batch save: %v", err)
			}
			if err := repo.SaveItemWithContext(ctx, key, items[0]); err != nil {
				t.Fatalf("save: %v", err)
			}

			if client.puts != 3 {
				t.Fatalf("puts = %d, want 3", client.puts)
			}
		})
	}
	for name, tc := range map[string]struct {
		key  KeyInterface
		want error
	}{
		"no table":         {Key().WithHashKeyName("id").WithHashKey("one"), ErrInvalidTableName},
		"no hash key name": {Key().WithTableName("items").WithHashKey("one"), ErrInvalidHashKeyName},
	} {
		t.Run(name, func(t *testing.T) {
			client := &keyShapeClient{}
			repo := NewRepository(client)

			batchErr := repo.SaveItemsWithContext(ctx, tc.key, items)
			saveErr := repo.SaveItemWithContext(ctx, tc.key, items[0])

			if !errors.Is(batchErr, tc.want) || !errors.Is(saveErr, tc.want) || client.puts != 0 {
				t.Fatalf("batch=%v save=%v puts=%d", batchErr, saveErr, client.puts)
			}
		})
	}
}
