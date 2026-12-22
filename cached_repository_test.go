package djoemo

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func TestRepositoryDefaultSaveGetAttributes(t *testing.T) {
	type record struct {
		ID string `dynamo:"id,hash"`
		Model
		When DjoemoTime
		Tags []string `dynamo:",set"`
	}
	stamp := Date(2026, time.January, 2, 3, 4, 5, 123456789, time.UTC)
	in := record{ID: "one", Model: Model{Version: 3, CreatedAt: &stamp, UpdatedAt: &stamp}, When: stamp, Tags: []string{"a", "b"}}
	want := map[string]types.AttributeValue{
		"id":        &types.AttributeValueMemberS{Value: "one"},
		"Version":   &types.AttributeValueMemberN{Value: "3"},
		"CreatedAt": &types.AttributeValueMemberN{Value: "1767323045123456789"},
		"UpdatedAt": &types.AttributeValueMemberN{Value: "1767323045123456789"},
		"When":      &types.AttributeValueMemberN{Value: "1767323045123456789"},
		"Tags":      &types.AttributeValueMemberSS{Value: []string{"a", "b"}},
	}
	var stored map[string]types.AttributeValue
	client := repositoryTestClient{
		put: func(_ context.Context, input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			stored = input.Item
			return &dynamodb.PutItemOutput{}, nil
		},
		get: func(_ context.Context, input *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			if !reflect.DeepEqual(input.Key, map[string]types.AttributeValue{"id": &types.AttributeValueMemberS{Value: "one"}}) {
				t.Fatalf("key: %#v", input.Key)
			}
			return &dynamodb.GetItemOutput{Item: stored}, nil
		},
	}
	key := Key().WithTableName("records").WithHashKeyName("id").WithHashKey("one")
	if err := NewRepository(client).SaveItemWithContext(context.Background(), key, in); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(stored, want) {
		t.Fatalf("stored attributes: %#v; want %#v", stored, want)
	}
	var out record
	found, err := NewRepository(client).GetItemWithContext(context.Background(), key, &out)
	if err != nil || !found || !reflect.DeepEqual(out, in) {
		t.Fatalf("found=%v err=%v out=%#v", found, err, out)
	}
}

func TestRepositoryExplicitCodecOverridesDefault(t *testing.T) {
	codec := NewCachedCodec(map[reflect.Type]Hook{
		reflect.TypeFor[string](): {Encode: func(v reflect.Value) (types.AttributeValue, error) {
			return &types.AttributeValueMemberS{Value: "custom:" + v.String()}, nil
		}},
	})
	var stored map[string]types.AttributeValue
	client := repositoryTestClient{put: func(_ context.Context, input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		stored = input.Item
		return &dynamodb.PutItemOutput{}, nil
	}}
	err := NewRepository(client, codec).SaveItemWithContext(context.Background(), updateTestKey(), struct{ ID string }{"one"})
	if err != nil || !reflect.DeepEqual(stored, map[string]types.AttributeValue{"ID": &types.AttributeValueMemberS{Value: "custom:one"}}) {
		t.Fatalf("stored=%#v err=%v", stored, err)
	}
}

func TestRepositoryDefaultOptimisticLockWritesModelTimestamps(t *testing.T) {
	stamp := Date(2026, time.January, 2, 3, 4, 5, 123456789, time.UTC)
	previous := Now
	Now = func() DjoemoTime { return stamp }
	t.Cleanup(func() { Now = previous })
	var stored map[string]types.AttributeValue
	client := repositoryTestClient{put: func(_ context.Context, input *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		stored = input.Item
		return &dynamodb.PutItemOutput{}, nil
	}}
	model := &Model{}
	saved, err := NewRepository(client).OptimisticLockSaveWithContext(context.Background(), updateTestKey(), model)
	want := map[string]types.AttributeValue{
		"Version":   &types.AttributeValueMemberN{Value: "1"},
		"CreatedAt": &types.AttributeValueMemberN{Value: "1767323045123456789"},
		"UpdatedAt": &types.AttributeValueMemberN{Value: "1767323045123456789"},
	}
	if err != nil || !saved || !reflect.DeepEqual(stored, want) {
		t.Fatalf("saved=%v err=%v stored=%#v", saved, err, stored)
	}
}
