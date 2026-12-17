package djoemo

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

type repositoryTestClient struct {
	Client
	get    func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error)
	put    func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error)
	delete func(context.Context, *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error)
}

func (c repositoryTestClient) GetItem(ctx context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return c.get(ctx, in)
}

func (c repositoryTestClient) PutItem(ctx context.Context, in *dynamodb.PutItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	return c.put(ctx, in)
}

func (c repositoryTestClient) DeleteItem(ctx context.Context, in *dynamodb.DeleteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	return c.delete(ctx, in)
}

func TestRepositoryGetKeyShapes(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  KeyInterface
		size int
	}{
		{"hash", Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one"), 1},
		{"empty range", Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKeyName("").WithRangeKey(""), 1},
		{"named empty range", Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKeyName("sort").WithRangeKey(""), 1},
		{"composite", Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKeyName("sort").WithRangeKey("two"), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client := repositoryTestClient{get: func(got context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				called = true
				if got != ctx || *in.TableName != "items" || len(in.Key) != tc.size {
					t.Fatalf("context=%v input=%+v", got, in)
				}
				id, ok := in.Key["id"].(*types.AttributeValueMemberS)
				if !ok || id.Value != "one" {
					t.Fatal(in.Key)
				}
				if tc.size == 2 {
					sort, ok := in.Key["sort"].(*types.AttributeValueMemberS)
					if !ok || sort.Value != "two" {
						t.Fatal(in.Key)
					}
				}
				return &dynamodb.GetItemOutput{Item: map[string]types.AttributeValue{"id": id}}, nil
			}}
			codec := Codec{EncodeValue: func(v any) (types.AttributeValue, error) {
				s, ok := v.(string)
				if !ok || s == "" {
					return nil, errors.New("empty or invalid value")
				}
				return &types.AttributeValueMemberS{Value: s}, nil
			}, DecodeItem: func(item map[string]types.AttributeValue, out any) error {
				*out.(*string) = item["id"].(*types.AttributeValueMemberS).Value
				return nil
			}}
			var out string
			found, err := NewRepository(client, codec).GetItemWithContext(ctx, tc.key, &out)
			if err != nil || !found || !called || out != "one" {
				t.Fatalf("found=%v called=%v out=%q err=%v", found, called, out, err)
			}
		})
	}
}

func TestRepositoryGetMissingAndErrors(t *testing.T) {
	apiErr, decodeErr := errors.New("api"), errors.New("decode")
	for _, tc := range []struct {
		name              string
		item              map[string]types.AttributeValue
		api, decode, want error
		decoded           bool
	}{
		{"missing", nil, nil, nil, nil, false},
		{"api", nil, apiErr, nil, apiErr, false},
		{"decode", map[string]types.AttributeValue{"id": &types.AttributeValueMemberS{Value: "one"}}, nil, decodeErr, decodeErr, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoded := false
			client := repositoryTestClient{get: func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				return &dynamodb.GetItemOutput{Item: tc.item}, tc.api
			}}
			codec := Codec{EncodeValue: updateTestEncode, DecodeItem: func(map[string]types.AttributeValue, any) error { decoded = true; return tc.decode }}
			found, err := NewRepository(client, codec).GetItemWithContext(context.Background(), updateTestKey(), new(string))
			if found || !errors.Is(err, tc.want) || decoded != tc.decoded {
				t.Fatalf("found=%v decoded=%v err=%v", found, decoded, err)
			}
		})
	}
}

func TestRepositoryRejectsNilAttributeValues(t *testing.T) {
	values := []types.AttributeValue{nil, (*types.AttributeValueMemberB)(nil), (*types.AttributeValueMemberBOOL)(nil), (*types.AttributeValueMemberBS)(nil), (*types.AttributeValueMemberL)(nil), (*types.AttributeValueMemberM)(nil), (*types.AttributeValueMemberN)(nil), (*types.AttributeValueMemberNS)(nil), (*types.AttributeValueMemberNULL)(nil), (*types.AttributeValueMemberS)(nil), (*types.AttributeValueMemberSS)(nil), (*types.UnknownUnionMember)(nil)}
	for _, value := range values {
		t.Run(fmt.Sprintf("%T", value), func(t *testing.T) {
			client := repositoryTestClient{get: func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				t.Fatal("nil attribute reached client")
				return nil, nil
			}}
			r := NewRepository(client, Codec{EncodeValue: func(any) (types.AttributeValue, error) { return value, nil }})
			found, err := r.GetItemWithContext(context.Background(), updateTestKey(), new(string))
			if found || !errors.Is(err, ErrNilAttributeValue) {
				t.Fatalf("found=%v err=%v", found, err)
			}
		})
	}
}

func TestRepositoryMutationsRejectMalformedKeys(t *testing.T) {
	for _, key := range []KeyInterface{
		nil, Key(), Key().WithTableName("items"), Key().WithTableName("items").WithHashKeyName("id"),
		Key().WithTableName("items").WithHashKeyName("").WithHashKey("one"),
		Key().WithTableName("items").WithHashKeyName("id").WithHashKey(""),
		Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKeyName("").WithRangeKey("two"),
		Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKeyName("sort").WithRangeKey(""),
		Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKeyName("sort"),
		Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKey("two"),
		Key().WithTableName("items").WithHashKeyName("id").WithHashKey("one").WithRangeKeyName("id").WithRangeKey("two"),
	} {
		client := repositoryTestClient{delete: func(context.Context, *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			t.Fatal("malformed delete reached client")
			return nil, nil
		}}
		r := NewRepository(client, Codec{EncodeValue: updateTestEncode})
		if err := r.DeleteItemWithContext(context.Background(), key); err == nil {
			t.Fatalf("accepted delete key: %+v", key)
		}
		if err := r.UpdateWithContext(context.Background(), Set, key, map[string]any{"Count": 1}); err == nil {
			t.Fatalf("accepted update key: %+v", key)
		}
	}
}

func TestRepositoryCRUDContextAndConditionClassification(t *testing.T) {
	apiErr := errors.New("api")
	for _, tc := range []struct {
		name string
		api  error
		met  bool
		want error
	}{
		{"success", nil, true, nil},
		{"condition", &types.ConditionalCheckFailedException{}, false, nil},
		{"wrapped condition", fmt.Errorf("wrapped: %w", &types.ConditionalCheckFailedException{}), false, nil},
		{"api", apiErr, false, apiErr},
		{"canceled", context.Canceled, false, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if errors.Is(tc.api, context.Canceled) {
				cancel()
			}
			puts, deletes := 0, 0
			client := repositoryTestClient{
				put: func(got context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
					puts++
					if got != ctx || *in.TableName != "items" || len(in.Item) != 1 {
						t.Fatal(in)
					}
					return &dynamodb.PutItemOutput{}, tc.api
				},
				delete: func(got context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
					deletes++
					if got != ctx || *in.TableName != "items" || len(in.Key) != 2 {
						t.Fatal(in)
					}
					return &dynamodb.DeleteItemOutput{}, tc.api
				},
			}
			codec := Codec{EncodeValue: func(v any) (types.AttributeValue, error) {
				if version, ok := v.(uint); ok {
					return &types.AttributeValueMemberN{Value: fmt.Sprint(version)}, nil
				}
				return updateTestEncode(v)
			}, EncodeItem: func(any) (map[string]types.AttributeValue, error) {
				return map[string]types.AttributeValue{"id": &types.AttributeValueMemberS{Value: "one"}}, nil
			}}
			r := NewRepository(client, codec)
			if err := r.SaveItemWithContext(ctx, updateTestKey(), "item"); !errors.Is(err, tc.api) {
				t.Fatal(err)
			}
			if err := r.DeleteItemWithContext(ctx, updateTestKey()); !errors.Is(err, tc.api) {
				t.Fatal(err)
			}
			met, err := r.ConditionalUpdateWithContext(ctx, updateTestKey(), "item", "Version = ?", uint(2))
			if met != tc.met || !errors.Is(err, tc.want) {
				t.Fatalf("met=%v err=%v", met, err)
			}
			model := &Model{Version: 2}
			met, err = r.OptimisticLockSaveWithContext(ctx, updateTestKey(), model)
			if met != tc.met || !errors.Is(err, tc.want) || model.Version != 3 || model.CreatedAt == nil || model.UpdatedAt == nil {
				t.Fatalf("met=%v err=%v model=%+v", met, err, model)
			}
			if puts != 3 || deletes != 1 {
				t.Fatalf("puts=%d deletes=%d", puts, deletes)
			}
		})
	}
}
