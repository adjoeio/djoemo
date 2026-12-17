package model

import (
	"strconv"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// Stamp and Kind stand in for application types with their own wire format:
// the value-receiver kind, like enums. Both libraries use the same N attribute.
type Stamp int64

func (s Stamp) MarshalDynamo() (types.AttributeValue, error) {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(int64(s), 10)}, nil
}

func (s *Stamp) UnmarshalDynamo(av types.AttributeValue) error {
	n, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		return errExpectedNumber
	}
	v, err := strconv.ParseInt(n.Value, 10, 64)
	*s = Stamp(v)
	return err
}

type Kind int

func (k Kind) MarshalDynamo() (types.AttributeValue, error) {
	return &types.AttributeValueMemberN{Value: strconv.Itoa(int(k))}, nil
}

func (k *Kind) UnmarshalDynamo(av types.AttributeValue) error {
	n, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		return errExpectedNumber
	}
	v, err := strconv.Atoi(n.Value)
	*k = Kind(v)
	return err
}

// Nanos is the pointer-receiver kind, like a timestamp type: the marshaler is
// declared on *Nanos, so encoding a Nanos field needs an addressable value.
type Nanos int64

func (n *Nanos) MarshalDynamo() (types.AttributeValue, error) {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(int64(*n), 10)}, nil
}

func (n *Nanos) UnmarshalDynamo(av types.AttributeValue) error {
	num, ok := av.(*types.AttributeValueMemberN)
	if !ok {
		return errExpectedNumber
	}
	v, err := strconv.ParseInt(num.Value, 10, 64)
	*n = Nanos(v)
	return err
}

type codecError string

func (e codecError) Error() string { return string(e) }

const errExpectedNumber = codecError("expected a number attribute")

// ArticleValueMethods adds eight fields with value-receiver marshalers, like
// enums, to Article.
type ArticleValueMethods struct {
	Article
	PublishedAt, ArchivedAt, ChangedAt, ReviewedAt Stamp
	Type, Layout, Audience, Tone                   Kind
}

// ArticlePointerMethods adds the same eight fields with pointer-receiver
// marshalers, like timestamp types.
type ArticlePointerMethods struct {
	Article
	PublishedAt, ArchivedAt, ChangedAt, ReviewedAt Nanos
	Type, Layout, Audience, Tone                   Nanos
}

func NewArticleValueMethods(i int) ArticleValueMethods {
	return ArticleValueMethods{Article: NewArticle(i),
		PublishedAt: 1735689600000000000, ArchivedAt: 1767225600000000000, ChangedAt: 1735776000000000000, ReviewedAt: 1735776000000000001,
		Type: 1, Layout: 2, Audience: 3, Tone: 2}
}

func NewArticlePointerMethods(i int) ArticlePointerMethods {
	return ArticlePointerMethods{Article: NewArticle(i),
		PublishedAt: 1735689600000000000, ArchivedAt: 1767225600000000000, ChangedAt: 1735776000000000000, ReviewedAt: 1735776000000000001,
		Type: 1, Layout: 2, Audience: 3, Tone: 2}
}
