package djoemo

import (
	"encoding"
	"encoding/base32"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var errExpression = errors.New("djoemo: invalid expression")

func boxArguments[T any](values []T) []any {
	args := make([]any, len(values))
	for i, value := range values {
		args[i] = value
	}
	return args
}

func expressionArgs(value any) ([]any, error) {
	switch v := value.(type) {
	case []any:
		return v, nil
	case []string:
		return boxArguments(v), nil
	case []bool:
		return boxArguments(v), nil
	case []int:
		return boxArguments(v), nil
	case []int8:
		return boxArguments(v), nil
	case []int16:
		return boxArguments(v), nil
	case []int32:
		return boxArguments(v), nil
	case []int64:
		return boxArguments(v), nil
	case []uint:
		return boxArguments(v), nil
	case []uint8:
		return boxArguments(v), nil
	case []uint16:
		return boxArguments(v), nil
	case []uint32:
		return boxArguments(v), nil
	case []uint64:
		return boxArguments(v), nil
	case []float32:
		return boxArguments(v), nil
	case []float64:
		return boxArguments(v), nil
	case []types.AttributeValue:
		return boxArguments(v), nil
	default:
		return nil, fmt.Errorf("%w: SetExpr requires a primitive slice, []types.AttributeValue or []any for domain types; got %T", errExpression, value)
	}
}

type expressionBuilder struct {
	repo   *Repository
	prefix string
	names  map[string]string
	values map[string]types.AttributeValue
}

func (b *expressionBuilder) name(name string) (string, error) {
	if name == "" {
		return "", fmt.Errorf("%w: empty attribute name", errExpression)
	}
	if b.names == nil {
		b.names = make(map[string]string)
	}
	token := "#s" + strings.TrimRight(base32.StdEncoding.EncodeToString([]byte(name)), "=")
	b.names[token] = name
	return token, nil
}

func (b *expressionBuilder) value(value any) (string, error) {
	av, err := b.repo.value(value)
	if err != nil {
		return "", err
	}
	return b.encodedValue(av), nil
}

func (b *expressionBuilder) encodedValue(av types.AttributeValue) string {
	if b.values == nil {
		b.values = make(map[string]types.AttributeValue)
	}
	token := ":" + b.prefix + strconv.Itoa(len(b.values))
	b.values[token] = av
	return token
}

// substitute follows the pinned v1.2.1 token rules, with checked argument counts.
func (b *expressionBuilder) substitute(expr string, args []any) (string, error) {
	if strings.TrimSpace(expr) == "" {
		return "", fmt.Errorf("%w: empty expression", errExpression)
	}
	var out strings.Builder
	arg := 0
	for i := 0; i < len(expr); i++ {
		var token string
		var err error
		switch expr[i] {
		case '\'':
			end := strings.IndexByte(expr[i+1:], '\'')
			if end < 0 {
				return "", fmt.Errorf("%w: unterminated quoted name", errExpression)
			}
			token, err = b.name(expr[i+1 : i+1+end])
			i += end + 1
		case '$', '?':
			if arg == len(args) {
				return "", fmt.Errorf("%w: missing argument %d", errExpression, arg)
			}
			if expr[i] == '?' {
				token, err = b.value(args[arg])
			} else {
				token, err = b.nameArgument(args[arg])
			}
			arg++
		case '#', ':':
			return "", fmt.Errorf("%w: use quoted names, $ and ? instead of unbound tokens", errExpression)
		default:
			out.WriteByte(expr[i])
			continue
		}
		if err != nil {
			return "", err
		}
		out.WriteString(token)
	}
	if arg != len(args) {
		return "", fmt.Errorf("%w: got %d unused arguments", errExpression, len(args)-arg)
	}
	return out.String(), nil
}

func (b *expressionBuilder) nameArgument(value any) (string, error) {
	switch v := value.(type) {
	case encoding.TextMarshaler:
		text, err := v.MarshalText()
		if err != nil {
			return "", err
		}
		return b.name(string(text))
	case string:
		return b.name(v)
	case int:
		return strconv.Itoa(v), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	default:
		return "", fmt.Errorf("%w: $ requires string, int, int64 or TextMarshaler, got %T", errExpression, value)
	}
}

// path aliases every component, including reserved words in nested documents.
func (b *expressionBuilder) path(path string) (string, error) {
	var out strings.Builder
	for i := 0; i < len(path); {
		start := i
		var name string
		if path[i] == '\'' {
			end := strings.IndexByte(path[i+1:], '\'')
			if end < 0 {
				return "", fmt.Errorf("%w: unterminated path", errExpression)
			}
			name = path[i+1 : i+1+end]
			i += end + 2
		} else {
			for i < len(path) && !strings.ContainsRune(".[]", rune(path[i])) {
				i++
			}
			name = path[start:i]
			if strings.ContainsAny(name, " '$?:#()=,\t\n\r") {
				return "", fmt.Errorf("%w: invalid path %q", errExpression, path)
			}
		}
		token, err := b.name(name)
		if err != nil {
			return "", err
		}
		out.WriteString(token)
		for i < len(path) && path[i] == '[' {
			start = i
			i++
			digits := i
			for i < len(path) && path[i] >= '0' && path[i] <= '9' {
				i++
			}
			if i == digits || i == len(path) || path[i] != ']' {
				return "", fmt.Errorf("%w: invalid list index", errExpression)
			}
			i++
			out.WriteString(path[start:i])
		}
		if i == len(path) {
			return out.String(), nil
		}
		if path[i] != '.' || i+1 == len(path) {
			return "", fmt.Errorf("%w: invalid path %q", errExpression, path)
		}
		out.WriteByte('.')
		i++
	}
	return "", fmt.Errorf("%w: empty path", errExpression)
}

func (r *Repository) condition(expr string, args ...any) (string, map[string]string, map[string]types.AttributeValue, error) {
	b := expressionBuilder{repo: r, prefix: "c"}
	expr, err := b.substitute(expr, args)
	if err != nil {
		return "", nil, nil, err
	}
	trim := strings.TrimSpace(expr)
	if trim[0] != '(' || trim[len(trim)-1] != ')' {
		expr = "(" + expr + ")"
	}
	return expr, b.names, b.values, nil
}
