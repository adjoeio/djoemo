package benchmarks

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	v1 "github.com/adjoeio/djoemo"
	v2 "github.com/adjoeio/djoemo/v2"
	a2 "github.com/aws/aws-sdk-go-v2/aws"
	d2 "github.com/aws/aws-sdk-go-v2/service/dynamodb"
	a1 "github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/defaults"
	"github.com/aws/aws-sdk-go/aws/request"
	"github.com/aws/aws-sdk-go/aws/session"
	d1 "github.com/aws/aws-sdk-go/service/dynamodb"
	jsoniter "github.com/json-iterator/go"
)

// wire is single-consumer. Capture is for untimed preflight; timed requests
// still serialize, sign, and drain their bodies without retaining a copy.
type wire struct {
	client   *d2.Client
	op       string
	response []byte
	capture  bool
	request  []byte
	calls    int
}

func (w *wire) RoundTrip(r *http.Request) (response *http.Response, err error) {
	defer func() {
		if closeErr := r.Body.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
			response = nil
		}
	}()
	w.calls++
	if err := r.Context().Err(); err != nil {
		return nil, err
	}
	switch w.op {
	case "GetItem", "PutItem", "Scan":
	default:
		return nil, fmt.Errorf("unsupported benchmark operation %q", w.op)
	}
	authorization := r.Header.Get("Authorization")
	if r.Method != http.MethodPost || r.URL.Scheme != "https" ||
		r.URL.Host != "dynamodb.us-east-1.amazonaws.com" ||
		r.Header.Get("X-Amz-Target") != "DynamoDB_20120810."+w.op ||
		!strings.HasPrefix(authorization, "AWS4-HMAC-SHA256 Credential=benchmark/") ||
		!strings.Contains(authorization, "/us-east-1/dynamodb/aws4_request,") ||
		!strings.Contains(authorization, "Signature=") || r.Header.Get("X-Amz-Date") == "" {
		return nil, fmt.Errorf("unexpected or unsigned benchmark request: %s %s", r.URL, r.Header.Get("X-Amz-Target"))
	}
	if w.capture {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		w.request = body
	} else if _, err := io.Copy(io.Discard, r.Body); err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        http.Header{"Content-Type": {"application/x-amz-json-1.0"}, "X-Amzn-Requestid": {"benchmark"}},
		Body:          io.NopCloser(bytes.NewReader(w.response)),
		ContentLength: int64(len(w.response)),
		Request:       r,
	}, nil
}

// Match the production jsoniter policy: ConfigDefault, DataFilled, EOF accepted,
// and AWS serialization failures carrying the response status and request ID.
func jsonIterUnmarshal(r *request.Request) {
	defer func() {
		if err := r.HTTPResponse.Body.Close(); err != nil {
			r.Error = errors.Join(r.Error, err)
		}
	}()
	if !r.DataFilled() {
		return
	}
	if err := jsoniter.ConfigDefault.NewDecoder(r.HTTPResponse.Body).Decode(r.Data); err != nil && err != io.EOF {
		r.Error = awserr.NewRequestFailure(
			awserr.New(request.ErrCodeSerialization, "failed decoding JSON RPC response", err),
			r.HTTPResponse.StatusCode,
			r.RequestID,
		)
	}
}

func newClients(tb testing.TB) (v1.RepositoryInterface, *v2.Repository, *wire) {
	tb.Helper()
	w := &wire{op: "PutItem", response: []byte(`{}`), capture: true}
	httpClient := &http.Client{Transport: w, Timeout: 5 * time.Second}

	// Construct the session directly so no environment, profile, shared files,
	// credential chain, metadata service, or CSM configuration is loaded.
	cfg := defaults.Config()
	cfg.Region = a1.String("us-east-1")
	cfg.Endpoint = a1.String("https://dynamodb.us-east-1.amazonaws.com")
	cfg.HTTPClient = httpClient
	cfg.MaxRetries = a1.Int(0)
	cfg.Credentials = credentials.NewStaticCredentials("benchmark", "benchmark-secret", "")
	legacy := d1.New(&session.Session{Config: cfg, Handlers: defaults.Handlers()})
	if !legacy.Handlers.Unmarshal.Swap("awssdk.jsonrpc.Unmarshal", request.NamedHandler{
		Name: "awssdk.jsonrpc.Unmarshal", Fn: jsonIterUnmarshal,
	}) {
		tb.Fatal("AWS SDK v1 JSON RPC unmarshal handler was not found")
	}

	w.client = newV2Client(w)
	return v1.NewRepository(legacy), v2.NewRepository(w.client), w
}

func newV2Client(w *wire) *d2.Client {
	return d2.New(d2.Options{
		Region:           "us-east-1",
		BaseEndpoint:     a2.String("https://dynamodb.us-east-1.amazonaws.com"),
		HTTPClient:       &http.Client{Transport: w, Timeout: 5 * time.Second},
		RetryMaxAttempts: 1,
		Credentials: a2.CredentialsProviderFunc(func(context.Context) (a2.Credentials, error) {
			return a2.Credentials{AccessKeyID: "benchmark", SecretAccessKey: "benchmark-secret"}, nil
		}),
	})
}
