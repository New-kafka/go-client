// Package qms is a client for the QMS queue service (the Zookeeper public API).
//
// Values are raw bytes. They are base64-encoded on the wire and decoded by Pop.
// Every method takes a context.Context; cancel it to abort the request.
package qms

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

const (
	defaultTimeout       = 5 * time.Second
	defaultPollInterval  = 100 * time.Millisecond
	maxErrorMessageBytes = 512
)

// Error is returned when the server answers with an unexpected HTTP status.
// Use errors.As to inspect it.
type Error struct {
	StatusCode int    // HTTP status code
	Message    string // the server's "error" field, or the raw response body
}

func (e *Error) Error() string {
	return fmt.Sprintf("qms: HTTP %d: %s", e.StatusCode, e.Message)
}

// Option configures a Client.
type Option func(*Client)

// WithAPIKey sends key in the X-API-Key header on every request.
func WithAPIKey(key string) Option {
	return func(c *Client) { c.apiKey = key }
}

// WithHTTPClient replaces the default http.Client. Its own Timeout is used,
// so WithTimeout has no effect when this option is also given.
func WithHTTPClient(h *http.Client) Option {
	return func(c *Client) { c.httpClient = h }
}

// WithTimeout sets the request timeout of the default http.Client (default 5s).
func WithTimeout(d time.Duration) Option {
	return func(c *Client) { c.timeout = d }
}

// Client talks to one QMS server. It is safe for concurrent use.
type Client struct {
	baseURL    string
	apiKey     string
	timeout    time.Duration
	httpClient *http.Client
}

// New returns a Client for the server at baseURL, e.g. "http://localhost:8000".
func New(baseURL string, opts ...Option) *Client {
	c := &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		timeout: defaultTimeout,
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.httpClient == nil {
		c.httpClient = &http.Client{Timeout: c.timeout}
	}
	return c
}

type pushRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type pushBatchRequest struct {
	Key    string   `json:"key"`
	Values []string `json:"values"`
}

type pushBatchResponse struct {
	Count int `json:"count"`
}

type popResponse struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// Push appends one message to the queue named key.
func (c *Client) Push(ctx context.Context, key string, value []byte) error {
	req := pushRequest{Key: key, Value: base64.StdEncoding.EncodeToString(value)}
	status, body, err := c.post(ctx, "/push", req)
	if err != nil {
		return err
	}
	if !success(status) {
		return newError(status, body)
	}
	return nil
}

// PushBatch appends several messages to the queue named key in one request.
// It returns the number of messages the server stored.
func (c *Client) PushBatch(ctx context.Context, key string, values [][]byte) (int, error) {
	req := pushBatchRequest{Key: key, Values: make([]string, len(values))}
	for i, v := range values {
		req.Values[i] = base64.StdEncoding.EncodeToString(v)
	}
	status, body, err := c.post(ctx, "/push_batch", req)
	if err != nil {
		return 0, err
	}
	if !success(status) {
		return 0, newError(status, body)
	}
	var resp pushBatchResponse
	if uerr := json.Unmarshal(body, &resp); uerr != nil {
		return 0, fmt.Errorf("qms: decode push_batch response: %w", uerr)
	}
	return resp.Count, nil
}

// Pop removes one message from the queue.
//
// ok is false and err is nil when the queue is empty (HTTP 204).
// Otherwise ok is true and key and value hold the message.
func (c *Client) Pop(ctx context.Context) (key string, value []byte, ok bool, err error) {
	status, body, err := c.post(ctx, "/pop", nil)
	if err != nil {
		return "", nil, false, err
	}
	if status == http.StatusNoContent {
		return "", nil, false, nil
	}
	if !success(status) {
		return "", nil, false, newError(status, body)
	}
	var resp popResponse
	if uerr := json.Unmarshal(body, &resp); uerr != nil {
		return "", nil, false, fmt.Errorf("qms: decode pop response: %w", uerr)
	}
	value, derr := base64.StdEncoding.DecodeString(resp.Value)
	if derr != nil {
		return "", nil, false, fmt.Errorf("qms: decode pop value: %w", derr)
	}
	return resp.Key, value, true, nil
}

// Subscribe pops messages and passes each one to handler, until ctx is cancelled.
// It then returns nil. Subscribe blocks, so run it in its own goroutine if needed.
//
// When the queue is empty, or a Pop fails, Subscribe waits pollInterval and tries again
// (a non-positive pollInterval means 100ms). Pop errors are logged.
//
// If handler returns an error, the error is logged and the loop continues. The message
// was already removed by Pop, so it is not redelivered.
func (c *Client) Subscribe(ctx context.Context, handler func(key string, value []byte) error, pollInterval time.Duration) error {
	if handler == nil {
		return errors.New("qms: Subscribe: nil handler")
	}
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		key, value, ok, err := c.Pop(ctx)
		wait := false
		switch {
		case err != nil:
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("qms: pop failed, retrying in %v: %v", pollInterval, err)
			wait = true
		case !ok:
			wait = true
		default:
			if herr := handler(key, value); herr != nil {
				log.Printf("qms: handler failed for key %q, message dropped: %v", key, herr)
			}
		}
		if wait {
			timer := time.NewTimer(pollInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
	}
}

// post sends a JSON POST (payload may be nil for no body) and returns the status
// code and the full response body. Connection errors are wrapped with the path.
func (c *Client) post(ctx context.Context, path string, payload any) (status int, body []byte, err error) {
	var reader io.Reader
	if payload != nil {
		data, merr := json.Marshal(payload)
		if merr != nil {
			return 0, nil, fmt.Errorf("qms: encode %s request: %w", path, merr)
		}
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, reader)
	if err != nil {
		return 0, nil, fmt.Errorf("qms: build %s request: %w", path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("qms: %s: %w", path, err)
	}
	defer func() {
		if cerr := resp.Body.Close(); cerr != nil && err == nil {
			err = fmt.Errorf("qms: close %s response body: %w", path, cerr)
		}
	}()

	body, err = io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, fmt.Errorf("qms: read %s response: %w", path, err)
	}
	return resp.StatusCode, body, nil
}

func success(status int) bool {
	return status >= 200 && status < 300
}

// newError builds an *Error. It uses the JSON "error" field when the body has one,
// and the raw body otherwise.
func newError(status int, body []byte) *Error {
	msg := strings.TrimSpace(string(body))
	var parsed struct {
		Msg string `json:"error"`
	}
	if json.Unmarshal(body, &parsed) == nil && parsed.Msg != "" {
		msg = parsed.Msg
	}
	if len(msg) > maxErrorMessageBytes {
		msg = msg[:maxErrorMessageBytes]
	}
	return &Error{StatusCode: status, Message: msg}
}
