# go-client

Go client library for the QMS queue service. Standard library only.

```bash
go get github.com/New-kafka/go-client/qms
```

Requires Go 1.21 or newer.

## Usage

```go
import "github.com/New-kafka/go-client/qms"

c := qms.New("http://localhost:8000",
    qms.WithAPIKey(os.Getenv("QMS_API_KEY")), // sent as X-API-Key when non-empty
    qms.WithTimeout(5*time.Second),           // default 5s
)
ctx := context.Background()

err := c.Push(ctx, "orders", []byte("raw bytes"))

n, err := c.PushBatch(ctx, "orders", [][]byte{[]byte("a"), []byte("b")})

key, value, ok, err := c.Pop(ctx) // ok == false when the queue is empty

// Blocks until ctx is cancelled, then returns nil.
err = c.Subscribe(ctx, func(key string, value []byte) error {
    fmt.Println(key, string(value))
    return nil
}, 500*time.Millisecond)
```

A runnable demo is in `examples/basic` (`QMS_URL=... go run ./examples/basic`).

## API

| Function | Returns |
|---|---|
| `New(baseURL string, opts ...Option) *Client` | client |
| `WithAPIKey(key string)` | option: sets `X-API-Key` |
| `WithHTTPClient(h *http.Client)` | option: replaces the default `http.Client` (its own `Timeout` applies, so `WithTimeout` is ignored) |
| `WithTimeout(d time.Duration)` | option: timeout of the default `http.Client` |
| `Push(ctx, key, value []byte) error` | `nil` on success |
| `PushBatch(ctx, key, values [][]byte) (int, error)` | number of messages stored |
| `Pop(ctx) (key string, value []byte, ok bool, err error)` | `ok=false, err=nil` when the queue is empty (HTTP 204) |
| `Subscribe(ctx, handler, pollInterval) error` | blocks until `ctx` is done, then returns `nil` |

Values are raw bytes. They are base64-encoded on push and decoded on pop.

## Error semantics

- Any non-2xx response (other than 204 on pop) returns `*qms.Error`:

  ```go
  var qerr *qms.Error
  if errors.As(err, &qerr) {
      // qerr.StatusCode, qerr.Message
  }
  ```

  `Message` is the server's `error` field, or the raw body when there is none.
- Network errors, timeouts and context cancellation are returned as plain wrapped errors.
- The client does **not** retry. Callers decide whether to retry.
- Every method takes a `context.Context`, so cancellation and deadlines apply to the request.

### Subscribe

- Pop errors and empty polls are handled inside the loop. Pop errors are logged, and the loop waits `pollInterval` and tries again.
- A handler error is logged and the loop continues. **The message was already removed by Pop, so it is not redelivered.**
- Subscribe returns a non-nil error only for a nil handler.

## Tests

```bash
cd go-client
go vet ./...
go test ./...
```

Tests use `net/http/httptest`, so they need no server.
