package qms_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/New-kafka/go-client/qms"
)

type wireMessage struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func enc(b []byte) string {
	return base64.StdEncoding.EncodeToString(b)
}

func writeJSON(t *testing.T, w http.ResponseWriter, status int, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Errorf("encode response: %v", err)
	}
}

func newTestClient(t *testing.T, h http.HandlerFunc, opts ...qms.Option) *qms.Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return qms.New(srv.URL, opts...)
}

func TestPushSendsBase64AndSucceeds(t *testing.T) {
	got := make(chan wireMessage, 1)
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/push" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		var m wireMessage
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			t.Errorf("decode body: %v", err)
		}
		got <- m
		writeJSON(t, w, http.StatusOK, map[string]string{"message": "ok"})
	})

	payload := []byte{0x00, 0xff, 'a'}
	if err := c.Push(context.Background(), "k1", payload); err != nil {
		t.Fatalf("Push: %v", err)
	}
	m := <-got
	if m.Key != "k1" {
		t.Errorf("key = %q, want k1", m.Key)
	}
	raw, err := base64.StdEncoding.DecodeString(m.Value)
	if err != nil {
		t.Fatalf("value is not base64: %v", err)
	}
	if !bytes.Equal(raw, payload) {
		t.Errorf("value = %v, want %v", raw, payload)
	}
}

func TestPushServerErrorIsTyped(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(t, w, http.StatusServiceUnavailable, map[string]string{"error": "no healthy brokers"})
	})

	err := c.Push(context.Background(), "k", []byte("x"))
	var qerr *qms.Error
	if !errors.As(err, &qerr) {
		t.Fatalf("Push error = %v, want *qms.Error", err)
	}
	if qerr.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("StatusCode = %d, want 503", qerr.StatusCode)
	}
	if qerr.Message != "no healthy brokers" {
		t.Errorf("Message = %q, want %q", qerr.Message, "no healthy brokers")
	}
}

func TestPushBatchReturnsCount(t *testing.T) {
	got := make(chan []string, 1)
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/push_batch" {
			t.Errorf("path = %s, want /push_batch", r.URL.Path)
		}
		var body struct {
			Key    string   `json:"key"`
			Values []string `json:"values"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body.Key != "batch" {
			t.Errorf("key = %q, want batch", body.Key)
		}
		got <- body.Values
		writeJSON(t, w, http.StatusOK, map[string]any{"message": "ok", "count": 2})
	})

	n, err := c.PushBatch(context.Background(), "batch", [][]byte{[]byte("a"), []byte("b")})
	if err != nil {
		t.Fatalf("PushBatch: %v", err)
	}
	if n != 2 {
		t.Errorf("count = %d, want 2", n)
	}
	values := <-got
	if len(values) != 2 || values[0] != enc([]byte("a")) || values[1] != enc([]byte("b")) {
		t.Errorf("values on the wire = %v", values)
	}
}

func TestPopReturnsDecodedMessage(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(t, w, http.StatusOK, map[string]string{"message": "ok", "key": "k", "value": enc([]byte("hello"))})
	})

	key, value, ok, err := c.Pop(context.Background())
	if err != nil {
		t.Fatalf("Pop: %v", err)
	}
	if !ok {
		t.Fatal("ok = false, want true")
	}
	if key != "k" || string(value) != "hello" {
		t.Errorf("got key=%q value=%q, want k/hello", key, value)
	}
}

func TestPopEmptyQueueIsNotAnError(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})

	key, value, ok, err := c.Pop(context.Background())
	if err != nil {
		t.Fatalf("Pop: %v", err)
	}
	if ok || key != "" || value != nil {
		t.Errorf("empty queue returned key=%q value=%v ok=%v", key, value, ok)
	}
}

func TestPopServerErrorIsTyped(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(t, w, http.StatusInternalServerError, map[string]string{"error": "boom"})
	})

	_, _, ok, err := c.Pop(context.Background())
	if ok {
		t.Error("ok = true on error")
	}
	var qerr *qms.Error
	if !errors.As(err, &qerr) {
		t.Fatalf("Pop error = %v, want *qms.Error", err)
	}
	if qerr.StatusCode != http.StatusInternalServerError || qerr.Message != "boom" {
		t.Errorf("got %d %q, want 500 boom", qerr.StatusCode, qerr.Message)
	}
}

func TestPlainTextErrorBodyBecomesMessage(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad key\n"))
	})

	err := c.Push(context.Background(), "k", []byte("x"))
	var qerr *qms.Error
	if !errors.As(err, &qerr) {
		t.Fatalf("Push error = %v, want *qms.Error", err)
	}
	if qerr.StatusCode != http.StatusBadRequest || qerr.Message != "bad key" {
		t.Errorf("got %d %q, want 400 %q", qerr.StatusCode, qerr.Message, "bad key")
	}
}

func TestAPIKeyHeader(t *testing.T) {
	seen := make(chan string, 2)
	h := func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Header.Get("X-API-Key")
		w.WriteHeader(http.StatusNoContent)
	}
	ctx := context.Background()

	withKey := newTestClient(t, h, qms.WithAPIKey("secret"))
	if _, _, _, err := withKey.Pop(ctx); err != nil {
		t.Fatalf("Pop with key: %v", err)
	}
	if got := <-seen; got != "secret" {
		t.Errorf("X-API-Key = %q, want secret", got)
	}

	withoutKey := newTestClient(t, h)
	if _, _, _, err := withoutKey.Pop(ctx); err != nil {
		t.Fatalf("Pop without key: %v", err)
	}
	if got := <-seen; got != "" {
		t.Errorf("X-API-Key = %q, want none", got)
	}
}

func TestWithTimeoutAbortsSlowRequest(t *testing.T) {
	c := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}, qms.WithTimeout(20*time.Millisecond))

	if _, _, _, err := c.Pop(context.Background()); err == nil {
		t.Fatal("Pop against slow server returned nil error, want timeout")
	}
}

func TestSubscribeDeliversAndStopsOnCancel(t *testing.T) {
	var mu sync.Mutex
	pops := 0
	c := newTestClient(t, func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		n := pops
		pops++
		mu.Unlock()
		switch n {
		case 0:
			writeJSON(t, w, http.StatusOK, map[string]string{"message": "ok", "key": "k", "value": enc([]byte("a"))})
		case 1:
			writeJSON(t, w, http.StatusOK, map[string]string{"message": "ok", "key": "k", "value": enc([]byte("b"))})
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var got []string
	handler := func(_ string, value []byte) error {
		mu.Lock()
		got = append(got, string(value))
		n := len(got)
		mu.Unlock()
		if string(value) == "a" {
			return errors.New("handler failure is logged, not fatal")
		}
		if n == 2 {
			cancel()
		}
		return nil
	}

	done := make(chan error, 1)
	go func() {
		done <- c.Subscribe(ctx, handler, time.Millisecond)
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Subscribe returned %v after cancel, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Subscribe did not return after context cancel")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("handler saw %v, want [a b]", got)
	}
}

func TestSubscribeRejectsNilHandler(t *testing.T) {
	c := qms.New("http://127.0.0.1:1")
	if err := c.Subscribe(context.Background(), nil, time.Millisecond); err == nil {
		t.Fatal("Subscribe(nil) returned nil error")
	}
}
