// Command basic is a small demo of the qms client. It pushes a few messages,
// pops them back, and then subscribes until Ctrl-C.
//
//	QMS_URL=http://localhost:8000 QMS_API_KEY=... go run ./examples/basic
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	"github.com/New-kafka/go-client/qms"
)

func main() {
	baseURL := os.Getenv("QMS_URL")
	if baseURL == "" {
		baseURL = "http://localhost:8000"
	}
	var opts []qms.Option
	if key := os.Getenv("QMS_API_KEY"); key != "" {
		opts = append(opts, qms.WithAPIKey(key))
	}
	client := qms.New(baseURL, opts...)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	const queue = "demo-queue"
	for i := 0; i < 3; i++ {
		msg := []byte(fmt.Sprintf("message %d", i))
		if err := client.Push(ctx, queue, msg); err != nil {
			log.Fatalf("push: %v", err)
		}
		fmt.Printf("pushed %q\n", msg)
	}

	// One direct pop, to show the (key, value, ok, err) shape.
	key, value, ok, err := client.Pop(ctx)
	switch {
	case err != nil:
		var qerr *qms.Error
		if errors.As(err, &qerr) {
			log.Fatalf("pop: server returned %d: %s", qerr.StatusCode, qerr.Message)
		}
		log.Fatalf("pop: %v", err)
	case !ok:
		fmt.Println("queue is empty")
	default:
		fmt.Printf("popped key=%s value=%q\n", key, value)
	}

	fmt.Println("subscribing, press Ctrl-C to stop")
	err = client.Subscribe(ctx, func(key string, value []byte) error {
		fmt.Printf("received key=%s value=%q\n", key, value)
		return nil
	}, 500*time.Millisecond)
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}
}
