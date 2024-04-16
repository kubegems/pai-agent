package tunnel

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

func TestRetry(t *testing.T) {
	ctx := context.Background()

	// Test case 1: Function always fails
	fn1 := func(ctx context.Context) error {
		return nil
	}
	err1 := Retry(ctx, fn1)
	if err1 != nil {
		t.Error("Expected nil, but got an error")
	}

	// Test case 2: Function eventually succeeds
	var counter int
	fn2 := func(ctx context.Context) error {
		counter++
		slog.Info("Retrying", "counter", counter)
		if counter == 3 || counter == 8 {
			time.Sleep(15 * time.Second)
		}
		if counter > 10 {
			return nil
		}
		return errors.New("failed")
	}
	err2 := Retry(ctx, fn2)
	if err2 != nil {
		t.Errorf("Expected nil error, but got %v", err2)
	}
}
