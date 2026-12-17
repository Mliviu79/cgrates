//go:build integration

package holder

import (
	"context"
	"testing"
)

// running is p with its outcomes' group commits running until the test ends.
func running(t *testing.T, p *NATSPublisher) *NATSPublisher {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.RunOutcomes(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return p
}
