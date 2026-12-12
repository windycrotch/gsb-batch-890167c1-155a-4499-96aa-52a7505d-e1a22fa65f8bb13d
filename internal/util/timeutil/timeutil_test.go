package timeutil

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestSleep(t *testing.T) {
	assert.True(t, Sleep(context.TODO(), time.Millisecond))

	ctx, cancel := context.WithCancel(context.TODO())
	cancel()
	assert.False(t, Sleep(ctx, time.Hour))
}

func TestConflictWait(t *testing.T) {
	for range 100 {
		wait := ConflictWait()
		// The send-chain budget caps every conflict backoff at 50ms.
		assert.GreaterOrEqual(t, wait, 10*time.Millisecond)
		assert.LessOrEqual(t, wait, 50*time.Millisecond)
	}
}
