package meter

import (
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/queue"
)

// full is a queue in which this many records wait, and then a fault if there is one.
type full struct {
	Records
	n     int
	fault error
}

func (f full) Unread(context.Context, string, string, string) iter.Seq2[queue.Message, error] {
	return func(yield func(queue.Message, error) bool) {
		for range f.n {
			if !yield(queue.Message{Data: []byte(`{}`)}, nil) {
				return
			}
		}
		if f.fault != nil {
			yield(queue.Message{}, f.fault)
		}
	}
}

// What was used is never reckoned from a part of what waits.
func TestWaiting_AllOrNothing(t *testing.T) {
	_, err := (&Service{Records: full{n: maxBacklog}}).waiting(t.Context())
	require.NoError(t, err)
	_, err = (&Service{Records: full{n: maxBacklog + 1}}).waiting(t.Context())
	require.ErrorIs(t, err, errNotYet)
	gone := errors.New("gone")
	_, err = (&Service{Records: full{n: 2, fault: gone}}).waiting(t.Context())
	require.ErrorIs(t, err, gone)
}
