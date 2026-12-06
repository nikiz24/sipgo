package sip

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func waitForTCPQueue(t *testing.T, gate *tcpPriorityWriteGate, high bool, length int) {
	t.Helper()
	require.Eventually(t, func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		if high {
			return gate.high.Len() == length
		}
		return gate.normal.Len() == length
	}, 2*time.Second, time.Millisecond)
}

func TestTCPPriorityWriteGateFairness(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var gate tcpPriorityWriteGate
	require.NoError(t, gate.acquire(ctx, false, time.Time{}))
	results := make(chan int, 11)
	for i := range 11 {
		high := i >= 2
		go func(i int) {
			if err := gate.acquire(ctx, high, time.Time{}); err != nil {
				return
			}
			results <- i
			gate.release()
		}(i)
		length := i + 1
		if high {
			length -= 2
		}
		waitForTCPQueue(t, &gate, high, length)
	}
	gate.release()
	for _, want := range []int{2, 3, 4, 5, 6, 7, 8, 9, 0, 10, 1} {
		select {
		case got := <-results:
			require.Equal(t, want, got)
		case <-ctx.Done():
			t.Fatal("queued writer never ran")
		}
	}
}

func TestTCPPriorityWriteGateBoundsAndCancellation(t *testing.T) {
	var gate tcpPriorityWriteGate
	require.NoError(t, gate.acquire(context.Background(), false, time.Time{}))
	defer gate.release()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var waiters sync.WaitGroup
	for _, group := range []struct {
		high  bool
		limit int
	}{{false, 64}, {true, 256}} {
		for range group.limit {
			waiters.Add(1)
			go func() {
				defer waiters.Done()
				if err := gate.acquire(ctx, group.high, time.Time{}); !errors.Is(err, context.Canceled) {
					t.Errorf("canceled waiter: %v", err)
					if err == nil {
						gate.release()
					}
				}
			}()
		}
		waitForTCPQueue(t, &gate, group.high, group.limit)
		require.ErrorIs(t, gate.acquire(ctx, group.high, time.Time{}), ErrWriteQueueFull)
	}
	cancel()
	waiters.Wait()
	waitForTCPQueue(t, &gate, false, 0)
	waitForTCPQueue(t, &gate, true, 0)
}

func TestTCPPriorityWriteQueueExpiresWithoutWritingAndACKPassesINVITE(t *testing.T) {
	local, remote := net.Pipe()
	defer local.Close()
	defer remote.Close()
	conn := &TCPConnection{Conn: local, priorityWriteMu: &tcpPriorityWriteGate{}, writeTimeout: time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	gate := conn.priorityWriteMu
	require.NoError(t, gate.acquire(ctx, false, time.Time{}))
	expired := &RequestWriteTrace{QueueTimeout: 15 * time.Millisecond}
	err := conn.WriteMsgContext(WithRequestWriteTrace(ctx, expired), NewRequest(INVITE, Uri{Host: "example.test"}))
	require.ErrorIs(t, err, ErrWriteQueueTimeout)
	require.ErrorIs(t, err, ErrRequestNotWritten)
	require.Zero(t, expired.BytesWritten)
	require.False(t, conn.isWriteAborted())
	waitForTCPQueue(t, gate, false, 0)

	invite, ack := NewRequest(INVITE, Uri{Host: "example.test"}), NewRequest(ACK, Uri{Host: "example.test"})
	ack.AppendHeader(&CSeqHeader{SeqNo: 1, MethodName: ACK})
	results := make(chan error, 2)
	go func() { results <- conn.WriteMsgContext(ctx, invite) }()
	waitForTCPQueue(t, gate, false, 1)
	go func() { results <- conn.WriteMsgContext(ctx, ack) }()
	waitForTCPQueue(t, gate, true, 1)
	gate.release()
	require.NoError(t, remote.SetReadDeadline(time.Now().Add(time.Second)))
	for _, msg := range []*Request{ack, invite} {
		buf := make([]byte, len(msg.String()))
		_, err := io.ReadFull(remote, buf)
		require.NoError(t, err)
		require.Equal(t, msg.String(), string(buf))
		require.NoError(t, <-results)
	}
}
