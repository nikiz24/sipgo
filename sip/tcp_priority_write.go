package sip

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

// These errors guarantee that the caller never acquired the TCP writer.
var (
	ErrWriteQueueFull    = errors.New("TCP write queue full")
	ErrWriteQueueTimeout = errors.New("TCP write queue timeout")
)

const (
	tcpNormalWriteLimit = 64
	tcpHighWriteLimit   = 256
	tcpHighWriteBurst   = 8
)

// tcpPriorityWriteGate hands a single socket writer to FIFO waiters. A
// control message can pass queued INVITEs, but never interrupts a write.
type tcpPriorityWriteGate struct {
	mu           sync.Mutex
	held         bool
	highStreak   int
	high, normal list.List
}

type tcpWriteWaiter struct {
	ready chan struct{}
	node  *list.Element // Cleared when ownership is handed off.
}

func (g *tcpPriorityWriteGate) acquire(ctx context.Context, high bool, deadline time.Time) error {
	g.mu.Lock()
	if err := ctx.Err(); err != nil {
		g.mu.Unlock()
		return err
	}
	if !g.held {
		g.held = true
		g.mu.Unlock()
		return nil
	}
	queue, limit := &g.normal, tcpNormalWriteLimit
	if high {
		queue, limit = &g.high, tcpHighWriteLimit
	}
	if queue.Len() >= limit {
		g.mu.Unlock()
		return ErrWriteQueueFull
	}
	w := &tcpWriteWaiter{ready: make(chan struct{})}
	w.node = queue.PushBack(w)
	g.mu.Unlock()

	var timeout <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		timeout = timer.C
	}
	var err error
	select {
	case <-w.ready:
		err = ctx.Err()
		if err == nil && !deadline.IsZero() && !time.Now().Before(deadline) {
			err = ErrWriteQueueTimeout
		}
	case <-ctx.Done():
		err = ctx.Err()
	case <-timeout:
		err = ErrWriteQueueTimeout
	}
	if err == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if w.node == nil {
		g.releaseLocked()
	} else {
		queue.Remove(w.node)
	}
	return err
}

func (g *tcpPriorityWriteGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.releaseLocked()
}

func (g *tcpPriorityWriteGate) releaseLocked() {
	next := g.normal.Front()
	if g.high.Len() > 0 && (next == nil || g.highStreak < tcpHighWriteBurst) {
		if next != nil {
			g.highStreak++
		} else {
			g.highStreak = 0
		}
		next = g.high.Front()
		g.high.Remove(next)
	} else {
		g.highStreak = 0
		if next == nil {
			g.held = false
			return
		}
		g.normal.Remove(next)
	}
	w := next.Value.(*tcpWriteWaiter)
	w.node = nil
	close(w.ready)
}
