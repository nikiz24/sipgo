package sip

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func TestCanceledSharedDialWaiterDoesNotWrite(t *testing.T) {
	p := newConnectionPool()
	started, finish := make(chan struct{}), make(chan struct{})
	defer close(finish)
	ownerResult := make(chan error, 1)
	cause := errors.New("fixture dial failure")
	peer := Addr{IP: net.ParseIP("127.0.0.1"), Port: 5060}
	go func() {
		_, err := p.addSingleflight(context.Background(), peer, Addr{}, true, false, func() (Connection, error) {
			close(started)
			<-finish
			return nil, cause
		})
		ownerResult <- err
	}()
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	var dialed atomic.Bool
	_, err := p.addSingleflight(ctx, peer, Addr{}, true, false, func() (Connection, error) { dialed.Store(true); return nil, cause })
	if !errors.Is(err, context.DeadlineExceeded) || dialed.Load() {
		t.Fatalf("waiter err=%v dialed=%t", err, dialed.Load())
	}
	select {
	case <-ownerResult:
		t.Fatal("waiter canceled dial owner")
	default:
	}
}

func TestTransactionInitialWriteDeadlineWhileQueued(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := &TCPConnection{Conn: a}
	if err := c.writeMu.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	req := NewRequest(INVITE, Uri{Scheme: "sip", Host: "example.org"})
	tx := NewClientTx("queued", req, c, slog.Default())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := tx.InitContext(ctx)
	c.writeMu.release()
	if !errors.Is(err, ErrRequestNotWritten) || !errors.Is(err, context.DeadlineExceeded) || c.isWriteAborted() {
		t.Fatalf("queued=%v aborted=%t", err, c.isWriteAborted())
	}
	sent := make(chan error, 1)
	go func() { _, err := c.Write([]byte("next")); sent <- err }()
	var buf [4]byte
	if _, err := io.ReadFull(b, buf[:]); err != nil || string(buf[:]) != "next" {
		t.Fatalf("data=%q err=%v", buf, err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
}

func TestTransactionPartialStreamWriteIsUncertain(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	c := &TCPConnection{Conn: a}
	tx := NewClientTx("partial", NewRequest(INVITE, Uri{Scheme: "sip", Host: "example.org"}), c, slog.Default())
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	result := make(chan error, 1)
	go func() { result <- tx.InitContext(ctx) }()
	var prefix [4]byte
	if _, err := io.ReadFull(b, prefix[:]); err != nil || !bytes.Equal(prefix[:], []byte("INVI")) {
		t.Fatalf("prefix=%q err=%v", prefix, err)
	}
	cause := errors.New("caller stopped the write")
	cancel(cause)
	select {
	case err := <-result:
		for _, want := range []error{cause, context.Canceled, os.ErrDeadlineExceeded} {
			if !errors.Is(err, want) {
				t.Errorf("partial write error %v does not preserve %v", err, want)
			}
		}
		if !errors.Is(err, ErrRequestWriteUncertain) || errors.Is(err, ErrRequestNotWritten) || !c.isWriteAborted() {
			t.Fatalf("partial=%v retired=%t", err, c.isWriteAborted())
		}
	case <-time.After(time.Second):
		t.Fatal("active socket write ignored cancellation")
	}
}

func TestExpiredTransactionOnWSAndUDP(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := NewRequest(INVITE, Uri{Scheme: "sip", Host: "example.org"})
	req.SetDestination("127.0.0.1:5060")
	for _, c := range []Connection{&WSConnection{}, &UDPConnection{}} {
		tx := NewClientTx("expired", req, c, slog.Default())
		if err := tx.InitContext(ctx); !errors.Is(err, ErrRequestNotWritten) || !errors.Is(err, context.Canceled) {
			t.Fatalf("%T: %v", c, err)
		}
	}
}

func TestReaderReleaseAfterTCPPoolShutdown(t *testing.T) {
	local, peer := net.Pipe()
	defer peer.Close()
	c := &TCPConnection{Conn: local, refcount: 2}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if tryBorrowConnection(c) {
		t.Fatal("borrowed closed stream")
	}
	if n, err := c.TryClose(); n != 0 || err != nil || c.Ref(0) != 0 {
		t.Fatalf("reader release after hard close: ref=%d err=%v", n, err)
	}
}
