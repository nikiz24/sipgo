package sip

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type activeWriteProbe struct {
	net.Conn
	started   chan struct{}
	active    atomic.Bool
	deadlines atomic.Int32
	rewrites  atomic.Int32
	writes    atomic.Int32
}

func (c *activeWriteProbe) SetWriteDeadline(deadline time.Time) error {
	c.deadlines.Add(1)
	if c.active.Load() {
		c.rewrites.Add(1)
	}
	return c.Conn.SetWriteDeadline(deadline)
}

func (c *activeWriteProbe) Write(data []byte) (int, error) {
	if c.writes.Add(1) == 1 {
		c.active.Store(true)
		defer c.active.Store(false)
		close(c.started)
	}
	return c.Conn.Write(data)
}

func TestTCPSharedWriteDeadline(t *testing.T) {
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close() })
	t.Cleanup(func() { _ = peer.Close() })

	probe := &activeWriteProbe{Conn: local, started: make(chan struct{})}
	conn := (&TransportTCP{WriteTimeout: 200 * time.Millisecond}).newConnection(probe, 1)

	first := make(chan error, 1)
	go func() { first <- conn.WriteMsg(NewResponse(200, "OK")) }()
	select {
	case <-probe.started:
	case <-time.After(time.Second):
		t.Fatal("first write did not start")
	}

	// Start another writer only after the first has reached the blocked socket.
	_ = conn.WriteMsg(NewResponse(486, "Busy Here"))
	select {
	case err := <-first:
		requireDeadlineExceeded(t, err)
	case <-time.After(time.Second):
		t.Fatal("active write did not finish")
	}
	if got := probe.rewrites.Load(); got != 0 {
		t.Fatalf("a later writer replaced an active socket deadline %d time(s)", got)
	}
}

func TestTransportDirectRequestCancelWhileQueued(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	layer := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	probe := &activeWriteProbe{Conn: local, started: make(chan struct{})}
	conn := layer.tcp.newConnection(probe, 1)

	req := NewRequest(ACK, Uri{Host: "127.0.0.1", Port: 5060})
	req.SetTransport("TCP")
	req.AppendHeader(&ViaHeader{ProtocolName: "SIP", ProtocolVersion: "2.0", Transport: "TCP", Host: "127.0.0.1", Port: 5061})
	layer.tcp.pool.Add(req.Destination(), conn)
	first := make(chan error, 1)
	go func() { first <- conn.WriteMsg(NewResponse(200, "OK")) }()
	select {
	case <-probe.started:
	case <-time.After(time.Second):
		t.Fatal("first write did not start")
	}

	bound := make(chan struct{})
	trace := RequestWriteTrace{OnConnectionBound: func(uint64, string, string) { close(bound) }}
	ctx, cancel := context.WithCancel(WithRequestWriteTrace(context.Background(), &trace))
	defer cancel()
	second := make(chan error, 1)
	go func() { second <- layer.WriteRequestContext(ctx, req) }()
	select {
	case <-bound:
	case <-time.After(time.Second):
		t.Fatal("direct request did not borrow the pooled connection")
	}
	cancel()
	select {
	case err := <-second:
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, ErrRequestNotWritten)
		require.Equal(t, "write_queue", trace.Stage)
		require.Zero(t, trace.BytesWritten)
	case <-time.After(time.Second):
		t.Fatal("direct request remained queued after cancellation")
	}
	require.EqualValues(t, 1, probe.writes.Load())
	require.Zero(t, probe.rewrites.Load())
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(time.Second)))
	var buffer [256]byte
	_, err := peer.Read(buffer[:])
	require.NoError(t, err)
	require.NoError(t, <-first)
}

func TestTCPZeroByteWriteTimeoutAbortsUnknownConnection(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	conn := (&TransportTCP{}).newConnection(local, 1)

	if err := local.SetWriteDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	n, err := conn.Write([]byte("\r\n"))
	if n != 0 {
		t.Fatalf("first write wrote %d bytes, want zero", n)
	}
	requireDeadlineExceeded(t, err)
	if _, err := conn.Write([]byte("\r\n")); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("write after zero-byte timeout: %v, want closed connection", err)
	}
}

func TestTCPZeroByteWriteTimeoutKeepsPlainConnection(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer listener.Close()
	local, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	require.NoError(t, err)
	defer local.Close()
	peer, err := listener.AcceptTCP()
	require.NoError(t, err)
	defer peer.Close()

	conn := (&TransportTCP{}).newConnection(local, 1)
	pool := newConnectionPool()
	addr := conn.RemoteAddr().String()
	pool.Add(addr, conn)

	require.NoError(t, local.SetWriteDeadline(time.Now().Add(-time.Second)))
	n, err := conn.Write([]byte("first"))
	require.Zero(t, n)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)

	reused := pool.Get(addr)
	require.Same(t, conn, reused)
	defer reused.TryClose()
	require.NoError(t, local.SetWriteDeadline(time.Now().Add(time.Second)))
	_, err = conn.Write([]byte("second"))
	require.NoError(t, err)
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(time.Second)))
	var received [6]byte
	_, err = io.ReadFull(peer, received[:])
	require.NoError(t, err)
	require.Equal(t, "second", string(received[:]))
}

func TestTCPWriteMsgNilReturnsError(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	go io.Copy(io.Discard, peer)

	conn := (&TransportTCP{WriteTimeout: time.Second}).newConnection(local, 1)
	require.EqualError(t, conn.WriteMsg(nil), "wrote 0 bytes")
}

func TestTCPExpiredWriteDoesNotTouchSocket(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	go io.Copy(io.Discard, peer)

	probe := &activeWriteProbe{Conn: local, started: make(chan struct{})}
	conn := (&TransportTCP{WriteTimeout: time.Second}).newConnection(probe, 1)
	n, err := conn.writeSocket([]byte("expired"), time.Now().Add(-time.Second))
	require.Zero(t, n)
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
	require.Zero(t, probe.deadlines.Load())
	require.Zero(t, probe.writes.Load())

	n, err = conn.Write([]byte("next"))
	require.NoError(t, err)
	require.Equal(t, len("next"), n)
}

// Embedding should preserve the write abort state consulted by the pool.
type wrappedTCPConnection struct {
	*TCPConnection
}

func TestTCPPartialWriteAbortsConnection(t *testing.T) {
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close() })
	t.Cleanup(func() { _ = peer.Close() })
	conn := (&TransportTCP{}).newConnection(local, 3)
	pool := newConnectionPool()
	addr := conn.RemoteAddr().String()
	wrapped := &wrappedTCPConnection{conn}
	pool.Add(addr, wrapped)

	first := make(chan error, 1)
	go func() { first <- conn.WriteMsg(NewResponse(200, "OK")) }()
	if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	// Force a timeout only after the peer has received an incomplete message.
	prefix := make([]byte, len("SIP/2.0 "))
	if _, err := io.ReadFull(peer, prefix); err != nil || string(prefix) != "SIP/2.0 " {
		t.Fatalf("partial response: prefix=%q, err=%v", prefix, err)
	}
	if err := local.SetWriteDeadline(time.Now()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-first:
		requireDeadlineExceeded(t, err)
	case <-time.After(time.Second):
		t.Fatal("partial write did not time out")
	}
	if old := pool.Get(addr); old != nil {
		_, _ = old.TryClose()
		t.Error("pool returned connection with an incomplete SIP response")
	}
	// Give a non-aborted socket time to attempt the next write.
	if err := local.SetWriteDeadline(time.Now().Add(time.Second)); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal(err)
	}

	next := make(chan error, 1)
	go func() { next <- conn.WriteMsg(NewResponse(486, "Busy Here")) }()
	var extra [1]byte
	if n, err := peer.Read(extra[:]); n != 0 || !errors.Is(err, io.EOF) {
		t.Errorf("peer received %d extra byte(s), err=%v, want EOF after the partial response", n, err)
	}
	select {
	case err := <-next:
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("write after incomplete SIP response: %v, want closed connection", err)
		}
	case <-time.After(time.Second):
		t.Fatal("later write did not return")
	}
	if err := pool.CloseAndDelete(wrapped, addr); err != nil {
		t.Fatal(err)
	}
	if ref, err := conn.TryClose(); ref != 0 || err != nil || conn.Ref(0) != 0 {
		t.Errorf("releasing the aborted connection after pool cleanup: ref=%d, remaining=%d, err=%v", ref, conn.Ref(0), err)
	}
}

func TestTCPCloseInterruptsBlockedWrite(t *testing.T) {
	local, peer := net.Pipe()
	t.Cleanup(func() { _ = local.Close() })
	t.Cleanup(func() { _ = peer.Close() })

	probe := &activeWriteProbe{Conn: local, started: make(chan struct{})}
	conn := (&TransportTCP{}).newConnection(probe, 1)
	wrote := make(chan error, 1)
	go func() { wrote <- conn.WriteMsg(NewResponse(200, "OK")) }()
	select {
	case <-probe.started:
	case <-time.After(time.Second):
		t.Fatal("write did not reach the socket")
	}

	closed := make(chan error, 1)
	go func() { closed <- conn.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close blocked behind a write with no timeout")
	}
	select {
	case err := <-wrote:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("blocked write returned %v, want closed pipe", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not interrupt the write")
	}
}
