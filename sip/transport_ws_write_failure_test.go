package sip

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/emiago/sipgo/fakes"
	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"
)

type shortFrameSocket struct {
	net.Conn
	shortAt int
	writes  int
}

func (c *shortFrameSocket) Write(b []byte) (int, error) {
	c.writes++
	if c.writes == c.shortAt {
		return len(b) - 1, os.ErrDeadlineExceeded
	}
	return len(b), nil
}

func TestWSShortFrameWriteAbortsConnection(t *testing.T) {
	payload := []byte("test")
	for _, test := range []struct {
		name    string
		shortAt int
		want    int
	}{
		{"header", 1, 0},
		{"payload", 2, len(payload) - 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()

			socket := &shortFrameSocket{Conn: local, shortAt: test.shortAt}
			conn := (&TransportWS{}).newConnection(socket, 3, false)
			n, err := conn.Write(payload)
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, test.want, n)
			msg := &wsMarshalProbe{}
			require.ErrorIs(t, conn.WriteMsg(msg), net.ErrClosed)
			require.False(t, msg.marshaled, "aborted connection serialized a SIP message")
			require.Equal(t, test.shortAt, socket.writes)
			require.NoError(t, conn.Close())
			ref, err := conn.TryClose()
			require.NoError(t, err)
			require.Zero(t, ref)
			require.Zero(t, conn.Ref(0))
		})
	}
}

type wsMarshalProbe struct {
	Message
	marshaled bool
}

func (m *wsMarshalProbe) StringWrite(io.StringWriter) {
	m.marshaled = true
}

func TestWSClientWritePreservesPayload(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	conn := (&TransportWS{}).newConnection(&shortFrameSocket{Conn: local}, 1, true)

	for i := 0; i < 3; i++ {
		payload := []byte("test")
		n, err := conn.Write(payload)
		require.NoError(t, err)
		require.Equal(t, len(payload), n)
		require.Equal(t, "test", string(payload))
	}
}

// waitingContext signals when a writer or dial waiter has entered its select.
type waitingContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *waitingContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestWSFrameTimeoutStartsAfterWriterAcquisition(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	socket := &shortFrameSocket{Conn: local}
	const frameTimeout = 25 * time.Millisecond
	conn := (&TransportWS{WriteTimeout: frameTimeout}).newConnection(socket, 1, false)
	require.NoError(t, conn.writeMu.acquire(context.Background()))

	ctx := &waitingContext{Context: context.Background(), waiting: make(chan struct{})}
	result := make(chan error, 1)
	go func() {
		_, err := conn.writeFrameContext(ctx, ws.OpText, []byte("queued"))
		result <- err
	}()
	<-ctx.waiting
	time.Sleep(2 * frameTimeout)
	conn.writeMu.release()

	require.NoError(t, <-result)
	require.Equal(t, 2, socket.writes, "expected frame header and payload")
}

type writeTraceFunc func(transport string, data []byte)

func (f writeTraceFunc) SIPTraceRead(string, string, string, []byte) {}

func (f writeTraceFunc) SIPTraceWrite(transport, _, _ string, data []byte) {
	f(transport, data)
}

func TestDatagramAndWebSocketWriteTrace(t *testing.T) {
	const child = "SIPGO_TEST_WRITE_TRACE"
	if os.Getenv(child) == "" {
		// Isolate the global tracer from transport readers in other tests.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDatagramAndWebSocketWriteTrace$")
		cmd.Env = append(os.Environ(), child+"=1", "GORACE=atexit_sleep_ms=0")
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		return
	}

	SIPDebug = true
	t.Run("UDP callback can write to the same socket", func(t *testing.T) {
		var data bytes.Buffer
		peer := &net.UDPAddr{Port: 5060}
		conn := &UDPConnection{PacketConn: &fakes.UDPConn{Writers: map[string]io.Writer{peer.String(): &data}}}
		SIPDebugTracer(writeTraceFunc(func(transport string, payload []byte) {
			require.Equal(t, "UDP", transport)
			if string(payload) == "first" {
				_, err := conn.WriteTo([]byte("second"), peer)
				require.NoError(t, err)
			}
		}))
		_, err := conn.WriteTo([]byte("first"), peer)
		require.NoError(t, err)
		require.Equal(t, "firstsecond", data.String())
	})

	t.Run("WS callback observes unmasked submitted bytes", func(t *testing.T) {
		local, peer := net.Pipe()
		defer local.Close()
		defer peer.Close()
		socket := &shortFrameSocket{Conn: local}
		conn := (&TransportWS{}).newConnection(socket, 1, true)
		var traces []string
		SIPDebugTracer(writeTraceFunc(func(transport string, payload []byte) {
			require.Equal(t, "WS", transport)
			traces = append(traces, string(payload))
			if string(payload) == "first" {
				require.Equal(t, 2, socket.writes, "header and payload must be submitted before tracing")
				_, err := conn.Write([]byte("second"))
				require.NoError(t, err)
			}
		}))

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		require.NoError(t, conn.writeMu.acquire(ctx))
		waiter := &waitingContext{Context: ctx, waiting: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			_, err := conn.writeFrameContext(waiter, ws.OpText, []byte("queued"))
			done <- err
		}()
		<-waiter.waiting
		cancel()
		require.ErrorIs(t, <-done, ErrRequestNotWritten)
		conn.writeMu.release()
		require.Empty(t, traces)
		require.Zero(t, socket.writes)

		_, err := conn.Write([]byte("first"))
		require.NoError(t, err)
		socket.shortAt = socket.writes + 2 // Fail after part of the next frame payload.
		n, err := conn.Write([]byte("partial"))
		require.ErrorIs(t, err, ErrRequestWriteUncertain)
		require.Equal(t, len("partia"), n)
		require.Equal(t, []string{"first", "second", "partia"}, traces)
	})
}
