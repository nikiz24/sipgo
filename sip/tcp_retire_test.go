package sip

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetiredTCPClosesAfterFinalReferenceAndKeepsReplacement(t *testing.T) {
	pool := newConnectionPool()
	tcp := &TransportTCP{pool: pool}
	oldSocket, peer := net.Pipe()
	defer peer.Close()
	// Outbound sockets in the pool retain a reader and the idle reference.
	old := tcp.newConnection(oldSocket, 1+TransportIdleConnection)
	old.owner = tcp
	const addr = "127.0.0.1:5060"
	pool.Add(addr, old)
	defer pool.Clear()
	require.True(t, old.PinTCPDialog())
	require.False(t, pool.RetireTCP(addr, old.connID+1))
	require.True(t, pool.RetireTCP(addr, old.connID))
	require.Nil(t, pool.Get(addr))
	old.mu.RLock()
	timerScheduled := old.idleClose != nil
	old.mu.RUnlock()
	require.False(t, timerScheduled)

	replacementSocket, replacementPeer := net.Pipe()
	defer replacementPeer.Close()
	replacement := tcp.newConnection(replacementSocket, 1+TransportIdleConnection)
	replacement.owner = tcp
	pool.Add(addr, replacement)
	require.False(t, pool.RetireTCP(addr, replacement.connID))

	layer := &TransportLayer{tcp: tcp}
	req := NewRequest(BYE, Uri{Host: "127.0.0.1"})
	req.SetTransport("TCP")
	req.SetSource(old.RemoteAddr().String())
	req.receivedTCP = old
	reply := NewResponseFromRequest(req, 200, "OK", nil)
	replySent := make(chan error, 1)
	go func() { replySent <- layer.WriteMsg(reply.Clone()) }()
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(time.Second)))
	actual := make([]byte, len(reply.String()))
	_, err := io.ReadFull(peer, actual)
	require.NoError(t, err)
	require.Equal(t, reply.String(), string(actual))
	require.NoError(t, <-replySent)

	closed := make(chan error, 1)
	go func() {
		var byteBuf [1]byte
		_, err := oldSocket.Read(byteBuf[:])
		_ = pool.CloseAndDelete(old, addr)
		closed <- err
	}()
	_, err = old.TryClose()
	require.NoError(t, err)
	select {
	case err := <-closed:
		require.Error(t, err)
	case <-time.After(retiredTCPIdleTimeout + 3*time.Second):
		t.Fatal("retired stream remained open after its last dialog released it")
	}
	require.False(t, pool.HasRetiredTCP(addr))
	require.Equal(t, replacement.connID, pool.TCPConnectionID(addr))
}
