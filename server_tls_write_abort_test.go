package sipgo

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/stretchr/testify/require"
)

func TestServeTLSAbortsUnderlyingConnectionOnWriteFailure(t *testing.T) {
	rawListener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer rawListener.Close()

	probes := make(chan *streamWriteProbe, 1)
	listener := &streamWriteListener{Listener: rawListener, probes: probes}
	serverConfig := testServerTlsConfig(t)
	// Keep TLS 1.3 session tickets out of the application-write counters.
	serverConfig.SessionTicketsDisabled = true

	ua, err := NewUA(WithUserAgentTransportLayerOptions(sip.WithTransportLayerTransports(sip.TransportsConfig{
		TLS: &sip.TransportTLS{TransportTCP: &sip.TransportTCP{WriteTimeout: time.Second}},
	})))
	require.NoError(t, err)
	defer ua.Close()
	server, err := NewServer(ua)
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- server.ServeTLS(tls.NewListener(listener, serverConfig)) }()

	clientConfig := testClientTlsConfig(t)
	clientConfig.ServerName = "127.1.1.100" // The identity in the generated test certificate.
	client, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", listener.Addr().String(), clientConfig)
	require.NoError(t, err)
	defer client.Close()

	var probe *streamWriteProbe
	select {
	case probe = <-probes:
	case <-time.After(time.Second):
		t.Fatal("TLS listener did not record the accepted connection")
	}
	transport := ua.TransportLayer()
	conn, err := transport.GetConnection("tls", client.LocalAddr().String())
	require.NoError(t, err)
	defer conn.TryClose()

	requireWriteFailureRetiresStream(t, transport, "tls", client, conn, probe)

	require.NoError(t, rawListener.Close())
	select {
	case err := <-served:
		require.ErrorIs(t, err, net.ErrClosed)
	case <-time.After(time.Second):
		t.Fatal("TLS listener did not stop")
	}
}

func TestWrappedTLSWriteReportsUncertainDelivery(t *testing.T) {
	local, peer := net.Pipe()
	defer local.Close()
	defer peer.Close()
	clientConfig := testClientTlsConfig(t)
	clientConfig.ServerName = "127.1.1.100"
	client := tls.Client(local, clientConfig)
	serverConfig := testServerTlsConfig(t)
	serverConfig.SessionTicketsDisabled = true
	server := tls.Server(peer, serverConfig)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	handshake := make(chan error, 1)
	go func() { handshake <- client.HandshakeContext(ctx) }()
	require.NoError(t, server.HandshakeContext(ctx))
	require.NoError(t, <-handshake)

	// A listener may decorate its TLS connections to collect metrics. The
	// wrapper hides the concrete type but cannot make its record writes atomic.
	conn := &sip.TCPConnection{Conn: struct{ net.Conn }{client}}
	result := make(chan error, 1)
	go func() { result <- conn.WriteMsgContext(ctx, sip.NewRequest(sip.INVITE, sip.Uri{Host: "example.org"})) }()
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
	var prefix [6]byte // TLS record header plus one encrypted byte.
	_, err := io.ReadFull(peer, prefix[:])
	require.NoError(t, err)
	require.NoError(t, peer.Close())
	err = <-result
	require.ErrorIs(t, err, sip.ErrRequestWriteUncertain)
	require.NotErrorIs(t, err, sip.ErrRequestNotWritten)
}
