package sip

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testRawOptions(callID string) []byte {
	return []byte("OPTIONS sip:example.com SIP/2.0\r\n" +
		"Via: SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK-test\r\n" +
		"From: <sip:alice@example.com>;tag=from1\r\n" +
		"To: <sip:bob@example.com>\r\n" +
		"Call-ID: " + callID + "\r\n" +
		"CSeq: 1 OPTIONS\r\n" +
		"Content-Length: 0\r\n" +
		"\r\n")
}

func TestClientFixedLocalAddressDoesNotMisroute(t *testing.T) {
	for _, direct := range []bool{false, true} {
		name := "transport layer"
		if direct {
			name = "direct transport"
		}
		t.Run(name, func(t *testing.T) {
			first, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer first.Close()
			second, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer second.Close()

			layer := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
			defer layer.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			req := testCreateRequest(t, "OPTIONS", "sip:"+first.Addr().String(), "TCP", "127.0.0.1")
			conn, err := layer.ClientRequestConnection(ctx, req)
			require.NoError(t, err)
			defer conn.TryClose()
			require.NoError(t, first.(*net.TCPListener).SetDeadline(time.Now().Add(time.Second)))
			peer, err := first.Accept()
			require.NoError(t, err)
			defer peer.Close()

			require.Nil(t, layer.tcp.pool.getUnref(conn.LocalAddr().String()), "stream connections must not have local-address aliases")
			local, remote := Addr{}, Addr{}
			require.NoError(t, local.parseAddr(conn.LocalAddr().String()))
			require.NoError(t, remote.parseAddr(second.Addr().String()))
			req = testCreateRequest(t, "OPTIONS", "sip:"+second.Addr().String(), "TCP", "127.0.0.1")
			req.Laddr = local
			if direct {
				conn, err = layer.tcp.CreateConnection(ctx, local, remote, func(Message) {})
			} else {
				conn, err = layer.ClientRequestConnection(ctx, req)
			}
			if err == nil {
				defer conn.TryClose()
				require.NoError(t, conn.WriteMsg(req))
			}

			require.NoError(t, peer.SetReadDeadline(time.Now().Add(50*time.Millisecond)))
			buf := make([]byte, 2048)
			n, readErr := peer.Read(buf)
			require.Zero(t, n, "request for peer B reached peer A: %s", buf[:n])
			var timeout net.Error
			require.ErrorAs(t, readErr, &timeout)
			require.True(t, timeout.Timeout())
			if err == nil {
				require.Equal(t, second.Addr().String(), conn.(*TCPConnection).RemoteAddr().String())
			}
		})
	}
}

func TestClientLocalIPWithEphemeralPort(t *testing.T) {
	for _, mode := range []string{"preferred", "pooled", "direct transport"} {
		t.Run(mode, func(t *testing.T) {
			layer := NewTransportLayer(nil, NewParser(), nil, WithTransportLayerConnectionReuse(mode != "preferred"))
			defer layer.Close()
			conn := poolTestConnection()
			conn.owner = layer.tcp
			peer := conn.RemoteAddr().(*net.TCPAddr)
			layer.tcp.pool.Add(peer.String(), conn)
			var dialed *net.TCPAddr
			layer.tcp.DialerCreate = func(local net.Addr) net.Dialer {
				dialed = local.(*net.TCPAddr)
				return net.Dialer{Deadline: time.Now().Add(-time.Second)}
			}
			get := func(ip string) (Connection, error) {
				local := Addr{IP: net.ParseIP(ip)}
				if mode == "direct transport" {
					return layer.tcp.CreateConnection(context.Background(), local, Addr{IP: peer.IP, Port: peer.Port}, func(Message) {})
				}
				req := NewRequest(BYE, Uri{Host: peer.IP.String(), Port: peer.Port})
				req.AppendHeader(&ViaHeader{Transport: "TCP", Host: ip})
				req.SetTransport("TCP")
				req.Laddr = local
				if mode == "preferred" {
					req.PreferTCPConnection(conn)
				}
				return layer.ClientRequestConnection(context.Background(), req)
			}
			got, err := get("127.0.0.1")
			require.NoError(t, err)
			require.Same(t, conn, got)
			_, err = got.TryClose()
			require.NoError(t, err)
			got, err = get("127.0.0.3")
			require.Nil(t, got)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.NotNil(t, dialed)
			require.Equal(t, "127.0.0.3:0", dialed.String())
		})
	}
}

func TestTransportLayerClosing(t *testing.T) {
	// NOTE it creates real network connection

	// TODO add other transports
	for _, tran := range []string{"UDP"} {
		t.Run(tran, func(t *testing.T) {
			tp := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
			req := NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
			req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 0})

			conn, err := tp.ClientRequestConnection(context.TODO(), req)
			require.NoError(t, err)

			tp.Close()
			c := conn.(*UDPConnection)
			require.Error(t, c.Close(), "It is not closed already")
		})
	}
}

func TestTransportLayerReadFilterUDP(t *testing.T) {
	filterCalls := make(chan TransportReadProps, 2)
	tp := NewTransportLayer(net.DefaultResolver, NewParser(), nil, WithTransportLayerReadFilter(
		func(info TransportReadProps, data []byte) ([]byte, error) {
			filterCalls <- info
			if bytes.Contains(data, []byte("drop-call")) {
				return nil, nil
			}

			return bytes.ReplaceAll(data, []byte("bad-call"), []byte("good-call")), nil
		},
	))
	defer tp.Close()

	msgs := make(chan Message, 1)
	tp.OnMessage(func(msg Message) {
		msgs <- msg
	})

	serverConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer serverConn.Close()

	go func() {
		_ = tp.ServeUDP(serverConn)
	}()

	clientConn, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	defer clientConn.Close()

	serverAddr, err := net.ResolveUDPAddr("udp", serverConn.LocalAddr().String())
	require.NoError(t, err)

	_, err = clientConn.WriteTo(testRawOptions("drop-call"), serverAddr)
	require.NoError(t, err)
	_, err = clientConn.WriteTo(testRawOptions("bad-call"), serverAddr)
	require.NoError(t, err)

	var msg Message
	select {
	case msg = <-msgs:
	case <-time.After(2 * time.Second):
		t.Fatal("expected filtered UDP message")
	}

	require.Equal(t, "good-call", msg.CallID().Value())
	require.Equal(t, "UDP", msg.Transport())
	require.Equal(t, clientConn.LocalAddr().String(), msg.Source())

	var info TransportReadProps
	select {
	case info = <-filterCalls:
	case <-time.After(2 * time.Second):
		t.Fatal("expected UDP filter call")
	}
	require.Equal(t, "UDP", info.Transport)
	require.Equal(t, serverConn.LocalAddr().String(), info.LocalAddr.String())
	require.Equal(t, clientConn.LocalAddr().String(), info.RemoteAddr.String())
}

func TestTransportLayerReadFilterTCPErrorStopsRead(t *testing.T) {
	filterErr := errors.New("stop read")
	filterCalls := make(chan TransportReadProps, 1)
	tcp := &TransportTCP{
		readFilter: func(info TransportReadProps, data []byte) ([]byte, error) {
			filterCalls <- info
			return nil, filterErr
		},
	}
	tcp.init(NewParser())

	closed := make(chan struct{})
	tcp.onConnClose = func(conn Connection) {
		close(closed)
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	conn := &TCPConnection{
		Conn:     serverConn,
		refcount: 1,
	}

	go tcp.readConnection(conn, serverConn.LocalAddr().String(), serverConn.RemoteAddr().String(), func(msg Message) {
		t.Fatal("handler should not be called after read filter error")
	})

	_, err := clientConn.Write(testRawOptions("error-call"))
	require.NoError(t, err)

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("expected TCP read connection to stop")
	}

	select {
	case info := <-filterCalls:
		require.Equal(t, "TCP", info.Transport)
		require.NotNil(t, info.LocalAddr)
		require.NotNil(t, info.RemoteAddr)
	case <-time.After(2 * time.Second):
		t.Fatal("expected TCP filter call")
	}
}

func TestTransportLayerTCPFramingErrorClosesConnection(t *testing.T) {
	tcp := &TransportTCP{}
	tcp.init(NewParser())

	closed := make(chan struct{})
	tcp.onConnClose = func(conn Connection) {
		close(closed)
	}

	serverConn, clientConn := net.Pipe()
	defer clientConn.Close()

	conn := &TCPConnection{
		Conn:     serverConn,
		refcount: 1,
	}

	msgs := make(chan Message, 1)
	go tcp.readConnection(conn, serverConn.LocalAddr().String(), serverConn.RemoteAddr().String(), func(msg Message) {
		msgs <- msg
	})

	// Missing Content-Length on a stream transport is a framing error (RFC 3261 7.5).
	cancel := []byte("CANCEL sip:bob@example.com SIP/2.0\r\n" +
		"Via: SIP/2.0/TCP 127.0.0.1:5060;branch=z9hG4bK-framing\r\n" +
		"From: <sip:alice@example.com>;tag=from1\r\n" +
		"To: <sip:bob@example.com>\r\n" +
		"Call-ID: framing-err\r\n" +
		"CSeq: 1 CANCEL\r\n" +
		"\r\n")
	_, err := clientConn.Write(cancel)
	require.NoError(t, err)

	select {
	case <-closed:
	case msg := <-msgs:
		t.Fatalf("handler called with %q, expected connection close", msg.String())
	case <-time.After(2 * time.Second):
		t.Fatal("expected framing error to close the TCP read connection")
	}
}

func TestTransportLayerClientConnectionReuse(t *testing.T) {
	// NOTE it creates real network connection
	tp := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	defer func() {
		require.Empty(t, tp.udp.pool.Size())
	}()
	defer func() {
		require.NoError(t, tp.Close())
	}()
	require.True(t, tp.connectionReuse)

	t.Run("Default", func(t *testing.T) {
		req := NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 0})

		conn, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)

		req = NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 0})

		conn2, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)

		require.Equal(t, conn, conn2)
	})

	t.Run("WithClientHostPort", func(t *testing.T) {
		req := NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "localhost", Port: 12345})
		req.Laddr = testCreateAddr(t, "127.0.0.1:12345")

		conn, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)

		req = NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "localhost", Port: 12345})
		req.Laddr = testCreateAddr(t, "127.0.0.1:12345")

		conn2, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)
		require.Equal(t, conn, conn2)

		// Now same destination but forcing port
		req = NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 9876})
		req.Laddr = testCreateAddr(t, "127.0.0.1:9876")
		conn3, err := tp.ClientRequestConnection(context.TODO(), req)

		require.NoError(t, err)
		require.NotSame(t, conn, conn3)
	})

	testParallel := func(t *testing.T, transport string, port int) {
		req := NewRequest(OPTIONS, Uri{Host: "127.0.0.1", Port: port})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1"})
		req.SetTransport(transport)
		var connections [10]Connection
		var errs [10]error
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range connections {
			wg.Add(1)
			go func(r *Request) {
				defer wg.Done()
				<-start
				connections[i], errs[i] = tp.ClientRequestConnection(context.Background(), r)
			}(req.Clone())
		}
		close(start)
		wg.Wait()
		for i, conn := range connections {
			if conn != nil {
				defer conn.TryClose()
			}
			require.NoError(t, errs[i])
			require.Same(t, connections[0], conn)
		}
	}

	t.Run("ParallelUDP", func(t *testing.T) {
		testParallel(t, "UDP", 5066)
	})
	t.Run("ParallelTCP", func(t *testing.T) {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		require.NoError(t, err)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				defer conn.Close() // Keep the peer alive until all borrowers have finished.
			}
		}()
		defer func() {
			_ = l.Close()
			<-done
		}()
		var dials atomic.Int32
		dialer := tp.tcp.DialerCreate
		tp.tcp.DialerCreate = func(local net.Addr) net.Dialer {
			dials.Add(1)
			return dialer(local)
		}
		testParallel(t, "TCP", l.Addr().(*net.TCPAddr).Port)
		require.EqualValues(t, 1, dials.Load())
	})

}

func TestTransportLayerClientConnectionNoReuse(t *testing.T) {
	// NOTE it creates real network connection
	tp := NewTransportLayer(net.DefaultResolver, NewParser(), nil, WithTransportLayerConnectionReuse(false))
	defer func() {
		require.Empty(t, tp.udp.pool.Size())
	}()
	defer func() {
		require.NoError(t, tp.Close())
	}()

	t.Run("Default", func(t *testing.T) {
		req := NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 0})

		conn, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)

		req = NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 0})

		conn2, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)

		require.NotSame(t, conn, conn2)
	})

	t.Run("WithClientHostPort", func(t *testing.T) {
		req := NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 12345})
		req.Laddr = testCreateAddr(t, "127.0.0.1:12345")

		conn, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)

		req = NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 12345})
		req.Laddr = testCreateAddr(t, "127.0.0.1:12345")

		conn2, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)
		require.Equal(t, conn, conn2)

		// Now same destination but forcing port
		req = NewRequest(OPTIONS, Uri{Host: "localhost", Port: 5066})
		req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 9876})
		req.Laddr = testCreateAddr(t, "127.0.0.1:9876")
		conn3, err := tp.ClientRequestConnection(context.TODO(), req)
		require.NoError(t, err)

		require.NotSame(t, conn, conn3)
	})
}

func TestTransportLayerDefaultPort(t *testing.T) {
	// NOTE it creates real network connection

	// TODO add other transports
	for _, tran := range []string{"UDP"} {
		t.Run(tran, func(t *testing.T) {
			tp := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
			req := NewRequest(OPTIONS, Uri{Host: "127.0.0.99"})
			req.AppendHeader(&ViaHeader{Host: "127.0.0.1", Port: 0})

			_, err := tp.ClientRequestConnection(context.TODO(), req)
			require.NoError(t, err)

			tp.Close()
			require.Equal(t, "127.0.0.99:5060", req.Destination())
		})
	}
}

func TestTransportLayerResolving(t *testing.T) {
	// NOTE it creates real network connection

	tp := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	addr := Addr{}
	err := tp.resolveAddr(context.TODO(), "udp", "localhost", "sip", &addr)
	require.NoError(t, err)

	assert.True(t, addr.IP.To4() != nil)
	assert.Equal(t, "127.0.0.1:0", addr.String())
}
