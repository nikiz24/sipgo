package sipgo

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/siptest"
	"github.com/icholy/digest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClientRequestDecreaseMaxForward(t *testing.T) {
	for _, value := range []uint32{0, 1, 2, 70} {
		t.Run(fmt.Sprint(value), func(t *testing.T) {
			req, err := sip.NewParser().ParseSIP([]byte(fmt.Sprintf(
				"OPTIONS sip:example.com SIP/2.0\r\nMax-Forwards: %d\r\nContent-Length: 0\r\n\r\n", value)))
			require.NoError(t, err)
			request := req.(*sip.Request)
			err = ClientRequestDecreaseMaxForward(nil, request)
			if value == 0 {
				require.Error(t, err)
				require.Zero(t, request.MaxForwards().Val())
			} else {
				require.NoError(t, err)
				require.Equal(t, value-1, request.MaxForwards().Val())
			}
		})
	}
	require.NoError(t, ClientRequestDecreaseMaxForward(nil, sip.NewRequest(sip.OPTIONS, sip.Uri{Host: "example.com"})))
}

func TestClientRequestBuild(t *testing.T) {
	// ua, err := NewUA(WithUserAgentIP(net.ParseIP("10.0.0.0")))
	ua, err := NewUA(
		WithUserAgentHostname("mydomain.com"),
	)
	require.Nil(t, err)

	c, err := NewClient(ua,
		WithClientHostname("10.0.0.0"),
	)
	require.Nil(t, err)

	recipment := sip.Uri{
		User:      "bob",
		Host:      "10.2.2.2",
		Port:      5060,
		Headers:   sip.HeaderParams{{K: "transport", V: "udp"}},
		UriParams: sip.HeaderParams{{K: "foo", V: "bar"}},
	}

	req := sip.NewRequest(sip.OPTIONS, recipment)
	clientRequestBuildReq(c, req)

	via := req.Via()
	assert.Equal(t, "SIP/2.0/UDP 10.0.0.0;branch="+via.Params.GetOr("branch", ""), via.Value())

	from := req.From()
	// No ports should exists, headers, uriparams should exists, except tag
	assert.Equal(t, "\"sipgo\" <sip:sipgo@mydomain.com>;tag="+from.Params.GetOr("tag", ""), from.Value())

	to := req.To()
	// No ports should exists, headers, uriparams should exists
	assert.Equal(t, "<sip:bob@10.2.2.2>", to.Value())

	callid := req.CallID()
	assert.NotEmpty(t, callid.Value())

	cseq := req.CSeq()
	assert.True(t, cseq.SeqNo > 1)
	assert.Equal(t, fmt.Sprintf("%d %s", cseq.SeqNo, "OPTIONS"), cseq.Value())

	maxfwd := req.MaxForwards()
	assert.Equal(t, "70", maxfwd.Value())

	clen := req.ContentLength()
	assert.Equal(t, "0", clen.Value())
}

func TestClientConnectionAddrPortOnly(t *testing.T) {
	clientTLS := testClientTlsConfig(t)
	clientTLS.ServerName = "127.1.1.100"
	serverTLS := testServerTlsConfig(t)
	for _, network := range []string{"TCP", "TLS", "WS", "WSS"} {
		t.Run(network, func(t *testing.T) {
			peer := sip.NewTransportLayer(net.DefaultResolver, sip.NewParser(), nil)
			defer peer.Close()
			received := make(chan string, 1)
			peer.OnMessage(func(m sip.Message) { received <- m.Source() })
			l, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			dest := l.Addr().(*net.TCPAddr)
			serve := peer.ServeTCP
			switch network {
			case "TLS":
				l, serve = tls.NewListener(l, serverTLS), peer.ServeTLS
			case "WS":
				serve = peer.ServeWS
			case "WSS":
				l, serve = tls.NewListener(l, serverTLS), peer.ServeWSS
			}
			done := make(chan error, 1)
			go func() { done <- serve(l) }()
			defer func() { _ = l.Close(); require.ErrorIs(t, <-done, net.ErrClosed) }()
			source, err := net.Listen("tcp4", "127.0.0.1:0")
			require.NoError(t, err)
			port := source.Addr().(*net.TCPAddr).Port
			require.NoError(t, source.Close())

			ua, err := NewUA(WithUserAgenTLSConfig(clientTLS))
			require.NoError(t, err)
			defer ua.Close()
			client, err := NewClient(ua, WithClientConnectionAddr(fmt.Sprintf(":%d", port)))
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			req := sip.NewRequest(sip.OPTIONS, sip.Uri{Host: dest.IP.String(), Port: dest.Port})
			req.SetTransport(network)
			req.Laddr.IP = net.ParseIP("192.0.2.1")
			require.NoError(t, client.WriteRequestContext(ctx, req))
			select {
			case addr := <-received:
				require.Equal(t, fmt.Sprintf("127.0.0.1:%d", port), addr)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
	client, err := NewClient(nil, WithClientConnectionAddr("localhost:5060"))
	require.NoError(t, err)
	require.True(t, client.connAddr.IP.IsLoopback())
	_, err = NewClient(nil, WithClientConnectionAddr("invalid host:5060"))
	require.Error(t, err)
}

func TestClientPreparedRequestRepairsEmptyBodyContentLength(t *testing.T) {
	ua, err := NewUA()
	require.NoError(t, err)
	t.Cleanup(func() { _ = ua.Close() })
	client, err := NewClient(ua)
	require.NoError(t, err)
	request := sip.NewRequest(sip.ACK, sip.Uri{User: "bob", Host: "example.com"})
	length := sip.ContentLengthHeader(42)
	request.AppendHeader(&length)
	require.NoError(t, ClientRequestBuild(client, request))
	require.Zero(t, *request.ContentLength())
}

func TestClientRequestBuildWithNAT(t *testing.T) {
	// ua, err := NewUA(WithUserAgentIP(net.ParseIP("10.0.0.0")))
	ua, err := NewUA()
	require.Nil(t, err)

	c, err := NewClient(ua,
		WithClientHostname("10.0.0.0"),
		WithClientNAT(),
	)
	require.Nil(t, err)

	recipment := sip.Uri{
		User: "bob",
		Host: "10.2.2.2",
		Port: 5060,
	}

	req := sip.NewRequest(sip.OPTIONS, recipment)
	clientRequestBuildReq(c, req)

	via := req.Via()
	val := via.Value()
	params := strings.Split(val, ";")
	sort.Slice(params, func(i, j int) bool { return params[i] < params[j] })
	assert.Equal(t, "SIP/2.0/UDP 10.0.0.0;branch="+via.Params.GetOr("branch", "")+";rport", strings.Join(params, ";"))
}

func TestClientRequestBuildWithHostAndPort(t *testing.T) {
	// ua, err := NewUA(WithUserAgentIP(net.ParseIP("10.0.0.0")))
	ua, err := NewUA(
		WithUserAgentHostname("sip.myserver.com"),
	)
	require.Nil(t, err)

	c, err := NewClient(ua,
		WithClientHostname("sip.myserver.com"),
		WithClientPort(5066),
	)
	require.Nil(t, err)

	recipment := sip.Uri{
		User: "bob",
		Host: "10.2.2.2",
		Port: 5060,
	}

	req := sip.NewRequest(sip.OPTIONS, recipment)
	clientRequestBuildReq(c, req)

	via := req.Via()
	assert.Equal(t, "SIP/2.0/UDP sip.myserver.com:5066;branch="+via.Params.GetOr("branch", ""), via.Value())

	from := req.From()
	// No ports should exists
	assert.Equal(t, "\"sipgo\" <sip:sipgo@sip.myserver.com>;tag="+from.Params.GetOr("tag", ""), from.Value())

	to := req.To()
	// No port should exists or special values
	assert.Equal(t, "<sip:bob@10.2.2.2>", to.Value())
}

func TestClientRequestOptions(t *testing.T) {
	ua, err := NewUA()
	require.Nil(t, err)

	c, err := NewClient(ua,
		WithClientHostname("10.0.0.0"),
	)
	require.Nil(t, err)

	sender := sip.Uri{
		User: "alice",
		Host: "10.1.1.1",
		Port: 5060,
	}

	recipment := sip.Uri{
		User: "bob",
		Host: "10.2.2.2",
		Port: 5060,
	}

	// Proxy receives this request
	req := createSimpleRequest(sip.INVITE, sender, recipment, "UDP")
	oldvia := req.Via()
	assert.Equal(t, "Via: SIP/2.0/UDP 10.1.1.1:5060;branch="+oldvia.Params.GetOr("branch", ""), oldvia.String())

	// Proxy will add via header with client host
	err = ClientRequestAddVia(c, req)
	require.Nil(t, err)
	via := req.Via()
	tmpvia := *via // Save this for later usage
	assert.Equal(t, "Via: SIP/2.0/UDP 10.0.0.0;branch="+via.Params.GetOr("branch", ""), via.String())
	assert.NotEqual(t, via.Params.GetOr("branch", ""), oldvia.Params.GetOr("branch", ""))

	// Add Record Route
	err = ClientRequestAddRecordRoute(c, req)
	require.Nil(t, err)
	rr := req.RecordRoute()

	if strings.Contains(";lr;transport=udp", rr.String()) {
		assert.Equal(t, "Record-Route: <sip:10.0.0.0;lr;transport=udp>", rr.String())
	}
	if strings.Contains(";transport=udp;lr", rr.String()) {
		assert.Equal(t, "Record-Route: <sip:10.0.0.0;transport=udp;lr>", rr.String())
	}

	// When proxy gets response, he will remove via
	res := sip.NewResponseFromRequest(req, 400, "", nil)
	res.RemoveHeader("Via")
	viaprev := res.Via()
	assert.Equal(t, oldvia, viaprev)

	// Lets make via multivalue
	req = createSimpleRequest(sip.INVITE, sender, recipment, "UDP")
	via = req.Via()
	req.AppendHeader(&tmpvia)
	res = sip.NewResponseFromRequest(req, 400, "", nil)
	res.RemoveHeader("Via")
	viaprev = res.Via()
	assert.Equal(t, tmpvia.Host, viaprev.Host)

	assert.Len(t, res.GetHeaders("Via"), 1)
}

/* func TestClientVia(t *testing.T) {
	ua, err := NewUA()
	require.Nil(t, err)

	c, err := NewClient(ua,
		WithClientHostname("10.0.0.0"),
	)
	require.Nil(t, err)

	tp := ua.tp

	req := sip.NewRequest(sip.OPTIONS, &sip.Uri{User: "test", Host: "example.com", Port: 5060})
	err = clientRequestBuildReq(c, req)
	require.NoError(t, err)

	conn, err := tp.ClientRequestConnection(context.TODO(), req)
}
*/

func TestClientViaRouting(t *testing.T) {
	ua, _ := NewUA()
	client, err := NewClient(ua,
		WithClientHostname("myhost.xy"),
		WithClientPort(5060),
	)
	require.NoError(t, err)

	client.TxRequester = &siptest.ClientTxRequesterResponder{
		OnRequest: func(req *sip.Request, w *siptest.ClientTxResponder) {
			res := sip.NewResponseFromRequest(req, 200, "OK", nil)
			w.Receive(res)
		},
	}

	options := sip.NewRequest(sip.OPTIONS, sip.Uri{User: "test", Host: "localhost"})
	_, err = client.Do(context.TODO(), options)
	require.NoError(t, err)

	via := options.Via()
	assert.Equal(t, "myhost.xy", via.Host)
	assert.Equal(t, 5060, via.Port)
}

func testCreateOptions(recipient sip.Uri, transport string) *sip.Request {
	req := sip.NewRequest(sip.OPTIONS, recipient)
	req.SetTransport(transport)
	return req
}

func TestClientNonInviteRetransmitsAfterTrying(t *testing.T) {
	ua, err := NewUA()
	require.NoError(t, err)
	defer ua.Close()
	client, err := NewClient(ua)
	require.NoError(t, err)

	done := make(chan struct{})
	client.TxRequester = &siptest.ClientTxRequesterResponder{
		OnRequest: func(req *sip.Request, w *siptest.ClientTxResponder) {
			defer close(done)
			// Wait until Timer E reaches T2 before sending 100 Trying (RFC 4320).
			if !assert.Eventually(t, func() bool {
				return len(w.Requests()) >= 4
			}, 2*sip.T2, 10*time.Millisecond) {
				return
			}
			w.Receive(sip.NewResponseFromRequest(req, sip.StatusTrying, "Trying", nil))
			w.Receive(sip.NewResponseFromRequest(req, sip.StatusTrying, "Trying", nil))

			// The first final response is lost. Resend it only after receiving
			// another copy of the OPTIONS request.
			before := len(w.Requests())
			if !assert.Eventually(t, func() bool {
				return len(w.Requests()) > before
			}, 2*sip.T2, 10*time.Millisecond) {
				return
			}
			requests := w.Requests()
			assert.Equal(t, requests[0].String(), requests[len(requests)-1].String())
			w.Receive(sip.NewResponseFromRequest(req, sip.StatusOK, "OK", nil))
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*sip.T2)
	defer cancel()
	req := testCreateOptions(sip.Uri{Host: "localhost", Port: 5060}, "UDP")
	res, err := client.Do(ctx, req)
	<-done
	require.NoError(t, err)
	require.Equal(t, sip.StatusOK, res.StatusCode)
}

func TestIntegrationClientViaBindHost(t *testing.T) {
	if os.Getenv("TEST_INTEGRATION") == "" {
		t.Skip("Use TEST_INTEGRATION env value to run this test")
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	{
		ua, _ := NewUA()
		defer ua.Close()
		srv, err := NewServer(ua)
		require.NoError(t, err)

		startTestServer(ctx, srv, "127.0.0.1:15099")
		srv.OnOptions(func(req *sip.Request, tx sip.ServerTransaction) {
			res := sip.NewResponseFromRequest(req, 200, "OK", nil)
			tx.Respond(res)
		})
	}

	ua, _ := NewUA()
	defer ua.Close()
	client, err := NewClient(ua,
		WithClientHostname("127.0.0.1"),
		WithClientPort(15090),
		WithClientConnectionAddr("127.0.0.1:16099"),
	)
	require.NoError(t, err)

	options := sip.NewRequest(sip.OPTIONS, sip.Uri{User: "test", Host: "localhost"})
	tx, err := client.TransactionRequest(context.TODO(), options)
	require.NoError(t, err)

	clientTx := tx.(*sip.ClientTx)
	conn := clientTx.Connection()

	laddr := conn.LocalAddr()
	assert.Equal(t, "127.0.0.1:16099", laddr.String())

	via := options.Via()
	assert.Equal(t, "127.0.0.1", via.Host)
	assert.Equal(t, 15090, via.Port)
}

func TestDigestAuthLowerCase(t *testing.T) {
	challenge := `Digest username="user", realm="asterisk", nonce="662d65a084b88c6d2a745a9de086fa91", uri="sip:+user@example.com", algorithm=sha-256, response="3681b63e5d9c3bb80e5350e2783d7b88"`
	chal, err := digest.ParseChallenge(challenge)
	require.NoError(t, err)
	chal.Algorithm = sip.ASCIIToUpper(chal.Algorithm)

	_, err = digest.Digest(chal, digest.Options{
		Method:   "INVITE",
		Username: "user",
		URI:      "sip:+user@example.com",
	})
	require.NoError(t, err)
}

func TestIntegrationClientParalelDialing(t *testing.T) {
	if os.Getenv("TEST_INTEGRATION") == "" {
		t.Skip("Use TEST_INTEGRATION env value to run this test")
		return
	}

	ua, err := NewUA()
	require.NoError(t, err)
	defer ua.Close()

	l, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	require.NoError(t, err)
	defer l.Close()
	go func() {
		io.ReadAll(l)
	}()
	_, dstPort, err := sip.ParseAddr(l.LocalAddr().String())
	require.NoError(t, err)

	c, err := NewClient(ua,
		WithClientHostname("10.0.0.0"),
		WithClientConnectionAddr("127.0.0.1:15066"),
	)
	require.NoError(t, err)
	wg := sync.WaitGroup{}
	defer t.Log("Exiting")
	for i := 0; i < 2*runtime.NumCPU(); i++ {
		wg.Add(1)
		t.Log("Running", i)
		go func() {
			defer wg.Done()
			req := sip.NewRequest(sip.INVITE, sip.Uri{Host: "127.0.0.1", Port: dstPort})
			err := c.WriteRequest(req)
			require.NoError(t, err)
		}()
	}

	wg.Wait()

	// Check that connection reference count
	conn, err := ua.TransportLayer().GetConnection("udp", "127.0.0.1:15066")
	require.NoError(t, err)
	assert.Equal(t, 3, conn.Ref(0))
}

func BenchmarkClientTransactionRequestBuild(t *testing.B) {
	ua, err := NewUA()
	require.Nil(t, err)

	c, err := NewClient(ua,
		WithClientHostname("10.0.0.0"),
	)
	for i := 0; i < t.N; i++ {
		req := sip.NewRequest(sip.INVITE, sip.Uri{User: "test", Host: "localhost"})
		clientRequestBuildReq(c, req)
	}
}

func BenchmarkClientPreparedRequestBuild(b *testing.B) {
	ua, err := NewUA()
	require.NoError(b, err)
	b.Cleanup(func() { _ = ua.Close() })
	client, err := NewClient(ua)
	require.NoError(b, err)
	request := sip.NewRequest(sip.ACK, sip.Uri{User: "bob", Host: "example.com"})
	require.NoError(b, ClientRequestBuild(client, request))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = ClientRequestBuild(client, request)
	}
}
