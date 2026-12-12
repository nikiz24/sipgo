package sip

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/stretchr/testify/require"
)

func TestTransportWSSDialURI(t *testing.T) {
	t.Run("defaults to wss scheme", func(t *testing.T) {
		tran := &TransportWSS{TransportWS: &TransportWS{}}
		tran.init(NewParser(), &tls.Config{})

		got := tran.DialURI("localhost:443")
		if got != "wss://localhost:443" {
			t.Fatalf("expected wss://localhost:443, got %q", got)
		}
	})

	t.Run("caller DialURI is kept", func(t *testing.T) {
		tran := &TransportWSS{TransportWS: &TransportWS{
			DialURI: func(host string) string { return "wss://" + host + "/ws" },
		}}
		tran.init(NewParser(), &tls.Config{})

		got := tran.DialURI("localhost:443")
		if got != "wss://localhost:443/ws" {
			t.Fatalf("expected wss://localhost:443/ws, got %q", got)
		}
	})
}

func TestWSSSharedDialRetriesAfterOwnerCancellation(t *testing.T) {
	firstUpgrade := make(chan struct{})
	var requests atomic.Int32
	peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			close(firstUpgrade)
			<-r.Context().Done()
			return
		}
		conn, _, _, err := ws.UpgradeHTTP(r, w)
		if err == nil {
			defer conn.Close()
			_, _ = ws.ReadFrame(conn)
		}
	}))
	defer peer.Close()
	transport := &TransportWSS{TransportWS: &TransportWS{connectionReuse: true}}
	transport.init(NewParser(), peer.Client().Transport.(*http.Transport).TLSClientConfig)
	defer transport.Close()
	addr := peer.Listener.Addr().(*net.TCPAddr)
	remote := Addr{IP: addr.IP, Port: addr.Port}
	dial := func(ctx context.Context) error {
		conn, err := transport.CreateConnection(ctx, Addr{}, remote, func(Message) {})
		if err == nil {
			_, _ = conn.TryClose()
		}
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	owner, cancelOwner := context.WithCancel(ctx)
	defer cancelOwner()
	ownerResult := make(chan error, 1)
	go func() { ownerResult <- dial(owner) }()
	select {
	case <-firstUpgrade:
	case err := <-ownerResult:
		t.Fatalf("first upgrade failed to start: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	waiter := &waitingContext{Context: ctx, waiting: make(chan struct{})}
	waiterResult := make(chan error, 1)
	go func() { waiterResult <- dial(waiter) }()
	select {
	case <-waiter.waiting:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancelOwner()
	ownerErr, waiterErr := <-ownerResult, <-waiterResult
	t.Logf("owner=%v waiter=%v upgrades=%d", ownerErr, waiterErr, requests.Load())
	require.ErrorIs(t, ownerErr, context.Canceled)
	require.NoError(t, waiterErr)
	require.EqualValues(t, 2, requests.Load())
}
