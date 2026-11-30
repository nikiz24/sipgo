package sipgo

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
)

// Run with SIPGO_RUN_TCP_SCALE=1 go test -run '^TestTCPDialogMultiplexingScale$' -v .
func TestTCPDialogMultiplexingScale(t *testing.T) {
	if os.Getenv("SIPGO_RUN_TCP_SCALE") != "1" {
		t.Skip("set SIPGO_RUN_TCP_SCALE=1 to run the loopback SIP capacity test")
	}

	const (
		concurrent = 10000
		offerCPS   = 1020 // Pacing target. Actual receiver-side throughput is reported below.
		shards     = 8
		turnover   = 30000
	)
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()

	dialogs := make([]tcpScaleDialog, concurrent+turnover)
	for i := range dialogs {
		dialogs[i].ack = make(chan struct{})
		dialogs[i].ready = make(chan struct{})
	}
	peer := &tcpScalePeer{dialogs: dialogs}
	peer.minActive.Store(concurrent)
	firstError := make(chan error, 1)
	fail := func(err error) {
		select {
		case firstError <- err:
			cancel()
		default:
		}
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	recipient := sip.Uri{User: "peer", Host: "127.0.0.1", Port: listener.Addr().(*net.TCPAddr).Port}
	var readers sync.WaitGroup
	var accepted []net.Conn
	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			accepted = append(accepted, conn)
			peer.connections.Add(1)
			readers.Add(1)
			go func() {
				defer readers.Done()
				if err := peer.serveConn(conn, recipient); err != nil && ctx.Err() == nil {
					fail(err)
				}
			}()
		}
	}()
	var uas []*UserAgent
	defer func() {
		cancel()
		_ = listener.Close()
		<-acceptDone
		for _, ua := range uas {
			_ = ua.Close()
		}
		for _, conn := range accepted {
			_ = conn.Close()
		}
		readers.Wait()
	}()

	clients := make([]DialogUA, shards)
	for i := range clients {
		ua, err := NewUA(WithUserAgentTransportLayerOptions(sip.WithTransportLayerTransports(sip.TransportsConfig{
			TCP: &sip.TransportTCP{WriteTimeout: 2 * time.Second},
		})))
		if err != nil {
			t.Fatal(err)
		}
		uas = append(uas, ua)
		client, err := NewClient(ua)
		if err != nil {
			t.Fatal(err)
		}
		clients[i] = DialogUA{
			Client:     client,
			ContactHDR: sip.ContactHeader{Address: sip.Uri{User: "client", Host: "127.0.0.1", Port: 5060}},
		}
	}

	launch := func(first, end int, replace bool) {
		var tasks sync.WaitGroup
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		started := time.Now()
		next := first
		for next < end && ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case tick := <-ticker.C:
				allowed := first + int(tick.Sub(started)*offerCPS/time.Second)
				for batch := 0; next < min(end, allowed) && batch < 12; batch++ {
					index := next
					next++
					tasks.Add(1)
					go func() {
						defer tasks.Done()
						req := sip.NewRequest(sip.INVITE, recipient)
						req.SetTransport("TCP")
						req.AppendHeader(sip.NewHeader("Call-ID", strconv.Itoa(index)+"@loopback"))
						session, err := clients[index%shards].WriteInvite(ctx, req)
						if err == nil {
							err = session.WaitAnswer(ctx, AnswerOptions{})
						}
						if err == nil {
							err = session.Ack(ctx)
						}
						if err != nil {
							fail(fmt.Errorf("call %d setup: %w", index, err))
							return
						}
						dialogs[index].session = session
						select {
						case <-dialogs[index].ack:
						case <-ctx.Done():
							return
						}
						close(dialogs[index].ready)
						if replace {
							old := index - concurrent
							select {
							case <-dialogs[old].ready:
							case <-ctx.Done():
								return
							}
							if err := dialogs[old].session.Bye(ctx); err != nil {
								fail(fmt.Errorf("call %d BYE: %w", old, err))
							}
						}
					}()
				}
			}
		}
		tasks.Wait()
		if ctx.Err() != nil {
			select {
			case err := <-firstError:
				t.Fatal(err)
			default:
				t.Fatal(ctx.Err())
			}
		}
	}

	launch(0, concurrent, false)
	if got := peer.active.Load(); got != concurrent {
		t.Fatalf("peer confirmed %d dialogs, want %d", got, concurrent)
	}

	peer.turnover.Store(true)
	launch(concurrent, len(dialogs), true)
	peer.turnover.Store(false)

	inviteArrival := make([]time.Time, 0, turnover)
	ackLatency := make([]time.Duration, 0, turnover)
	for i := concurrent; i < len(dialogs); i++ {
		dialog := &dialogs[i]
		inviteArrival = append(inviteArrival, dialog.inviteAt)
		ackLatency = append(ackLatency, dialog.ackAt.Sub(dialog.answerAt))
	}
	slices.SortFunc(inviteArrival, time.Time.Compare)
	slices.Sort(ackLatency)
	span := inviteArrival[len(inviteArrival)-1].Sub(inviteArrival[0])
	rate := float64(turnover-1) / span.Seconds()
	minSecondCPS := minFullSecondRate(inviteArrival, span)
	t.Logf("turnover: duration=%v invite_count=%d peer_cps=%.3f min_full_second_cps=%d min_active=%d peak_active=%d connections=%d answer_to_peer_ack_p99=%v",
		span, turnover, rate, minSecondCPS, peer.minActive.Load(), peer.peakActive.Load(), peer.connections.Load(), ackLatency[len(ackLatency)*99/100])
	if peer.minActive.Load() < concurrent {
		t.Errorf("want at least %d confirmed dialogs during turnover", concurrent)
	}

	for i := len(dialogs) - concurrent; i < len(dialogs); i++ {
		if err := dialogs[i].session.Bye(ctx); err != nil {
			t.Fatalf("drain BYE for call %d: %v", i, err)
		}
	}
	if peer.active.Load() != 0 || peer.byes.Load() != int64(len(dialogs)) || peer.connections.Load() != shards {
		t.Fatalf("drain: active=%d BYE=%d connections=%d, want 0, %d, %d", peer.active.Load(), peer.byes.Load(), peer.connections.Load(), len(dialogs), shards)
	}
	t.Logf("drain: invites=%d peer_acks=%d peer_byes=%d active=%d", len(dialogs), len(dialogs), peer.byes.Load(), peer.active.Load())
}

func minFullSecondRate(arrivals []time.Time, span time.Duration) int {
	buckets := make([]int, int(span/time.Second))
	for _, arrived := range arrivals {
		index := int(arrived.Sub(arrivals[0]) / time.Second)
		if index < len(buckets) {
			buckets[index]++
		}
	}
	if len(buckets) == 0 {
		return 0
	}
	return slices.Min(buckets)
}

type tcpScaleDialog struct {
	seen     atomic.Bool
	session  *DialogClientSession
	ack      chan struct{}
	ready    chan struct{}
	inviteAt time.Time
	answerAt time.Time
	ackAt    time.Time
}

type tcpScalePeer struct {
	dialogs     []tcpScaleDialog
	connections atomic.Int64
	active      atomic.Int64
	minActive   atomic.Int64
	peakActive  atomic.Int64
	byes        atomic.Int64
	turnover    atomic.Bool
}

func (p *tcpScalePeer) serveConn(conn net.Conn, contact sip.Uri) error {
	defer conn.Close()
	parser := sip.NewParser().NewSIPStream()
	defer parser.Close()
	type dialogState struct {
		id    string
		cseq  uint32
		acked bool
	}
	onConn := make(map[int]dialogState)
	buf := make([]byte, 32*1024)
	for {
		n, readErr := conn.Read(buf)
		if n == 0 && errors.Is(readErr, io.EOF) {
			return nil
		}
		var msgErr error
		parseErr := parser.ParseSIPStream(buf[:n], func(msg sip.Message) {
			if msgErr != nil {
				return
			}
			req, ok := msg.(*sip.Request)
			if !ok || req.CallID() == nil || req.CSeq() == nil || req.From() == nil || req.To() == nil {
				msgErr = fmt.Errorf("invalid request on %s", conn.RemoteAddr())
				return
			}
			index, err := strconv.Atoi(strings.TrimSuffix(req.CallID().Value(), "@loopback"))
			if err != nil || index < 0 || index >= len(p.dialogs) {
				msgErr = fmt.Errorf("unexpected Call-ID %s", req.CallID().Value())
				return
			}
			record := &p.dialogs[index]
			state, exists := onConn[index]
			switch req.Method {
			case sip.INVITE:
				if exists || !record.seen.CompareAndSwap(false, true) {
					msgErr = fmt.Errorf("duplicate INVITE for call %d", index)
					return
				}
				record.inviteAt = time.Now()
				req.SetSource(conn.RemoteAddr().String())
				reply := sip.NewResponseFromRequest(req, 200, "OK", nil)
				reply.AppendHeader(&sip.ContactHeader{Address: contact})
				id, err := sip.DialogIDFromResponse(reply)
				if err != nil {
					msgErr = err
					return
				}
				onConn[index] = dialogState{id: id, cseq: req.CSeq().SeqNo}
				record.answerAt = time.Now()
				_, msgErr = io.WriteString(conn, reply.String())
			case sip.ACK, sip.BYE:
				id, err := sip.DialogIDFromRequestUAS(req)
				if err != nil || !exists || id != state.id {
					msgErr = fmt.Errorf("call %d %s arrived on the wrong dialog or connection", index, req.Method)
					return
				}
				if req.Method == sip.ACK {
					if state.acked || req.CSeq().SeqNo != state.cseq {
						msgErr = fmt.Errorf("duplicate or mismatched ACK for call %d", index)
						return
					}
					state.acked = true
					onConn[index] = state
					record.ackAt = time.Now()
					active := p.active.Add(1)
					for peak := p.peakActive.Load(); active > peak && !p.peakActive.CompareAndSwap(peak, active); peak = p.peakActive.Load() {
					}
					close(record.ack)
					return
				}
				if !state.acked || req.CSeq().SeqNo <= state.cseq {
					msgErr = fmt.Errorf("BYE precedes ACK or repeats CSeq for call %d", index)
					return
				}
				delete(onConn, index)
				active := p.active.Add(-1)
				if p.turnover.Load() {
					for floor := p.minActive.Load(); active < floor && !p.minActive.CompareAndSwap(floor, active); floor = p.minActive.Load() {
					}
				}
				p.byes.Add(1)
				req.SetSource(conn.RemoteAddr().String())
				_, msgErr = io.WriteString(conn, sip.NewResponseFromRequest(req, 200, "OK", nil).String())
			default:
				msgErr = fmt.Errorf("unexpected method %s", req.Method)
			}
		})
		if msgErr != nil {
			return msgErr
		}
		if parseErr != nil && !errors.Is(parseErr, sip.ErrParseSipPartial) {
			return parseErr
		}
		if readErr != nil {
			return readErr
		}
	}
}
