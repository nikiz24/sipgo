//go:build go1.25

package sip

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

func timerTestInvite(t *testing.T) (*ClientTx, net.Conn) {
	return timerTestInviteTransport(t, "TCP")
}

func timerTestInviteTransport(t *testing.T, transport string) (*ClientTx, net.Conn) {
	t.Helper()
	client, peer := net.Pipe()
	t.Cleanup(func() { client.Close(); peer.Close() })
	req := NewRequest(INVITE, Uri{Scheme: "sip", Host: "example.org"})
	req.SetTransport(transport)
	tx := NewClientTx("timer-fixture", req, &TCPConnection{Conn: client, refcount: 2}, slog.Default())
	t.Cleanup(tx.Terminate)
	return tx, peer
}

func TestInviteTimerMWhileTUIsBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tx, peer := timerTestInvite(t)
		go io.Copy(io.Discard, peer)
		if err := tx.Init(); err != nil {
			t.Fatal(err)
		}

		// The TU is still working on an earlier provisional, e.g. PRACK.
		go tx.Receive(NewResponse(180, "Ringing"))
		synctest.Wait()
		first := NewResponse(200, "First")
		go tx.Receive(first)
		synctest.Wait()
		beforeRegistration := NewResponse(200, "Fork before hook registration")
		tx.Receive(beforeRegistration)
		var deliveries []*Response
		tx.OnRetransmission(func(r *Response) { deliveries = append(deliveries, r) })
		time.Sleep(Timer_M - time.Millisecond)
		inWindow := NewResponse(200, "Last fork inside Timer M")
		tx.Receive(inWindow)
		time.Sleep(2 * time.Millisecond)
		synctest.Wait()
		select {
		case <-tx.Done():
		default:
			t.Fatal("busy TU postponed Timer M")
		}
		tx.Receive(NewResponse(200, "Outside Timer M"))
		if len(deliveries) != 2 || deliveries[0] != beforeRegistration || deliveries[1] != inWindow {
			t.Fatalf("unexpected Accepted callback deliveries: %v", deliveries)
		}
		select {
		case got := <-tx.Responses():
			if got != first {
				t.Fatalf("retained first final = %v", got)
			}
		default:
			t.Fatal("original accepted response unavailable after Done")
		}
		select {
		case <-tx.Responses():
			t.Fatal("first final returned twice")
		default:
		}
		peer.Close()
	})
}

func TestReliableInviteDeliversFailureBeforeDone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tx, peer := timerTestInvite(t)
		tx.origin.AppendHeader(&CSeqHeader{SeqNo: 1, MethodName: INVITE})
		go io.Copy(io.Discard, peer)
		if err := tx.Init(); err != nil {
			t.Fatal(err)
		}
		busy := NewResponse(486, "Busy Here")
		go tx.Receive(busy)
		synctest.Wait()
		select {
		case <-tx.Done():
			t.Fatal("Timer D closed Done before the caller received the final response")
		default:
		}
		select {
		case r := <-tx.Responses():
			if r != busy {
				t.Fatalf("unexpected response %v", r)
			}
		case <-tx.Done():
			t.Fatal("lost final response")
		}
		<-tx.Done()
	})
}

func TestInviteResponsesRemainOrderedBeforeTimerM(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tx, peer := timerTestInvite(t)
		go io.Copy(io.Discard, peer)
		if err := tx.Init(); err != nil {
			t.Fatal(err)
		}
		responses := tx.Responses()
		want := []*Response{NewResponse(100, "Trying"), NewResponse(180, "Ringing"), NewResponse(183, "Session Progress"), NewResponse(200, "OK")}
		for _, r := range want {
			go tx.Receive(r)
			synctest.Wait()
		}
		for _, r := range want {
			if got := <-responses; got != r {
				t.Fatalf("received %v, want %v", got, r)
			}
		}
		peer.Close()
	})
}

func TestInviteTimerBCoversOnlyCalling(t *testing.T) {
	for _, early := range []bool{false, true} {
		name := "calling"
		if early {
			name = "provisional_before_write_returns"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tx, peer := timerTestInvite(t)
				started := make(chan error, 1)
				go func() { started <- tx.Init() }()
				synctest.Wait()
				if early {
					go tx.Receive(NewResponse(100, "Trying"))
					synctest.Wait()
				}
				go io.Copy(io.Discard, peer)
				if err := <-started; err != nil {
					t.Fatal(err)
				}
				time.Sleep(Timer_B + time.Millisecond)
				synctest.Wait()
				if early {
					select {
					case <-tx.Done():
						t.Fatalf("Timer B terminated Proceeding: %v", tx.Err())
					default:
					}
					if r := <-tx.Responses(); r.StatusCode != 100 {
						t.Fatal(r)
					}
				} else {
					select {
					case <-tx.Done():
						if !errors.Is(tx.Err(), ErrTransactionTimeout) {
							t.Fatal(tx.Err())
						}
					default:
						t.Fatal("unanswered INVITE outlived Timer B")
					}
				}
				peer.Close()
			})
		})
	}
}

func TestInviteACKWriteErrorPreservesFinal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tx, peer := timerTestInvite(t)
		tx.origin.AppendHeader(&CSeqHeader{SeqNo: 1, MethodName: INVITE})
		go io.Copy(io.Discard, peer)
		if err := tx.Init(); err != nil {
			t.Fatal(err)
		}
		peer.Close()
		final := NewResponse(486, "Busy Here")
		go tx.Receive(final)
		synctest.Wait()
		select {
		case <-tx.Done():
			t.Fatal("local ACK failure hid the final response")
		case got := <-tx.Responses():
			if got != final {
				t.Fatalf("received %v", got)
			}
		}
		<-tx.Done()
		if !errors.Is(tx.Err(), ErrTransactionTransport) {
			t.Fatalf("ACK failure = %v", tx.Err())
		}
	})
}

func TestInviteFailureExpiresWhileTUIsBusy(t *testing.T) {
	for _, transport := range []string{"TCP", "UDP"} {
		t.Run(transport, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tx, peer := timerTestInviteTransport(t, transport)
				tx.origin.AppendHeader(&CSeqHeader{SeqNo: 1, MethodName: INVITE})
				go io.Copy(io.Discard, peer)
				if err := tx.Init(); err != nil {
					t.Fatal(err)
				}
				go tx.Receive(NewResponse(180, "Ringing"))
				synctest.Wait()
				final := NewResponse(486, "Busy Here")
				go tx.Receive(final)
				synctest.Wait()
				time.Sleep(Timer_D - time.Millisecond)
				select {
				case <-tx.Done():
					t.Fatal("transaction terminated before the handoff deadline")
				default:
				}
				time.Sleep(2 * time.Millisecond)
				synctest.Wait()
				select {
				case <-tx.Done():
				default:
					t.Fatal("no-reader transaction outlived Timer D")
				}
				select {
				case r := <-tx.Responses():
					if r != final {
						t.Fatalf("late reader got %v", r)
					}
				default:
					t.Fatal("no retained final")
				}
				select {
				case <-tx.Responses():
					t.Fatal("returned same final twice")
				default:
				}
				if refs := tx.Connection().Ref(0); refs != 1 {
					t.Fatalf("retained connection after timeout: refs=%d", refs)
				}
				peer.Close()
			})
		})
	}
}
