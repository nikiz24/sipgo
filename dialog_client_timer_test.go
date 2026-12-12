//go:build go1.25

package sipgo

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/siptest"
	"github.com/stretchr/testify/require"
)

func TestWaitAnswerAfterTimerM(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := testClientResponder(t, func(req *sip.Request, w *siptest.ClientTxResponder) {
			w.Receive(sip.NewResponseFromRequest(req, 180, "Ringing", nil))
			w.Receive(sip.NewResponseFromRequest(req, 200, "OK", nil))
		})
		ua := DialogUA{Client: client}
		d, err := ua.Invite(context.Background(), sip.Uri{User: "bob", Host: "localhost"}, nil)
		require.NoError(t, err)
		var codes []int
		err = d.WaitAnswer(context.Background(), AnswerOptions{OnResponse: func(r *sip.Response) error {
			codes = append(codes, r.StatusCode)
			if r.IsProvisional() {
				time.Sleep(sip.Timer_M + time.Millisecond)
				<-d.inviteTx.Done()
			}
			return nil
		}})
		require.NoError(t, err)
		require.Equal(t, []int{180, 200}, codes)
		require.Equal(t, sip.DialogStateEstablished, d.LoadState())
	})
}

type dialogRequestFunc func(context.Context, *sip.Request) (sip.ClientTransaction, error)

func TestDialogLateForkAfterByeOrCancellation(t *testing.T) {
	for _, scenario := range []string{"local_bye", "remote_bye", "cancel_before_provisional", "cancel_after_provisional"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				responder := make(chan *siptest.ClientTxResponder, 1)
				requests := make(chan *sip.Request, 12)
				client := testClientResponder(t, func(req *sip.Request, w *siptest.ClientTxResponder) {
					switch req.Method {
					case sip.INVITE:
						responder <- w
					case sip.BYE:
						w.Receive(sip.NewResponseFromRequest(req, 200, "OK", nil))
					}
				})
				next := client.TxRequester
				client.TxRequester = dialogRequestFunc(func(ctx context.Context, req *sip.Request) (sip.ClientTransaction, error) {
					if !req.IsInvite() {
						requests <- req.Clone()
					}
					if req.IsAck() {
						return nil, nil
					}
					return next.Request(ctx, req)
				})
				ua := DialogUA{Client: client}
				d, err := ua.Invite(context.Background(), sip.Uri{Host: "entry.test"}, nil)
				require.NoError(t, err)
				inviteWriter := <-responder
				answer := func(tag string) *sip.Response {
					r := sip.NewResponseFromRequest(d.InviteRequest, 200, "OK", nil)
					r.To().Params.Add("tag", tag)
					r.AppendHeader(sip.NewHeader("Contact", "<sips:bob@"+tag+".test>"))
					return r
				}
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				selected := answer("selected")
				switch scenario {
				case "local_bye", "remote_bye":
					go inviteWriter.Receive(selected)
					require.NoError(t, d.WaitAnswer(ctx, AnswerOptions{}))
					require.NoError(t, d.Ack(ctx))
					require.Equal(t, sip.ACK, (<-requests).Method)
					if scenario == "local_bye" {
						require.NoError(t, d.Bye(ctx))
						require.Equal(t, sip.BYE, (<-requests).Method)
					} else {
						bye := sip.NewRequest(sip.BYE, d.InviteRequest.Contact().Address)
						require.NoError(t, clientRequestBuildReq(client, bye))
						serverTx := siptest.NewServerTxRecorder(bye)
						defer serverTx.Terminate()
						require.NoError(t, d.ReadBye(bye, serverTx))
					}
				default:
					errCh := make(chan error, 1)
					if scenario == "cancel_before_provisional" {
						cancel()
					}
					go func() {
						errCh <- d.WaitAnswer(ctx, AnswerOptions{OnResponse: func(r *sip.Response) error {
							if r.IsProvisional() {
								cancel()
							}
							return nil
						}})
					}()
					synctest.Wait()
					if scenario == "cancel_after_provisional" {
						early := sip.NewResponseFromRequest(d.InviteRequest, 180, "Ringing", nil)
						early.AppendHeader(sip.NewHeader("Record-Route", "<sip:wrong.test;lr>"))
						inviteWriter.Receive(early)
						cancelReq := <-requests
						require.Equal(t, sip.CANCEL, cancelReq.Method)
						require.Equal(t, d.InviteRequest.Destination(), cancelReq.Destination())
						require.Nil(t, cancelReq.Route())
						require.Equal(t, d.InviteRequest.Via().Value(), cancelReq.Via().Value())
					}
					inviteWriter.Receive(selected)
					require.ErrorIs(t, <-errCh, context.Canceled)
					require.Equal(t, sip.ACK, (<-requests).Method)
					require.Equal(t, sip.BYE, (<-requests).Method)
				}
				fork := answer("late")
				inviteWriter.Receive(fork)
				inviteWriter.Receive(fork.Clone())
				synctest.Wait()
				var methods []sip.RequestMethod
				for len(requests) > 0 {
					req := <-requests
					methods = append(methods, req.Method)
					require.Equal(t, "TLS", req.Transport())
					require.Equal(t, "TLS", req.Via().Transport)
					require.Equal(t, "late.test:5061", req.Destination())
				}
				require.ElementsMatch(t, []sip.RequestMethod{sip.ACK, sip.ACK, sip.BYE}, methods)
				<-d.inviteTx.Done()
			})
		})
	}
}

func (f dialogRequestFunc) Request(ctx context.Context, r *sip.Request) (sip.ClientTransaction, error) {
	return f(ctx, r)
}

func TestDialogACKForksAndRetries(t *testing.T) {
	for _, test := range []string{"active", "expired"} {
		t.Run(test, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var responder *siptest.ClientTxResponder
				var fork *sip.Response
				queued := make(chan struct{})
				client := testClientResponder(t, func(req *sip.Request, w *siptest.ClientTxResponder) {
					if req.Method == sip.BYE {
						w.Receive(sip.NewResponseFromRequest(req, 200, "OK", nil))
						return
					}
					responder = w
					selected := sip.NewResponseFromRequest(req, 200, "OK", nil)
					selected.To().Params.Add("tag", "selected")
					selected.AppendHeader(sip.NewHeader("Contact", "<sip:bob@selected.test>"))
					selected.AppendHeader(sip.NewHeader("Record-Route", "<sip:proxy.test;transport=tcp;lr>"))
					w.Receive(selected)
					fork = sip.NewResponseFromRequest(req, 202, "Accepted", nil)
					fork.To().Params.Add("tag", "fork")
					fork.AppendHeader(sip.NewHeader("Content-Type", "application/sdp; charset=UTF-8"))
					fork.SetBody([]byte("v=0\r\no=bob 1 2 IN IP4 192.0.2.7\r\ns=-\r\nt=0 0\r\nm=audio 4000 RTP/AVP 0\r\nm=video 4002 RTP/AVP 96\r\na=rtpmap:96 VP8/90000\r\na=mid:video\r\n"))
					fork.AppendHeader(sip.NewHeader("Contact", "<sip:bob@fork.test>"))
					fork.AppendHeader(sip.NewHeader("Record-Route", "<sip:next.test;lr>"))
					fork.AppendHeader(sip.NewHeader("Record-Route", "<sips:strict.test>"))
					w.Receive(fork)
					w.Receive(selected)
					close(queued)
				})
				next := client.TxRequester
				var mu sync.Mutex
				var writes []*sip.Request
				retryErr := errors.New("local ACK failure")
				failACK := true
				client.TxRequester = dialogRequestFunc(func(ctx context.Context, req *sip.Request) (sip.ClientTransaction, error) {
					if req.Method != sip.INVITE {
						mu.Lock()
						if req.IsAck() && failACK {
							failACK = false
							mu.Unlock()
							return nil, retryErr
						}
						writes = append(writes, req.Clone())
						mu.Unlock()
					}
					if req.IsAck() {
						return nil, nil
					}
					return next.Request(ctx, req)
				})
				ua := DialogUA{Client: client}
				dialog, err := ua.Invite(context.Background(), sip.Uri{User: "bob", Host: "entry.test"}, nil)
				require.NoError(t, err)
				defer dialog.inviteTx.Terminate()
				require.NoError(t, dialog.WaitAnswer(context.Background(), AnswerOptions{}))
				<-queued
				if test == "expired" {
					<-dialog.inviteTx.Done()
				}
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				ack := newAckRequestUAC(dialog.InviteRequest, dialog.InviteResponse, nil)
				require.ErrorIs(t, dialog.WriteAck(ctx, ack), context.Canceled)
				require.ErrorIs(t, dialog.WriteAck(context.Background(), ack), retryErr)
				require.Empty(t, writes)
				require.NoError(t, dialog.WriteAck(context.Background(), ack))
				if test == "active" {
					// Retransmissions may execute concurrently during the BYE transaction.
					go responder.Receive(fork.Clone())
					go responder.Receive(fork.Clone())
				}
				synctest.Wait()
				forkACKs, selectedACKs, byes := 0, 0, 0
				var answer string
				for _, req := range writes {
					tag, _ := req.To().Params.Get("tag")
					if tag == "selected" {
						require.Equal(t, sip.ACK, req.Method)
						require.Equal(t, "selected.test", req.Recipient.Host)
						require.Len(t, req.GetHeaders("Route"), 1)
						require.Equal(t, "proxy.test:5060", req.Destination())
						require.Equal(t, "TCP", req.Transport())
						require.Empty(t, req.Body())
						selectedACKs++
						continue
					}
					require.Equal(t, "fork", tag)
					require.Equal(t, "strict.test", req.Recipient.Host)
					require.Equal(t, "strict.test:5061", req.Destination())
					require.Equal(t, "TLS", req.Transport())
					hops := req.GetHeaders("Route")
					require.Len(t, hops, 2)
					require.Equal(t, "<sip:next.test;lr>", hops[0].Value())
					require.Equal(t, "<sip:bob@fork.test>", hops[1].Value())
					if req.IsAck() {
						require.Equal(t, dialog.InviteRequest.CSeq().SeqNo, req.CSeq().SeqNo)
						require.Equal(t, "application/sdp", req.ContentType().Value())
						require.Contains(t, string(req.Body()), "m=audio 0 RTP/AVP 0\r\na=inactive\r\nm=video 0 RTP/AVP 96\r\na=inactive\r\na=rtpmap:96 VP8/90000\r\na=mid:video\r\n")
						if answer != "" {
							require.Equal(t, answer, string(req.Body()))
						}
						answer = string(req.Body())
						forkACKs++
					} else {
						require.Positive(t, forkACKs)
						require.Equal(t, sip.BYE, req.Method)
						require.Equal(t, dialog.InviteRequest.CSeq().SeqNo+1, req.CSeq().SeqNo)
						byes++
					}
				}
				wantForkACKs := 1
				if test == "active" {
					wantForkACKs = 3
				}
				require.Equal(t, wantForkACKs, forkACKs)
				require.Equal(t, 2, selectedACKs)
				require.Equal(t, 1, byes)
				require.Equal(t, sip.DialogStateConfirmed, dialog.LoadState())
				require.Equal(t, dialog.InviteRequest.CSeq().SeqNo, dialog.CSEQ())
			})
		})
	}
}
