//go:build go1.25

package sipgo

import (
	"context"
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
