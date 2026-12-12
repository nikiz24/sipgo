package sip

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

type ClientTx struct {
	baseTx
	responses    chan *Response
	timer_a_time time.Duration // Current duration of timer A.
	timer_a      *time.Timer
	timer_b      *time.Timer
	timer_d_time time.Duration // Current duration of timer D.
	timer_d      *time.Timer
	timer_m      *time.Timer

	onRetransmission       FnTxResponse
	pendingRetransmissions []*Response

	// Protected by fsmMu. Ordered handoffs let a busy TU receive provisional
	// responses without holding the INVITE state machine or its timers.
	inviteDeliveryTail chan struct{}
	// The remaining fields are protected by mu.
	inviteDeliveryStop chan struct{}
	inviteResponded    bool
	finalFallback      chan *Response
	finalHandoff       chan struct{}
}

func NewClientTx(key string, origin *Request, conn Connection, logger *slog.Logger) *ClientTx {
	tx := &ClientTx{}
	tx.key = key
	// tx.conn = tpl
	tx.conn = conn
	// Complete the live response handoff before starting the final response timer.
	tx.responses = make(chan *Response)
	tx.done = make(chan struct{})
	tx.log = logger

	if !IsReliable(origin.Transport()) {
		tx.timer_d_time = Timer_D
		if !origin.IsInvite() {
			tx.timer_d_time = Timer_K
		}
	}
	tx.origin = origin
	tx.initFSM() // The transaction layer can match a response as soon as it publishes this tx.
	return tx
}

func (tx *ClientTx) Init() error {
	return tx.InitContext(context.Background())
}

func (tx *ClientTx) InitContext(ctx context.Context) error {
	var err error
	if ctx.Err() != nil {
		err = requestWriteError(false, ctx.Err())
	} else if conn, ok := tx.conn.(interface {
		WriteMsgContext(context.Context, Message) error
	}); ok {
		err = conn.WriteMsgContext(ctx, tx.origin)
	} else if cause := tx.conn.WriteMsg(tx.origin); cause != nil {
		err = requestWriteError(true, cause)
	}
	if err != nil {
		e := fmt.Errorf("fail to write request on init req=%q: %w", tx.origin.StartLine(), err)
		return wrapTransportError(e)
	}

	// Responses can arrive on a reused socket before the initial Write returns.
	// Never restart INVITE Calling timers after a response changed the state.
	tx.mu.Lock()
	if tx.closed || (tx.origin.IsInvite() && tx.inviteResponded) {
		tx.mu.Unlock()
		return nil
	}
	retransmit, timeout := Timer_A, Timer_B
	if !tx.origin.IsInvite() {
		retransmit, timeout = Timer_E, Timer_F
	}
	if !IsReliable(tx.origin.Transport()) {
		tx.timer_a_time = retransmit
		tx.timer_a = time.AfterFunc(tx.timer_a_time, func() { tx.spinFsm(client_input_timer_a) })
	}
	tx.timer_b = time.AfterFunc(timeout, func() { tx.spinFsm(client_input_timer_b) })
	tx.mu.Unlock()
	tx.log.Debug("Client transaction initialized", "tx", tx.Key())
	return nil
}

// Initialises the correct kind of FSM based on request method.
func (tx *ClientTx) initFSM() {
	if tx.origin.IsInvite() {
		tx.baseTx.initFSM(tx.inviteStateCalling)
	} else {
		tx.baseTx.initFSM(tx.stateCalling)
	}
}

func (tx *ClientTx) Responses() <-chan *Response {
	select {
	case <-tx.done:
		tx.mu.Lock()
		fallback := tx.finalFallback
		tx.mu.Unlock()
		if fallback != nil {
			return fallback
		}
	default:
	}
	return tx.responses
}

func (tx *ClientTx) OnRetransmission(f FnTxResponse) bool {
	tx.mu.Lock()
	active := !tx.closed
	if active {
		tx.registerOnResponse(f)
	}
	pending := tx.pendingRetransmissions
	tx.pendingRetransmissions = nil
	tx.mu.Unlock()
	for _, response := range pending {
		f(response)
	}
	return active
}

func (tx *ClientTx) registerOnResponse(f FnTxResponse) {
	if tx.onRetransmission != nil {
		prev := tx.onRetransmission
		tx.onRetransmission = func(r *Response) {
			prev(r)
			f(r)
		}
		return
	}
	tx.onRetransmission = f
}

// Cancel cancels client transaction by sending CANCEL request
// func (tx *ClientTx) Cancel() error {
// 	tx.spinFsm(client_input_cancel)
// 	return nil
// }

func (tx *ClientTx) Terminate() {
	// select {
	// case <-tx.done:
	// 	return
	// default:
	// }

	if tx.delete(ErrTransactionTerminated) {
		tx.fsmMu.Lock()
		tx.fsmErr = ErrTransactionCanceled
		tx.fsmMu.Unlock()
	}
}

// Receive will process response in safe way and change transaction state
// NOTE: it could block while passing response to client,
// therefore running in seperate goroutine is needed
func (tx *ClientTx) Receive(res *Response) {
	var input fsmInput

	// There is no more client cancelation on transaction. It must be done by caller with seperate CANCEL request
	// and termination of current
	// if res.IsCancel() {
	// 	input = client_input_canceled
	// } else {
	switch {
	case res.IsProvisional():
		input = client_input_1xx
	case res.IsSuccess():
		input = client_input_2xx
	default:
		input = client_input_300_plus
	}
	// }

	tx.fsmMu.Lock()
	tx.mu.Lock()
	closed := tx.closed
	tx.mu.Unlock()
	if !closed {
		tx.fsmResp = res
		tx.spinFsmUnsafe(input)
	}
	tx.fsmMu.Unlock()
}

func (tx *ClientTx) Connection() Connection {
	return tx.conn
}

// func (tx *ClientTx) cancel() {
// 	if !tx.origin.IsInvite() {
// 		return
// 	}

// 	cancelRequest := newCancelRequest(tx.origin)
// 	if err := tx.conn.WriteMsg(cancelRequest); err != nil {
// 		tx.log.Error().
// 			Str("invite_request", tx.origin.Short()).
// 			Str("cancel_request", cancelRequest.Short()).
// 			Msgf("send CANCEL request failed: %s", err)

// 		err := wrapTransportError(err)
// 		go tx.spinFsmWithError(client_input_transport_err, err)
// 	}
// }

func (tx *ClientTx) ack() error {
	resp := tx.fsmResp
	if resp == nil {
		panic("Response in ack should not be nil")
	}

	ack := newAckRequestNon2xx(tx.origin, resp, nil)
	tx.fsmAck = ack // NOTE: this could be incorect property to use but it helps preventing loops in some cases

	// https://github.com/emiago/sipgo/issues/168
	// Destination can be FQDN and we do not want to resolve this.
	// Per https://datatracker.ietf.org/doc/html/rfc3261#section-17.1.1.2
	// The ACK MUST be sent to the same address, port, and transport to which the original request was sent
	// This is only needed for UDP
	ack.raddr = tx.origin.raddr

	err := tx.conn.WriteMsg(ack)
	if err != nil {
		tx.log.Error("send ACK request failed", "tx", tx.Key(),
			slog.String("invite_request", tx.origin.Short()),
			slog.String("invite_response", resp.Short()),
			slog.String("cancel_request", ack.Short()),
		)
		return wrapTransportError(err)
	}
	return nil
}

func (tx *ClientTx) resend() {
	select {
	case <-tx.done:
		return
	default:
	}

	// tx.log.Debug("resend origin request")

	err := tx.conn.WriteMsg(tx.origin)
	if err != nil {
		tx.log.Debug("Fail to resend request", "error", err, "req", tx.origin.StartLine())
		err := wrapTransportError(err)
		go tx.spinFsmWithError(client_input_transport_err, err)
	}
}

func (tx *ClientTx) delete(err error) bool {
	tx.mu.Lock()
	if tx.closed {
		tx.mu.Unlock()
		return false
	}
	tx.closed = true

	if tx.inviteDeliveryStop != nil {
		close(tx.inviteDeliveryStop)
	}
	if tx.finalHandoff != nil {
		// The handoff publishes an unclaimed first final before Done is visible.
		// It requires neither transaction lock while the TU is unavailable.
		<-tx.finalHandoff
	}
	close(tx.done)
	// A slow TU may install its ACK handler after Timer M. It still owns
	// any responses that arrived while the transaction was Accepted.
	tx.onRetransmission = nil
	if tx.timer_m != nil {
		tx.timer_m.Stop()
		tx.timer_m = nil
	}
	onterm := tx.onTerminate

	if tx.timer_a != nil {
		tx.timer_a.Stop()
		tx.timer_a = nil
	}
	if tx.timer_b != nil {
		tx.timer_b.Stop()
		tx.timer_b = nil
	}
	if tx.timer_d != nil {
		tx.timer_d.Stop()
		tx.timer_d = nil
	}
	tx.mu.Unlock()
	// Maybe there is better way
	if onterm != nil {
		onterm(tx.key, err)
	}

	if _, err := tx.conn.TryClose(); err != nil {
		tx.log.Info("Closing connection returned error", "error", err, "tx", tx.Key())
	}
	tx.log.Debug("Client transaction destroyed", "tx", tx.Key())
	return true
}
