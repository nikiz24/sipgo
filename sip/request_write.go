package sip

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"
)

// RequestWriteTrace records synchronous transaction startup or a direct write.
// The caller owns one trace per request and reads it after the operation returns.
type RequestWriteTrace struct {
	Stage                     string
	Connection, Queue, Socket time.Duration
	BytesWritten              int
	QueueTimeout              time.Duration // Optional limit before a priority TCP write starts.
	LocalAddr, RemoteAddr     string
	ConnID                    uint64
	OnConnectionBound         func(connID uint64, localAddr, remoteAddr string)
}

type requestWriteTraceKey struct{}

func WithRequestWriteTrace(ctx context.Context, trace *RequestWriteTrace) context.Context {
	return context.WithValue(ctx, requestWriteTraceKey{}, trace)
}

func requestWriteTrace(ctx context.Context) *RequestWriteTrace {
	trace, _ := ctx.Value(requestWriteTraceKey{}).(*RequestWriteTrace)
	return trace
}

// WithRequestConnectionObserver adds a binding callback to the caller's
// existing write trace, or creates a trace for this request.
func WithRequestConnectionObserver(ctx context.Context, observe func(uint64, string, string)) context.Context {
	trace := requestWriteTrace(ctx)
	if trace == nil {
		return WithRequestWriteTrace(ctx, &RequestWriteTrace{OnConnectionBound: observe})
	}
	trace.OnConnectionBound = observe
	return ctx
}

// ErrRequestNotWritten marks a request write failure before any
// SIP bytes were submitted. ErrRequestWriteUncertain marks a partial stream
// write or a transport that cannot confirm how much reached the socket.
var (
	ErrRequestNotWritten     = errors.New("request not written")
	ErrRequestWriteUncertain = errors.New("request delivery uncertain")
)

type requestWriteFailure struct {
	cause  error
	marker error
}

func (e *requestWriteFailure) Error() string        { return e.cause.Error() }
func (e *requestWriteFailure) Unwrap() error        { return e.cause }
func (e *requestWriteFailure) Is(target error) bool { return target == e.marker }

func requestWriteError(uncertain bool, cause error) error {
	marker := ErrRequestNotWritten
	if uncertain {
		marker = ErrRequestWriteUncertain
	}
	return &requestWriteFailure{cause: cause, marker: marker}
}

// A context interrupts an active write through the socket deadline. Keep the
// socket error so callers can inspect both the transport and context causes.
func socketWriteCause(ctx context.Context, err error) error {
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		return err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		cause := context.Cause(ctx)
		if cause != nil && cause != ctxErr {
			return errors.Join(err, ctxErr, cause)
		}
		return errors.Join(err, ctxErr)
	}
	// A socket deadline and the context timer can expire in either order.
	if limit, ok := ctx.Deadline(); ok && !time.Now().Before(limit) {
		return errors.Join(err, context.DeadlineExceeded)
	}
	return err
}

// Every writer on a socket uses this gate, including protocol control frames.
// A canceled caller can leave the queue while another write is still blocked.
type socketWriteGate struct {
	once  sync.Once
	token chan struct{}
}

func (g *socketWriteGate) acquire(ctx context.Context) error {
	g.once.Do(func() { g.token = make(chan struct{}, 1) })
	select {
	case g.token <- struct{}{}:
		if err := ctx.Err(); err != nil {
			g.release()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (g *socketWriteGate) release() { <-g.token }

// The writer holds the socket gate until cleanup finishes. A cancellation
// callback can only interrupt this write and cannot set the next one's deadline.
func setRequestWriteDeadline(ctx context.Context, socket interface{ SetWriteDeadline(time.Time) error }, deadline time.Time) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit, ok := ctx.Deadline(); ok && (deadline.IsZero() || limit.Before(deadline)) {
		deadline = limit
	}
	if !deadline.IsZero() {
		if !time.Now().Before(deadline) {
			if ctxDeadline, ok := ctx.Deadline(); ok && !time.Now().Before(ctxDeadline) {
				return nil, context.DeadlineExceeded
			}
			return nil, os.ErrDeadlineExceeded
		}
		if err := socket.SetWriteDeadline(deadline); err != nil {
			return nil, err
		}
	}
	if ctx.Done() == nil {
		return func() {}, nil
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { defer close(done); _ = socket.SetWriteDeadline(time.Now()) })
	return func() {
		if !stop() {
			<-done
		}
		_ = socket.SetWriteDeadline(time.Time{})
	}, nil
}
