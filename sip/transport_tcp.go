package sip

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// TCP transport implementation
type TransportTCP struct {
	transport       string
	parser          *Parser
	log             *slog.Logger
	connectionReuse bool
	readFilter      TransportReadFilter

	// ReadTimeout limits how long a TCP or TLS connection may block waiting
	// for data. It is copied when the connection is created. A non-positive
	// value disables the timeout.
	ReadTimeout time.Duration

	// WriteTimeout sets the TCP or TLS socket deadline relative to entry into
	// Write. A queued write checks for expiry when it acquires the write lock.
	// A socket write error closes the shared connection, except for a deadline
	// exceeded with no bytes written on a plain TCP socket.
	// The timeout is copied when the connection is created. A non-positive
	// value disables the timeout.
	WriteTimeout time.Duration

	// PriorityWrites enables bounded priority queues on outgoing plain TCP.
	PriorityWrites bool
	// AllowRetirement tracks physical ownership and permits graceful retirement.
	AllowRetirement bool
	// UserTimeoutMS is the optional Linux TCP_USER_TIMEOUT for outgoing sockets.
	UserTimeoutMS int

	pool *ConnectionPool

	DialerCreate func(laddr net.Addr) net.Dialer

	onConnClose func(conn Connection)
}

var nextTCPConnID atomic.Uint64

func (t *TransportTCP) newConnection(conn net.Conn, refcount int) *TCPConnection {
	return &TCPConnection{
		Conn:         conn,
		connID:       nextTCPConnID.Add(1),
		readTimeout:  t.ReadTimeout,
		writeTimeout: t.WriteTimeout,
		refcount:     refcount,
	}
}

func (t *TransportTCP) init(par *Parser) {
	t.parser = par
	t.pool = newConnectionPool()
	t.transport = "TCP"
	if t.log == nil {
		t.log = DefaultLogger()
	}
	if t.DialerCreate == nil {
		t.DialerCreate = func(laddr net.Addr) net.Dialer {
			return net.Dialer{
				Timeout:   1 * time.Minute,
				LocalAddr: laddr,
			}
		}
	}
}

func (t *TransportTCP) String() string {
	return "Transport<TCP>"
}

func (t *TransportTCP) Network() string {
	// return "tcp"
	return t.transport
}

func (t *TransportTCP) Close() error {
	// return t.connections.Done()
	return t.pool.Clear()
}

// Serve is direct way to provide conn on which this worker will listen
func (t *TransportTCP) Serve(l net.Listener, handler MessageHandler) error {
	t.log.Debug("begin listening on", "network", t.Network(), "laddr", l.Addr().String())
	for {
		conn, err := l.Accept()
		if err != nil {
			t.log.Debug("Fail to accept conenction", "error", err)
			return err
		}
		t.initConnection(conn, conn.RemoteAddr().String(), handler)
	}
}

func (t *TransportTCP) GetConnection(addr string) Connection {
	c := t.pool.Get(addr)
	return c
}

func (t *TransportTCP) CreateConnection(ctx context.Context, laddr Addr, raddr Addr, handler MessageHandler) (Connection, error) {
	// We are letting transport layer to resolve our address
	// raddr, err := net.ResolveTCPAddr("tcp", addr)
	// if err != nil {
	// 	return nil, err
	// }
	// We do singleflight if laddr is required or connection reuse
	conn, err := t.pool.addSingleflight(ctx, raddr, laddr, t.connectionReuse, false, func() (Connection, error) {
		tladdr, err := laddr.tcpLocalAddr()
		if err != nil {
			return nil, err
		}

		traddr := &net.TCPAddr{
			IP:   raddr.IP,
			Port: raddr.Port,
		}

		addr := traddr.String()
		t.log.Debug("Dialing new connection", "raddr", addr)

		d := t.DialerCreate(tladdr)
		if t.UserTimeoutMS > 0 {
			setTCPUserTimeout(&d, t.UserTimeoutMS)
		}

		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("%s dial err=%w", t, err)
		}

		// if err := conn.SetKeepAlive(true); err != nil {
		// 	return nil, fmt.Errorf("%s keepalive err=%w", t, err)
		// }

		// if err := conn.SetKeepAlivePeriod(30 * time.Second); err != nil {
		// 	return nil, fmt.Errorf("%s keepalive period err=%w", t, err)
		// }

		t.log.Debug("New connection", "raddr", raddr)
		c := t.newConnection(conn, 2+TransportIdleConnection) // 1 returning + 1 reading + Idle
		if t.AllowRetirement {
			c.owner = t
		}
		if t.PriorityWrites {
			c.priorityWriteMu = &tcpPriorityWriteGate{}
		}

		go t.readConnection(c, c.LocalAddr().String(), c.RemoteAddr().String(), handler)
		return c, nil
	})
	if err != nil {
		return nil, err
	}

	c := conn.(*TCPConnection)
	return c, nil
}

func (t *TransportTCP) initConnection(conn net.Conn, raddr string, handler MessageHandler) Connection {
	// // conn.SetKeepAlive(true)
	// conn.SetKeepAlivePeriod(3 * time.Second)
	laddr := conn.LocalAddr().String()
	t.log.Debug("New connection", "raddr", raddr)
	c := t.newConnection(conn, 1+TransportIdleConnection)
	t.pool.Add(raddr, c)
	go t.readConnection(c, laddr, raddr, handler)
	return c
}

// This should performe better to avoid any interface allocation
func (t *TransportTCP) readConnection(conn *TCPConnection, laddr string, raddr string, handler MessageHandler) {
	if conn.owner != nil {
		dispatch := handler
		handler = func(msg Message) {
			switch m := msg.(type) {
			case *Request:
				m.receivedTCP = conn
			case *Response:
				m.receivedTCP = conn
			}
			dispatch(msg)
		}
	}
	buf := make([]byte, TransportBufferReadSize)
	defer func() {
		if err := t.pool.CloseAndDelete(conn, raddr); err != nil {
			t.log.Warn("connection pool not clean cleanup", "error", err)
		}
	}()
	defer func() {
		if t.onConnClose != nil {
			t.onConnClose(conn)
		}
	}()

	// Create stream parser context
	par := t.parser.NewSIPStream()

	for {
		num, err := conn.Read(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
				t.log.Debug("connection was closed", "error", err)
				return
			}

			t.log.Error("Read error", "error", err)
			return
		}

		data := buf[:num]
		if len(bytes.Trim(data, "\x00")) == 0 {
			continue
		}

		if t.readFilter != nil {
			filtered, err := t.readFilter(TransportReadProps{
				Transport:  t.Network(),
				LocalAddr:  conn.LocalAddr(),
				RemoteAddr: conn.RemoteAddr(),
			}, data)
			if err != nil {
				t.log.Error("Read filter error", "laddr", laddr, "raddr", raddr, "error", err)
				return
			}
			if len(filtered) == 0 {
				continue
			}
			data = filtered
		}

		// Check is keep alive
		datalen := len(data)
		// RFC 5626 section 3.5.1 puts a keep alive between messages. A read is
		// whatever TCP chose to deliver, so a CRLF ending a line of a message can
		// arrive alone; only an idle parser can be between messages.
		if datalen <= 4 && par.state == stateStartLine && par.Buffer().Len() == 0 {
			// One or 2 CRLF
			// https://datatracker.ietf.org/doc/html/rfc5626#section-3.5.1
			if len(bytes.Trim(data, "\r\n")) == 0 {
				t.log.Debug("Keep alive CRLF received")
				if datalen == 4 {
					// 2 CRLF is ping
					if _, err := conn.writeContext(context.Background(), data[:2], true); err != nil {
						if errors.Is(err, ErrWriteQueueFull) || errors.Is(err, ErrWriteQueueTimeout) {
							t.log.Debug("TCP keepalive pong expired in write queue", "error", err)
							continue
						}
						t.log.Error("Failed to pong keep alive", "error", err)
						return
					}
				}
				continue
			}
		}

		// TODO fallback to parseFull if message size limit is set

		// t.log.Debug().Str("raddr", raddr).Str("data", string(data)).Msg("new message")
		if err := t.parseStream(par, data, raddr, handler); err != nil {
			// A framing error leaves no message boundary to resync on, so close the connection.
			return
		}
	}
}

func (t *TransportTCP) parseStream(par *ParserStream, data []byte, src string, handler MessageHandler) error {
	err := par.ParseSIPStream(data, func(msg Message) {
		msg.SetTransport(t.Network())
		msg.SetSource(src)
		handler(msg)
	})

	if err != nil {
		if err == ErrParseSipPartial {
			return nil
		}
		t.log.Error("failed to parse", "error", err, "data", string(data))
		return err
	}
	return nil
}

type TCPConnection struct {
	net.Conn
	connID uint64
	owner  *TransportTCP

	addressOnce sync.Once
	localText   string
	remoteText  string

	readTimeout  time.Duration
	writeTimeout time.Duration

	writeMu         socketWriteGate
	priorityWriteMu *tcpPriorityWriteGate
	writeAborted    atomic.Bool
	writers         atomic.Int32 // Includes the socket writer and callers waiting for its gate.
	lastSlowWrite   atomic.Int64 // Unix nanoseconds, only for this physical connection.

	mu        sync.RWMutex
	refcount  int
	retiring  atomic.Bool
	idleBase  int
	idleClose *time.Timer
}

func (c *TCPConnection) isWriteAborted() bool {
	return c.writeAborted.Load()
}

func (c *TCPConnection) socketAddresses() (local, remote string) {
	if c.connID == 0 {
		return c.Conn.LocalAddr().String(), c.Conn.RemoteAddr().String()
	}
	// The endpoints stay fixed for the lifetime of a managed stream.
	c.addressOnce.Do(func() {
		c.localText, c.remoteText = c.Conn.LocalAddr().String(), c.Conn.RemoteAddr().String()
	})
	return c.localText, c.remoteText
}

func (c *TCPConnection) Ref(i int) int {
	c.mu.Lock()
	c.refcount += i
	if i > 0 {
		c.cancelRetiredCloseLocked()
	}
	ref := c.refcount
	c.mu.Unlock()
	if logger := DefaultLogger(); logger.Enabled(context.Background(), slog.LevelDebug) {
		local, remote := c.socketAddresses()
		logger.Debug("TCP reference increment", "ip", local, "dst", remote, "ref", ref)
	}
	return ref
}

func (c *TCPConnection) Close() error {
	c.mu.Lock()
	c.refcount = 0
	if c.idleClose != nil {
		c.idleClose.Stop()
		c.idleClose = nil
	}
	// A pool shutdown can precede the reader's final TryClose.
	// The closed stream can no longer be borrowed for another transaction.
	alreadyClosed := c.writeAborted.Swap(true)
	c.mu.Unlock()
	if alreadyClosed {
		return nil
	}
	if logger := DefaultLogger(); logger.Enabled(context.Background(), slog.LevelDebug) {
		local, remote := c.socketAddresses()
		logger.Debug("TCP doing hard close", "ip", local, "dst", remote, "ref", 0)
	}
	return c.Conn.Close()
}

func (c *TCPConnection) TryClose() (int, error) {
	c.mu.Lock()
	if c.refcount == 0 && c.isWriteAborted() {
		c.mu.Unlock()
		return 0, nil
	}
	c.refcount--
	ref := c.refcount
	// Publish terminal state before another pool borrower can take a reference.
	closeSocket := ref == 0 && !c.writeAborted.Swap(true)
	c.scheduleRetiredCloseLocked()
	c.mu.Unlock()
	logger := DefaultLogger()
	debug := logger.Enabled(context.Background(), slog.LevelDebug)
	if debug {
		local, remote := c.socketAddresses()
		logger.Debug("TCP reference decrement", "ip", local, "dst", remote, "ref", ref)
	}
	if ref > 0 {
		return ref, nil
	}

	if ref < 0 {
		local, remote := c.socketAddresses()
		logger.Warn("TCP ref went negative", "ip", local, "dst", remote, "ref", ref)
		return 0, nil
	}

	if debug {
		local, remote := c.socketAddresses()
		logger.Debug("TCP closing", "ip", local, "dst", remote, "ref", ref)
	}
	if closeSocket {
		return ref, c.Conn.Close()
	}
	return ref, nil
}

func (c *TCPConnection) Read(b []byte) (n int, err error) {
	if c.readTimeout > 0 {
		if err := c.Conn.SetReadDeadline(time.Now().Add(c.readTimeout)); err != nil {
			return 0, err
		}
	}

	// Some debug hook. TODO move to proper way
	n, err = c.Conn.Read(b)
	if SIPDebug {
		local, remote := c.socketAddresses()
		logSIPRead("TCP", local, remote, b[:n])
	}
	return n, err
}

func (c *TCPConnection) Write(b []byte) (int, error) {
	return c.writeContext(context.Background(), b, false)
}

func (c *TCPConnection) writeContext(ctx context.Context, b []byte, high bool) (int, error) {
	if c.isWriteAborted() {
		return 0, requestWriteError(false, net.ErrClosed)
	}

	var deadline time.Time
	if c.writeTimeout > 0 {
		deadline = time.Now().Add(c.writeTimeout)
	}
	n, err := c.writeSocketContext(ctx, b, deadline, high)
	if SIPDebug && n > 0 {
		local, remote := c.socketAddresses()
		logSIPWrite("TCP", local, remote, b[:n])
	}
	return n, err
}

func (c *TCPConnection) writeSocket(b []byte, deadline time.Time) (int, error) {
	return c.writeSocketContext(context.Background(), b, deadline, false)
}

func (c *TCPConnection) writeSocketContext(ctx context.Context, b []byte, deadline time.Time, high bool) (int, error) {
	c.writers.Add(1)
	defer c.writers.Add(-1)
	trace := requestWriteTrace(ctx)
	var queued time.Time
	if trace != nil {
		trace.LocalAddr, trace.RemoteAddr = c.socketAddresses()
		trace.Stage, queued = "write_queue", time.Now()
	}
	var err error
	if c.priorityWriteMu != nil {
		queueDeadline := deadline
		if trace != nil && trace.QueueTimeout > 0 && !high {
			limit := queued.Add(trace.QueueTimeout)
			if deadline.IsZero() || limit.Before(deadline) {
				queueDeadline = limit
			}
		}
		err = c.priorityWriteMu.acquire(ctx, high, queueDeadline)
	} else {
		err = c.writeMu.acquire(ctx)
	}
	if trace != nil {
		trace.Queue = time.Since(queued)
	}
	if err != nil {
		return 0, requestWriteError(false, err)
	}
	if c.priorityWriteMu != nil {
		defer c.priorityWriteMu.release()
	} else {
		defer c.writeMu.release()
	}
	if c.isWriteAborted() {
		return 0, requestWriteError(false, net.ErrClosed)
	}
	if trace != nil {
		trace.Stage = "socket_write"
	}
	cleanup, err := setRequestWriteDeadline(ctx, c.Conn, deadline)
	if err != nil {
		return 0, requestWriteError(false, err)
	}
	defer cleanup()

	started := time.Now()
	n, err := c.Conn.Write(b)
	elapsed := time.Since(started)
	if elapsed >= 100*time.Millisecond || err != nil {
		c.lastSlowWrite.Store(time.Now().UnixNano())
	}
	if trace != nil {
		trace.BytesWritten, trace.Socket = n, elapsed
	}
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	if err != nil {
		// Only a known plaintext socket can safely reuse a timed-out write
		// that made no progress. TLS may have written part of a record.
		_, plainTCP := c.Conn.(*net.TCPConn)
		err = socketWriteCause(ctx, err)
		if plainTCP && n == 0 && errors.Is(err, os.ErrDeadlineExceeded) {
			return n, requestWriteError(false, err)
		}
		// A failed write can leave an incomplete SIP message in the stream.
		c.writeAborted.Store(true)
		abortStreamWrite(c.Conn)
		err = requestWriteError(n > 0 || !plainTCP, err)
	}
	return n, err
}

func (c *TCPConnection) WriteMsg(msg Message) error {
	return c.WriteMsgContext(context.Background(), msg)
}

func (c *TCPConnection) WriteMsgContext(ctx context.Context, msg Message) error {
	if c.isWriteAborted() {
		return fmt.Errorf("conn %s write err=%w", c.RemoteAddr().String(), requestWriteError(false, net.ErrClosed))
	}
	var b []byte
	var high bool
	if msg != nil {
		buf := bufPool.Get().(*bytes.Buffer)
		defer bufPool.Put(buf)
		buf.Reset()
		msg.StringWrite(buf)
		b = buf.Bytes()
		if c.priorityWriteMu != nil {
			if seq := msg.CSeq(); seq != nil {
				switch seq.MethodName {
				case ACK, BYE, CANCEL, PRACK:
					high = true
				}
			}
		}
	}

	n, err := c.writeContext(ctx, b, high)
	if err != nil {
		return fmt.Errorf("conn %s write err=%w", c.RemoteAddr().String(), err)
	}

	if n == 0 {
		return requestWriteError(false, errors.New("wrote 0 bytes"))
	}

	return nil
}
