package sip

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"time"
)

type Connection interface {
	// LocalAddr used for connection
	LocalAddr() net.Addr
	// WriteMsg marshals message and sends to socket
	WriteMsg(msg Message) error
	// Reference of connection can be increased/decreased to prevent closing to earlyss
	Ref(i int) int
	// Close decreases reference and if ref = 0 closes connection. Returns last ref. If 0 then it is closed
	TryClose() (int, error)

	Close() error
}

// writeAbortState lets the pool skip closed sockets and streams with a failed write.
type writeAbortState interface {
	isWriteAborted() bool
}

const poolBorrowAttempts = 2

var bufPool = sync.Pool{
	New: func() interface{} {
		// The Pool's New function should generally only return pointer
		// types, since a pointer can be put into the return interface
		// value without an allocation:
		b := new(bytes.Buffer)
		// b.Grow(2048)
		return b
	},
}

// ConnectionPool stores connections by remote address. Pools for unconnected
// sockets can also index by local address. Obtain the live pool through TransportLayer.Pool.
type ConnectionPool struct {
	// TODO consider sync.Map way with atomic checks to reduce mutex contention
	mu      sync.RWMutex
	m       map[string]Connection
	flights map[string]*connectionDial
	retired map[string]*TCPConnection
}

type connectionDial struct {
	done          chan struct{}
	conn          Connection
	err           error
	waiters       int
	ownerCanceled bool
}

// TCPConnectionID reports the physical connection currently pooled for a peer
// without borrowing a reference.
func (p *ConnectionPool) TCPConnectionID(addr string) uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if conn, ok := p.m[addr].(*TCPConnection); ok && !conn.isWriteAborted() {
		return conn.connID
	}
	return 0
}

// TCPWritePressure snapshots the pooled outgoing connection for an unbound
// client. An active dial counts as one waiting writer. The caller supplies the
// recovery window for a socket write that failed or took at least 100ms.
// Looking up an unused peer creates no pool state and acquires no references.
func (p *ConnectionPool) TCPWritePressure(addr string, slowSince time.Time) (writers int, slow bool) {
	p.mu.RLock()
	c, _ := p.m[addr].(*TCPConnection)
	if c == nil || c.isWriteAborted() {
		var unbound Addr
		dialing := p.flights[unbound.String()+addr] != nil
		p.mu.RUnlock()
		if dialing {
			return 1, false
		}
		return 0, false
	}
	p.mu.RUnlock()
	return int(c.writers.Load()), c.lastSlowWrite.Load() > slowSince.UnixNano()
}

// The owner dials inline with its own context. Other callers wait for its
// result or leave immediately when their own context ends. A surviving caller
// can start a fresh dial if the owner's context expired. A successful dial
// transfers one owned reference to each caller, including the owner.
func (p *ConnectionPool) dialOnce(ctx context.Context, key string, dial func() (Connection, error)) (Connection, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		p.mu.Lock()
		flight := p.flights[key]
		if flight == nil {
			if p.flights == nil {
				p.flights = make(map[string]*connectionDial)
			}
			flight = &connectionDial{done: make(chan struct{}), err: net.ErrClosed}
			p.flights[key] = flight
			p.mu.Unlock()
			defer func() {
				p.mu.Lock()
				// Give each joined waiter its own reference before the owner can release its own.
				if flight.conn != nil && flight.waiters > 0 {
					flight.conn.Ref(flight.waiters)
				}
				delete(p.flights, key)
				close(flight.done)
				p.mu.Unlock()
			}()
			flight.conn, flight.err = dial()
			if cause := ctx.Err(); cause != nil {
				flight.ownerCanceled = errors.Is(flight.err, cause)
			}
			return flight.conn, flight.err
		}
		flight.waiters++
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			p.mu.Lock()
			published := p.flights[key] != flight
			if !published {
				flight.waiters--
			}
			p.mu.Unlock()
			if published && flight.conn != nil {
				_, _ = flight.conn.TryClose()
			}
			return nil, ctx.Err()
		case <-flight.done:
			if flight.ownerCanceled {
				continue
			}
			return flight.conn, flight.err
		}
	}
}

func newConnectionPool() *ConnectionPool {
	p := &ConnectionPool{}
	p.init()
	return p
}

func (p *ConnectionPool) init() {
	p.m = make(map[string]Connection)
}

func (p *ConnectionPool) addSingleflight(ctx context.Context, raddr Addr, laddr Addr, reuse, reuseByLocalAddr bool, do func() (Connection, error)) (Connection, error) {
	a := raddr.String()

	if laddr.Port > 0 || reuse {
		laddrStr := laddr.String()
		key := a
		if reuseByLocalAddr && laddr.Port > 0 {
			key = laddrStr
		}
		lookup := func() Connection {
			c := p.getUnref(key)
			if c != nil && matchesLocalAddr(c, laddr) && tryBorrowConnection(c) {
				return c
			}
			return nil
		}
		reuseOrDial := func() (Connection, error) {
			if c := lookup(); c != nil {
				return c, nil
			}
			c, err := do()
			if err != nil {
				return nil, err
			}
			p.mu.Lock()
			p.m[a] = c
			if reuseByLocalAddr {
				p.m[c.LocalAddr().String()] = c
			}
			p.mu.Unlock()
			return c, nil
		}
		for range poolBorrowAttempts {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			c := lookup()
			if c == nil {
				var err error
				c, err = p.dialOnce(ctx, laddrStr+a, reuseOrDial)
				if err != nil {
					return nil, err
				}
			}
			if err := ctx.Err(); err != nil {
				_, _ = c.TryClose()
				return nil, err
			}
			if canBorrowConnection(c) {
				return c, nil
			}
			_, _ = c.TryClose()
		}
		return nil, net.ErrClosed
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c, err := do()
	if err != nil {
		return nil, err
	}

	if c.Ref(0) < 1 {
		c.Ref(1) // Make 1 reference count by default
	}
	p.mu.Lock()
	p.m[a] = c
	if reuseByLocalAddr {
		p.m[c.LocalAddr().String()] = c
	}
	p.mu.Unlock()
	if err := ctx.Err(); err != nil {
		_, _ = c.TryClose()
		return nil, err
	}
	return c, nil
}

func (p *ConnectionPool) Add(a string, c Connection) {
	// TODO how about multi connection support for same remote address
	// We can then check ref count

	if c.Ref(0) < 1 {
		c.Ref(1) // Make 1 reference count by default
	}
	p.mu.Lock()
	p.m[a] = c
	p.mu.Unlock()
}

// Getting connection pool increases reference
// Make sure you TryClose after finish
func (p *ConnectionPool) Get(a string) Connection {
	for range poolBorrowAttempts {
		c := p.getUnref(a)
		if c == nil {
			return nil
		}
		if tryBorrowConnection(c) {
			return c
		}
	}
	return nil
}

func tryBorrowConnection(c Connection) bool {
	c.Ref(1)
	if !canBorrowConnection(c) {
		_, _ = c.TryClose()
		return false
	}
	return true
}

func canBorrowConnection(c Connection) bool {
	tcp, plain := c.(*TCPConnection)
	return !connectionWriteAborted(c) && (!plain || !tcp.retiring.Load())
}

// A zero port permits any source port. An explicit source IP still selects the interface.
func matchesLocalAddr(c Connection, requested Addr) bool {
	if requested.IP == nil && requested.Hostname != "" {
		return false
	}
	if requested.IP == nil && requested.Port == 0 {
		return true
	}
	var ip net.IP
	var port int
	switch local := c.LocalAddr().(type) {
	case *net.TCPAddr:
		ip, port = local.IP, local.Port
	case *net.UDPAddr:
		ip, port = local.IP, local.Port
	default:
		host, p, err := ParseAddr(local.String())
		if err != nil {
			return false
		}
		ip, port = net.ParseIP(host), p
	}
	return (requested.IP == nil || requested.IP.IsUnspecified() || requested.IP.Equal(ip)) &&
		(requested.Port == 0 || requested.Port == port)
}

func connectionWriteAborted(c Connection) bool {
	stream, ok := c.(writeAbortState)
	return ok && stream.isWriteAborted()
}

func (p *ConnectionPool) getUnref(a string) (c Connection) {
	p.mu.RLock()
	c, exists := p.m[a]
	p.mu.RUnlock()
	if !exists || connectionWriteAborted(c) {
		return nil
	}
	return c
}

// CloseAndDelete closes c and removes addr only if it still refers to c.
// A replacement connection registered at addr is left in the pool.
func (p *ConnectionPool) CloseAndDelete(c Connection, addr string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deleteIfCurrentLocked(addr, c)
	if old := p.retired[addr]; old != nil && old == c {
		delete(p.retired, addr)
	}
	ref, _ := c.TryClose() // Be nice. Saves from double closing
	if ref > 0 {
		return c.Close()
	}
	return nil
}

// Delete removes addr regardless of which connection it refers to.
func (p *ConnectionPool) Delete(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.m, addr)
}

// DeleteMultiple removes the addresses regardless of which connections they refer to.
func (p *ConnectionPool) DeleteMultiple(addrs []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, a := range addrs {
		delete(p.m, a)
	}
}

func (p *ConnectionPool) deleteExact(addr string, c Connection) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deleteIfCurrentLocked(addr, c)
}

func (p *ConnectionPool) deleteExactN(addrs []string, c Connection) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, addr := range addrs {
		p.deleteIfCurrentLocked(addr, c)
	}
}

// deleteIfCurrentLocked requires p.mu to be held for writing.
func (p *ConnectionPool) deleteIfCurrentLocked(addr string, c Connection) {
	if p.m[addr] == c {
		delete(p.m, addr)
	}
}

// Clear will clear all connection from pool and close them
func (p *ConnectionPool) Clear() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	defer func() {
		// Remove all
		p.m = make(map[string]Connection)
		p.retired = nil
	}()

	var werr error
	for _, c := range p.m {
		if c.Ref(0) <= 0 {
			continue
		}
		werr = errors.Join(werr, c.Close())
	}
	for _, c := range p.retired {
		werr = errors.Join(werr, c.Close())
	}
	return werr
}

// Size returns the number of address entries in the pool. A connection may
// occupy more than one entry.
func (p *ConnectionPool) Size() int {
	p.mu.RLock()
	l := len(p.m)
	p.mu.RUnlock()
	return l
}
