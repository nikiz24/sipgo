package sip

import "time"

const retiredTCPIdleTimeout = 5 * time.Second

func (p *ConnectionPool) HasRetiredTCP(addr string) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.retired[addr] != nil
}

// RetireTCP removes only the expected outgoing stream from new-request
// selection. At most one old stream is retained per next hop and pool.
func (p *ConnectionPool) RetireTCP(addr string, connID uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	conn, ok := p.m[addr].(*TCPConnection)
	if !ok || conn.owner == nil || conn.owner.pool != p || conn.connID != connID || p.retired[addr] != nil {
		return false
	}
	conn.mu.Lock()
	defer conn.mu.Unlock()
	if conn.isWriteAborted() {
		return false
	}
	if p.retired == nil {
		p.retired = make(map[string]*TCPConnection)
	}
	p.retired[addr] = conn
	delete(p.m, addr)
	conn.idleBase = 1 + TransportIdleConnection
	conn.retiring.Store(true)
	conn.scheduleRetiredCloseLocked()
	return true
}

// PinTCPDialog takes a reference that survives removal from the active pool.
// The caller must balance it with TryClose.
func (c *TCPConnection) PinTCPDialog() bool {
	if c == nil || c.owner == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isWriteAborted() || c.refcount <= 0 {
		return false
	}
	c.refcount++
	c.cancelRetiredCloseLocked()
	return true
}

func (c *TCPConnection) cancelRetiredCloseLocked() {
	if c.idleClose != nil {
		c.idleClose.Stop()
		c.idleClose = nil
	}
}

func (c *TCPConnection) scheduleRetiredCloseLocked() {
	if !c.retiring.Load() || c.isWriteAborted() || c.refcount > c.idleBase || c.idleClose != nil {
		return
	}
	var timer *time.Timer
	timer = time.AfterFunc(retiredTCPIdleTimeout, func() {
		c.mu.Lock()
		if c.idleClose != timer {
			c.mu.Unlock()
			return
		}
		c.idleClose = nil
		if c.refcount > c.idleBase || c.writeAborted.Swap(true) {
			c.mu.Unlock()
			return
		}
		c.refcount = 0
		c.mu.Unlock()
		_ = c.Conn.Close()
	})
	c.idleClose = timer
}
