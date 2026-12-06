package sip

import (
	"context"
	"net"
	"syscall"
)

// Linux UAPI linux/tcp.h. The standard syscall package omits this constant.
const tcpUserTimeout = 18

func setTCPUserTimeout(dialer *net.Dialer, milliseconds int) {
	controlContext, control := dialer.ControlContext, dialer.Control
	dialer.ControlContext = func(ctx context.Context, network, address string, conn syscall.RawConn) error {
		switch {
		case controlContext != nil:
			if err := controlContext(ctx, network, address, conn); err != nil {
				return err
			}
		case control != nil:
			if err := control(network, address, conn); err != nil {
				return err
			}
		}
		var socketErr error
		if err := conn.Control(func(fd uintptr) {
			socketErr = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, milliseconds)
		}); err != nil {
			return err
		}
		return socketErr
	}
}
