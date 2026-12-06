package sip

import (
	"context"
	"net"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTCPUserTimeoutIsAppliedOnDial(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	address := listener.Addr().(*net.TCPAddr)
	controlRan := false
	transport := &TransportTCP{
		PriorityWrites: true,
		UserTimeoutMS:  5200,
		DialerCreate: func(local net.Addr) net.Dialer {
			return net.Dialer{LocalAddr: local, Control: func(string, string, syscall.RawConn) error {
				controlRan = true
				return nil
			}}
		},
	}
	transport.init(NewParser())
	defer transport.Close()
	conn, err := transport.CreateConnection(ctx, Addr{}, Addr{IP: address.IP, Port: address.Port}, func(Message) {})
	require.NoError(t, err)
	plain := conn.(*TCPConnection)
	require.NotNil(t, plain.priorityWriteMu)
	require.True(t, controlRan)
	raw, err := plain.Conn.(*net.TCPConn).SyscallConn()
	require.NoError(t, err)
	var applied int
	var optionErr error
	require.NoError(t, raw.Control(func(fd uintptr) {
		applied, optionErr = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout)
	}))
	require.NoError(t, optionErr)
	require.Equal(t, 5200, applied)
}
