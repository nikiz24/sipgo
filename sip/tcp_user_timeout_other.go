//go:build !linux

package sip

import "net"

func setTCPUserTimeout(*net.Dialer, int) {}
