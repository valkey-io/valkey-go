//go:build unix && !aix

package valkey

import (
	"crypto/tls"
	"net"
	"syscall"
)

// connBroken peeks at the socket of an idle connection without blocking, and
// reports whether the peer closed or reset it, or data is waiting on it.
// SyscallConn is called on the concrete types, so the compiler inlines it and
// devirtualizes Control: nothing escapes, and the check does not allocate.
// Control ignores deadlines, so an expired one left by the last command does
// not matter. Connections of other types are not checked.
func connBroken(conn net.Conn) (bad bool) {
	if c, ok := conn.(*tls.Conn); ok {
		conn = c.NetConn()
	}
	var rc syscall.RawConn
	var err error
	switch c := conn.(type) {
	case *net.TCPConn:
		rc, err = c.SyscallConn()
	case *net.UnixConn:
		rc, err = c.SyscallConn()
	default:
		return false
	}
	if err != nil {
		return true
	}
	if err = rc.Control(func(fd uintptr) {
		var buf [1]byte
		_, _, err := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		// Only EAGAIN means nothing has arrived. No error means EOF, when the
		// peer closed the connection, or data an idle connection should not
		// have: a stale reply, or a TLS alert sent before the close. Any other
		// error is a reset or a closed socket.
		bad = err != syscall.EAGAIN && err != syscall.EWOULDBLOCK
	}); err != nil {
		return true
	}
	return bad
}
