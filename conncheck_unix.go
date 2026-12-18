//go:build unix && !aix

package valkey

import (
	"net"
	"syscall"
)

// idleCheck peeks at the socket of an idle connection without blocking or
// allocating. It is built once per pipe, so broken costs one recv syscall.
type idleCheck struct {
	rc   syscall.RawConn
	peek func(fd uintptr)
	bad  bool
}

// newIdleCheck returns nil for a net.Conn that does not expose its socket.
func newIdleCheck(conn net.Conn) *idleCheck {
	if c, ok := conn.(interface{ NetConn() net.Conn }); ok { // *tls.Conn
		conn = c.NetConn()
	}
	sc, ok := conn.(syscall.Conn)
	if !ok {
		return nil
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return nil
	}
	c := &idleCheck{rc: rc}
	c.peek = func(fd uintptr) {
		var buf [1]byte
		_, _, err := syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		// Only EAGAIN means nothing has arrived. No error means EOF, when the
		// peer closed the connection, or data an idle connection should not
		// have: a stale reply, or a TLS alert sent before the close. Any other
		// error is a reset or a closed socket.
		c.bad = err != syscall.EAGAIN && err != syscall.EWOULDBLOCK
	}
	return c
}

// broken reports whether the peer closed or reset the connection, or data is
// waiting on it. Control ignores deadlines, so an expired one left by the
// last command does not matter.
func (c *idleCheck) broken() bool {
	if c == nil {
		return false
	}
	if err := c.rc.Control(c.peek); err != nil {
		return true
	}
	return c.bad
}
