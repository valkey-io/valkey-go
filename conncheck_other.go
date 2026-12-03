//go:build !unix || aix

package valkey

import "net"

// idleCheck is not supported here: idle connections are not checked.
type idleCheck struct{}

func newIdleCheck(net.Conn) *idleCheck { return nil }

func (*idleCheck) broken() bool { return false }
