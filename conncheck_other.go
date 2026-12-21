//go:build !unix || aix

package valkey

import "net"

// connBroken is not supported here: idle connections are not checked.
func connBroken(net.Conn) bool { return false }
