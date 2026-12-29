package cronet

import (
	"net"

	"golang.org/x/sys/unix"
)

// something was sent on the connection, or it is not known
func sent(c *net.TCPConn) bool {
	yes := true
	raw, err := c.SyscallConn()
	if err != nil {
		return yes
	}
	raw.Control(func(fd uintptr) {
		info, err := unix.GetsockoptTCPConnectionInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_CONNECTION_INFO)
		const established = 4 // TCPS_ESTABLISHED of netinet/tcp_fsm.h
		yes = err != nil || info.State != established || info.Txbytes > 0 || info.Snd_sbbytes > 0
	})
	return yes
}
