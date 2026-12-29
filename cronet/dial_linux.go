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
		info, err := unix.GetsockoptTCPInfo(int(fd), unix.IPPROTO_TCP, unix.TCP_INFO)
		yes = err != nil || info.State != unix.BPF_TCP_ESTABLISHED || info.Data_segs_out > 0 || info.Notsent_bytes > 0
	})
	return yes
}
