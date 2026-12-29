//go:build unix

package cronet

import (
	"net"
	"os"
	"reflect"
	"syscall"

	"golang.org/x/sys/unix"
)

// a socket the library owns
type socket struct {
	fd   int
	name unix.Sockaddr
}

func newSocket(fd int) (socket, error) {
	name, err := unix.Getsockname(fd)
	if err != nil {
		unix.Close(fd)
		return socket{}, err
	}
	return socket{fd, name}, nil
}

// the library has not closed it
func (s socket) open() bool {
	name, err := unix.Getsockname(s.fd)
	return err == nil && reflect.DeepEqual(name, s.name)
}

func (s socket) close() { unix.Close(s.fd) }

func duplicate(c *net.TCPConn) (socket, error) {
	raw, err := c.SyscallConn()
	if err != nil {
		return socket{}, err
	}
	fd := -1
	var dupErr error
	if err := raw.Control(func(from uintptr) {
		fd, dupErr = unix.FcntlInt(from, unix.F_DUPFD_CLOEXEC, 0)
	}); err != nil {
		return socket{}, err
	}
	if dupErr != nil {
		return socket{}, os.NewSyscallError("dup", dupErr)
	}
	return newSocket(fd)
}

func pair() (socket, net.Conn, error) {
	syscall.ForkLock.RLock()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err == nil {
		unix.CloseOnExec(fds[0])
		unix.CloseOnExec(fds[1])
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return socket{}, nil, os.NewSyscallError("socketpair", err)
	}
	f := os.NewFile(uintptr(fds[1]), "")
	near, err := net.FileConn(f)
	f.Close()
	if err != nil {
		unix.Close(fds[0])
		return socket{}, nil, err
	}
	sock, err := newSocket(fds[0])
	if err != nil {
		near.Close()
	}
	return sock, near, err
}
