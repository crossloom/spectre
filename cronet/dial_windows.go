package cronet

import (
	"errors"
	"net"
	"os"
	"reflect"

	"golang.org/x/sys/windows"
)

// a socket the library owns
type socket struct {
	fd   windows.Handle
	name windows.Sockaddr
}

// the library has not closed it
func (s socket) open() bool {
	name, err := windows.Getsockname(s.fd)
	return err == nil && reflect.DeepEqual(name, s.name)
}

func (s socket) close() { windows.Closesocket(s.fd) }

func duplicate(c *net.TCPConn) (socket, error) {
	// File takes the socket off the completion port of go, where the library's
	// writes would arrive otherwise
	f, err := c.File()
	if err != nil {
		return socket{}, err
	}
	defer f.Close()
	var info windows.WSAProtocolInfo
	if err := windows.WSADuplicateSocket(windows.Handle(f.Fd()), uint32(os.Getpid()), &info); err != nil {
		return socket{}, os.NewSyscallError("wsaduplicatesocket", err)
	}
	fd, err := windows.WSASocket(-1, -1, -1, &info, 0, windows.WSA_FLAG_OVERLAPPED|windows.WSA_FLAG_NO_HANDLE_INHERIT)
	if err != nil {
		return socket{}, os.NewSyscallError("wsasocket", err)
	}
	name, err := windows.Getsockname(fd)
	if err != nil {
		windows.Closesocket(fd)
		return socket{}, os.NewSyscallError("getsockname", err)
	}
	return socket{fd, name}, nil
}

// windows has no socketpair
func pair() (socket, net.Conn, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return socket{}, nil, err
	}
	defer l.Close()
	far, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		return socket{}, nil, err
	}
	defer far.Close()
	near, err := l.Accept()
	if err != nil {
		return socket{}, nil, err
	}
	if near.RemoteAddr().String() != far.LocalAddr().String() {
		near.Close()
		return socket{}, nil, errors.New("someone else connected to the socket pair")
	}
	sock, err := duplicate(far.(*net.TCPConn))
	if err != nil {
		near.Close()
	}
	return sock, near, err
}
