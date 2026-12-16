//go:build linux

package platform

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func closeWithCleanup(t *testing.T, name string, closer interface{ Close() error }) {
	t.Helper()
	t.Cleanup(func() {
		if err := closer.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Errorf("close %s: %v", name, err)
		}
	})
}

func TestSocket_Listen(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name, network, address, payload string
	}{
		{
			name:    "tcp loopback listener accept and echo",
			network: "tcp",
			address: "127.0.0.1:0",
			payload: "tok_ping",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()

			ln, err := Listen(ctx, tc.network, tc.address)
			if err != nil {
				t.Fatalf("Listen failed: %v", err)
			}
			closeWithCleanup(t, "listener", ln)

			addr := ln.Addr().String()

			clientErrCh := make(chan error, 1)
			go func() {
				var d net.Dialer
				d.Timeout = 2 * time.Second
				conn, dialErr := d.DialContext(t.Context(), tc.network, addr)
				if dialErr != nil {
					clientErrCh <- dialErr
					return
				}
				_, writeErr := conn.Write([]byte(tc.payload))
				closeErr := conn.Close()
				clientErrCh <- errors.Join(writeErr, closeErr)
			}()

			serverConn, acceptErr := ln.Accept()
			if acceptErr != nil {
				t.Fatalf("Accept failed: %v", acceptErr)
			}
			closeWithCleanup(t, "serverConn", serverConn)

			buf := make([]byte, len(tc.payload))
			n, readErr := serverConn.Read(buf)
			if readErr != nil {
				t.Fatalf("Read failed: %v", readErr)
			}
			if string(buf[:n]) != tc.payload {
				t.Fatalf("Expected %q, got %q", tc.payload, string(buf[:n]))
			}

			if clientErr := <-clientErrCh; clientErr != nil {
				t.Fatalf("Client error: %v", clientErr)
			}
		})
	}
}

func TestSocketOptionsEmpiricalVerification(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	t.Cleanup(cancel)

	ln, err := Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	closeWithCleanup(t, "empirical listener", ln)

	tcpListener, ok := ln.(*net.TCPListener)
	if !ok {
		t.Fatalf("Expected *net.TCPListener, got %T", ln)
	}

	rawConn, err := tcpListener.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn failed: %v", err)
	}

	var reuseAddr int
	var controlErr error
	err = rawConn.Control(func(fd uintptr) {
		reuseAddr, controlErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEADDR)
	})
	if err != nil || controlErr != nil {
		t.Fatalf("Failed getting SO_REUSEADDR: %v / %v", err, controlErr)
	}

	done := make(chan struct{})
	clientErrCh := make(chan error, 1)
	go func() {
		var d net.Dialer
		d.Timeout = 2 * time.Second
		c, dialErr := d.DialContext(t.Context(), "tcp", ln.Addr().String())
		if dialErr != nil {
			clientErrCh <- dialErr
			return
		}
		var waitErr error
		select {
		case <-done:
		case <-t.Context().Done():
			waitErr = t.Context().Err()
		}
		closeErr := c.Close()
		if waitErr != nil {
			clientErrCh <- waitErr
			return
		}
		clientErrCh <- closeErr
	}()

	serverConn, err := ln.Accept()
	if err != nil {
		t.Fatalf("Accept failed: %v", err)
	}
	closeWithCleanup(t, "empirical serverConn", serverConn)

	tcpConn, ok := serverConn.(*net.TCPConn)
	if !ok {
		t.Fatalf("Expected *net.TCPConn, got %T", serverConn)
	}

	rawConnAccepted, err := tcpConn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn on accepted conn failed: %v", err)
	}

	var keepAlive, noDelay, keepIdle, keepIntvl, keepCnt int
	var sockOptErr error
	err = rawConnAccepted.Control(func(fd uintptr) {
		intFd := int(fd)
		if keepAlive, sockOptErr = unix.GetsockoptInt(intFd, unix.SOL_SOCKET, unix.SO_KEEPALIVE); sockOptErr != nil {
			return
		}
		if noDelay, sockOptErr = unix.GetsockoptInt(intFd, unix.IPPROTO_TCP, unix.TCP_NODELAY); sockOptErr != nil {
			return
		}
		if keepIdle, sockOptErr = unix.GetsockoptInt(intFd, unix.IPPROTO_TCP, unix.TCP_KEEPIDLE); sockOptErr != nil {
			return
		}
		if keepIntvl, sockOptErr = unix.GetsockoptInt(intFd, unix.IPPROTO_TCP, unix.TCP_KEEPINTVL); sockOptErr != nil {
			return
		}
		keepCnt, sockOptErr = unix.GetsockoptInt(intFd, unix.IPPROTO_TCP, unix.TCP_KEEPCNT)
	})
	close(done)
	if err != nil {
		t.Fatalf("Control on accepted conn failed: %v", err)
	}
	if sockOptErr != nil {
		t.Fatalf("GetsockoptInt on accepted conn failed: %v", sockOptErr)
	}

	tests := [...]struct {
		name      string
		got, want int
	}{
		{name: "SO_REUSEADDR", got: reuseAddr, want: 1},
		{name: "SO_KEEPALIVE", got: keepAlive, want: 1},
		{name: "TCP_NODELAY", got: noDelay, want: 1},
		{name: "TCP_KEEPIDLE", got: keepIdle, want: int(defaultKeepAliveIdle.Seconds())},
		{name: "TCP_KEEPINTVL", got: keepIntvl, want: int(defaultKeepAliveInterval.Seconds())},
		{name: "TCP_KEEPCNT", got: keepCnt, want: defaultKeepAliveCount},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.got != tc.want {
				t.Errorf("%s = %d; want %d", tc.name, tc.got, tc.want)
			}
		})
	}

	select {
	case clientErr := <-clientErrCh:
		if clientErr != nil {
			t.Fatalf("Client error: %v", clientErr)
		}
	case <-t.Context().Done():
		t.Fatalf("Timed out waiting for client: %v", t.Context().Err())
	}
}
