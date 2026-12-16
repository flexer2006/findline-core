//go:build linux

package platform

import (
	"context"
	"fmt"
	"net"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

const (
	defaultKeepAliveIdle     = 60 * time.Second
	defaultKeepAliveInterval = 10 * time.Second
	defaultKeepAliveCount    = 3
)

func NewListenConfig() net.ListenConfig {
	return net.ListenConfig{
		KeepAliveConfig: net.KeepAliveConfig{
			Enable:   true,
			Idle:     defaultKeepAliveIdle,
			Interval: defaultKeepAliveInterval,
			Count:    defaultKeepAliveCount,
		},
		Control: func(_, _ string, c syscall.RawConn) error {
			var controlErr error
			err := c.Control(func(fd uintptr) {
				intFd := int(fd)
				if err := unix.SetsockoptInt(intFd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
					controlErr = fmt.Errorf("set SO_REUSEADDR: %w", err)
					return
				}
			})
			if err != nil {
				return err
			}
			return controlErr
		},
	}
}

func Listen(ctx context.Context, network, address string) (net.Listener, error) {
	lc := NewListenConfig()
	return lc.Listen(ctx, network, address)
}
