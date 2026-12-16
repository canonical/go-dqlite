package app

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"sync"
)

func (a *App) dialLocal(ctx context.Context) (net.Conn, error) {
	var dialer net.Dialer
	return dialer.DialContext(ctx, "unix", a.nodeBindAddress)
}

func (a *App) proxyExternal(acceptCh <-chan net.Conn) {
	ctx, cancel := context.WithCancel(a.ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
		close(a.proxyCh)
	}()

	for {
		var remote net.Conn
		select {
		case <-ctx.Done():
			return
		case conn, ok := <-acceptCh:
			if !ok {
				return
			}
			remote = conn
		}
		if ctx.Err() != nil {
			remote.Close()
			return
		}

		local, err := a.connectExternal(ctx, remote)
		if err != nil {
			remote.Close()
			if ctx.Err() == nil {
				a.error("set up external connection: %v", err)
			}
			continue
		}
		wg.Go(func() {
			if err := proxy(ctx, remote, local, nil); err != nil && ctx.Err() == nil {
				a.error("proxy: %v", err)
			}
		})
	}
}

func (a *App) connectExternal(ctx context.Context, remote net.Conn) (net.Conn, error) {
	// Cancel blocked header writes without changing connection deadlines.
	stop := context.AfterFunc(ctx, func() { remote.Close() })
	defer stop()

	local, err := a.dialLocal(ctx)
	if err != nil {
		return nil, fmt.Errorf("connect to bind address %q: %w", a.nodeBindAddress, err)
	}

	_, isTCP := remote.(*net.TCPConn)
	_, isTLS := remote.(*tls.Conn)
	if isTCP || isTLS {
		// Write directly to the hijacked HTTP connection.
		data := []byte("HTTP/1.1 101 Switching Protocols\r\nUpgrade: dqlite\r\n\r\n")
		n, err := remote.Write(data)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
		if err != nil {
			local.Close()
			return nil, fmt.Errorf("write connection header: %w", err)
		}
	}

	if !stop() {
		local.Close()
		return nil, ctx.Err()
	}
	return local, nil
}
