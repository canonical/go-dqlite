package app

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"
)

func waitForwarding(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("forwarding did not stop")
	}
}

func localSocket(t *testing.T) net.Listener {
	t.Helper()
	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "node.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	return listener
}

func TestDialLocalCanceled(t *testing.T) {
	listener := localSocket(t)
	a := &App{nodeBindAddress: listener.Addr().String()}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	conn, err := a.dialLocal(ctx)
	if conn != nil {
		conn.Close()
		t.Fatal("canceled dial returned a connection")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled dial, got %v", err)
	}
}

func TestConnectExternalBlockedHeader(t *testing.T) {
	for _, reason := range []string{"cancel", "deadline"} {
		t.Run(reason, func(t *testing.T) {
			timeout := time.Second
			if reason == "deadline" {
				timeout = 50 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			remote, peer := net.Pipe()
			defer remote.Close()
			defer peer.Close()
			conn := tls.Client(remote, &tls.Config{ServerName: "localhost"})
			listener := localSocket(t)
			a := &App{nodeBindAddress: listener.Addr().String()}
			done := make(chan struct{})
			go func() {
				defer close(done)
				local, err := a.connectExternal(ctx, conn)
				if local != nil {
					local.Close()
					t.Error("failed header returned a local connection")
				}
				if err == nil {
					t.Error("blocked header succeeded")
				}
			}()
			if reason == "cancel" {
				// Receiving the TLS record proves Write has entered the handshake.
				if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				var b [1]byte
				if _, err := peer.Read(b[:]); err != nil {
					t.Fatal(err)
				}
				cancel()
			}
			waitForwarding(t, done)
		})
	}
}

func TestProxyExternalShutdown(t *testing.T) {
	for _, state := range []string{"idle", "closed", "active", "active-channel-close"} {
		t.Run(state, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			a := &App{ctx: ctx, proxyCh: make(chan struct{})}
			acceptCh := make(chan net.Conn)
			if state == "closed" {
				close(acceptCh)
			}
			if state == "active" || state == "active-channel-close" {
				listener := localSocket(t)
				a.nodeBindAddress = listener.Addr().String()
				remote, peer := net.Pipe()
				defer peer.Close()
				if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				go a.proxyExternal(acceptCh)
				select {
				case acceptCh <- remote:
				case <-time.After(time.Second):
					t.Fatal("connection not received")
				}
				engine, err := listener.Accept()
				if err != nil {
					t.Fatal(err)
				}
				defer engine.Close()
				if state == "active-channel-close" {
					close(acceptCh)
				} else {
					cancel()
				}
				waitForwarding(t, a.proxyCh)
				var b [1]byte
				if _, err := peer.Read(b[:]); err != io.EOF {
					t.Fatalf("remote connection not closed: %v", err)
				}
				return
			}
			go a.proxyExternal(acceptCh)
			if state == "idle" {
				cancel()
			}
			waitForwarding(t, a.proxyCh)
		})
	}
}

func TestProxyCancellationAfterLocalEOF(t *testing.T) {
	listener := localSocket(t)
	local, err := net.Dial("unix", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	engine, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	remote, peer := net.Pipe()
	defer peer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		proxy(ctx, remote, local, nil)
	}()
	if err := engine.(*net.UnixConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	// The reverse direction remains open; shutdown must interrupt its read.
	cancel()
	waitForwarding(t, done)
}

func TestConnectExternalNoImplicitTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	remote, peer := net.Pipe()
	defer remote.Close()
	defer peer.Close()
	conn := tls.Client(remote, &tls.Config{ServerName: "localhost"})
	listener := localSocket(t)
	a := &App{nodeBindAddress: listener.Addr().String()}
	done := make(chan struct{})
	go func() {
		defer close(done)
		local, err := a.connectExternal(ctx, conn)
		if local != nil {
			local.Close()
			t.Error("incomplete TLS handshake returned a local connection")
		}
		if err == nil {
			t.Error("incomplete TLS handshake succeeded")
		}
	}()
	// Observe the start of the handshake, then leave the peer unresponsive.
	if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := peer.Read(b[:]); err != nil {
		t.Fatal(err)
	}
	timer := time.NewTimer(5100 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-done:
		t.Fatal("setup terminated without cancellation or a caller deadline")
	case <-timer.C:
	}
	cancel()
	waitForwarding(t, done)
}

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	peer, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	remote, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { remote.Close() })
	for _, conn := range []net.Conn{remote, peer} {
		if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	return remote, peer
}

func TestConnectExternalDialFailureNoUpgrade(t *testing.T) {
	for _, transport := range []string{"tcp", "tls"} {
		t.Run(transport, func(t *testing.T) {
			remote, peer := tcpPair(t)
			if transport == "tls" {
				cert, err := tls.LoadX509KeyPair("testdata/cluster.crt", "testdata/cluster.key")
				if err != nil {
					t.Fatal(err)
				}
				remote = tls.Server(remote, &tls.Config{Certificates: []tls.Certificate{cert}})
				peer = tls.Client(peer, &tls.Config{InsecureSkipVerify: true}) // Local test fixture only.
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			a := &App{nodeBindAddress: filepath.Join(t.TempDir(), "missing.sock")}
			result := make(chan error, 1)
			go func() {
				defer remote.Close()
				if conn, ok := remote.(*tls.Conn); ok {
					if err := conn.Handshake(); err != nil {
						result <- err
						return
					}
				}
				local, err := a.connectExternal(ctx, remote)
				if local != nil {
					local.Close()
					t.Error("failed local dial returned a connection")
				}
				result <- err
			}()
			if conn, ok := peer.(*tls.Conn); ok {
				if err := conn.Handshake(); err != nil {
					t.Fatal(err)
				}
			}
			var data [128]byte
			n, err := peer.Read(data[:])
			if n != 0 || err != io.EOF {
				t.Fatalf("failed local dial sent response %q, error %v", data[:n], err)
			}
			select {
			case err := <-result:
				if err == nil {
					t.Fatal("missing local socket did not fail setup")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestConnectExternalHeaderFailureClosesLocal(t *testing.T) {
	listener := localSocket(t)
	a := &App{nodeBindAddress: listener.Addr().String()}
	remote, _ := tcpPair(t)
	if err := remote.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	local, err := a.connectExternal(ctx, remote)
	if local != nil {
		local.Close()
		t.Fatal("failed header write returned a local connection")
	}
	if err == nil {
		t.Fatal("closed incoming connection did not fail header write")
	}
	if err := listener.(*net.UnixListener).SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	engine, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	if err := engine.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := engine.Read(b[:]); err != io.EOF {
		t.Fatalf("local connection not closed after header failure: %v", err)
	}
}
