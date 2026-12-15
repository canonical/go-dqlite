package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

func TestProxyTLSCloseNotify(t *testing.T) {
	cert, err := tls.LoadX509KeyPair("testdata/cluster.crt", "testdata/cluster.key")
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	peer, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	remote, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	localListener := localSocket(t)
	local, err := net.Dial("unix", localListener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	engine, err := localListener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer engine.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		proxy(ctx, remote, local, &tls.Config{
			Certificates: []tls.Certificate{cert},
			ClientCAs:    x509.NewCertPool(),
			MaxVersion:   tls.VersionTLS12,
		})
	}()
	client := tls.Client(peer, &tls.Config{
		InsecureSkipVerify: true, // Only inspecting shutdown records on a local test connection.
		MaxVersion:         tls.VersionTLS12,
	})
	if err := client.Handshake(); err != nil {
		t.Fatal(err)
	}
	if err := engine.(*net.UnixConn).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	// Read the TLS 1.2 alert record to distinguish close_notify from raw EOF.
	var header [5]byte
	if _, err := io.ReadFull(peer, header[:]); err != nil {
		t.Fatalf("TLS shutdown alert missing: %v", err)
	}
	if header[0] != 21 {
		t.Fatalf("expected TLS alert record, got type %d", header[0])
	}
	payload := make([]byte, binary.BigEndian.Uint16(header[3:]))
	if _, err := io.ReadFull(peer, payload); err != nil {
		t.Fatalf("incomplete TLS shutdown alert: %v", err)
	}
	waitForwarding(t, done)
}
