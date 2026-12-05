package peer

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestDeriveAuthorityIsDeterministicAndKeySpecific(t *testing.T) {
	a, err := DeriveAuthority("the-cluster-key")
	if err != nil {
		t.Fatal(err)
	}
	// Two machines with the same key must arrive at the same authority, since
	// nothing is shared between them but the key.
	b, err := DeriveAuthority("the-cluster-key")
	if err != nil {
		t.Fatal(err)
	}
	if a.Fingerprint() != b.Fingerprint() {
		t.Errorf("same key gave different authorities: %s vs %s", a.Fingerprint(), b.Fingerprint())
	}
	if !a.ca.Equal(b.ca) {
		t.Error("same key gave different CA certificates")
	}

	other, err := DeriveAuthority("a-different-key")
	if err != nil {
		t.Fatal(err)
	}
	if other.Fingerprint() == a.Fingerprint() {
		t.Error("different keys gave the same authority")
	}

	if _, err := DeriveAuthority("  "); err == nil {
		t.Error("an empty cluster key was accepted")
	}
}

func TestLeafCertificateIsStableAndBoundToTheNode(t *testing.T) {
	a, err := DeriveAuthority("k")
	if err != nil {
		t.Fatal(err)
	}
	first, err := a.leafFor("node1")
	if err != nil {
		t.Fatal(err)
	}
	again, err := a.leafFor("node1")
	if err != nil {
		t.Fatal(err)
	}
	// Restarting a node must not produce a new certificate: the whole point of
	// deriving it is that there is nothing to persist or rotate.
	if string(first.Certificate[0]) != string(again.Certificate[0]) {
		t.Error("reissuing a node's certificate produced a different one")
	}

	id, err := NodeIDFromCert(first.Leaf)
	if err != nil {
		t.Fatal(err)
	}
	if id != "node1" {
		t.Errorf("certificate asserts node %q, want node1", id)
	}

	other, err := a.leafFor("node2")
	if err != nil {
		t.Fatal(err)
	}
	if string(other.Certificate[0]) == string(first.Certificate[0]) {
		t.Error("two nodes were issued the same certificate")
	}
	if _, err := a.leafFor(""); err == nil {
		t.Error("a certificate was issued for an empty node id")
	}
}

func TestNodeIDFromCertRejectsOneWithoutAnID(t *testing.T) {
	// A certificate from a different cluster's CA would be rejected by chain
	// verification, but one with no node id at all must also be refused
	// rather than read as the empty node.
	if _, err := NodeIDFromCert(&x509.Certificate{}); err == nil {
		t.Error("a certificate asserting no node id was accepted")
	}
}

// handshake runs a real TLS handshake between two configs and reports what the
// server saw. Testing against the actual tls package rather than inspecting
// the configs is the only way to know the verification callbacks are wired up
// as intended.
//
// Over a real loopback listener rather than net.Pipe: a pipe is synchronous, so
// a TLS 1.3 handshake where one side is still writing while the other waits
// deadlocks and the test passes only by timing out.
func handshake(t *testing.T, server, client *tls.Config) (serverSawNode string, err error) {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", server)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	type result struct {
		node string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			done <- result{err: err}
			return
		}
		defer conn.Close()
		tc := conn.(*tls.Conn)
		if err := tc.HandshakeContext(testCtx(t)); err != nil {
			done <- result{err: err}
			return
		}
		// Read once so the exchange is complete rather than merely begun;
		// TLS 1.3 lets a client finish its side before the server has
		// validated the client certificate.
		buf := make([]byte, 16)
		if _, err := tc.Read(buf); err != nil && !errors.Is(err, io.EOF) {
			done <- result{err: err}
			return
		}
		state := tc.ConnectionState()
		if len(state.PeerCertificates) == 0 {
			done <- result{err: ErrNoPeerCert}
			return
		}
		id, err := NodeIDFromCert(state.PeerCertificates[0])
		done <- result{node: id, err: err}
	}()

	dialer := &tls.Dialer{Config: client}
	conn, dialErr := dialer.DialContext(testCtx(t), "tcp", ln.Addr().String())
	if dialErr == nil {
		_, werr := conn.Write([]byte("hello"))
		conn.Close()
		if werr != nil {
			dialErr = werr
		}
	}

	select {
	case r := <-done:
		if dialErr != nil {
			return r.node, dialErr
		}
		return r.node, r.err
	case <-time.After(10 * time.Second):
		t.Fatal("handshake timed out")
		return "", nil
	}
}

func TestPeersWithTheSameKeyAuthenticateEachOther(t *testing.T) {
	a, err := DeriveAuthority("shared")
	if err != nil {
		t.Fatal(err)
	}
	server, err := a.ServerConfig("studio")
	if err != nil {
		t.Fatal(err)
	}
	client, err := a.ClientConfig("barn")
	if err != nil {
		t.Fatal(err)
	}

	sawNode, err := handshake(t, server, client)
	if err != nil {
		t.Fatalf("handshake between two nodes of one cluster failed: %v", err)
	}
	// The server learns which node dialled it from the certificate, not from a
	// header it could have been told anything in.
	if sawNode != "barn" {
		t.Errorf("server saw node %q, want barn", sawNode)
	}
}

// The property that makes this worth doing: an outsider cannot complete a
// handshake, so the cluster key never reaches them to be replayed.
func TestADifferentKeyCannotHandshake(t *testing.T) {
	ours, err := DeriveAuthority("ours")
	if err != nil {
		t.Fatal(err)
	}
	theirs, err := DeriveAuthority("theirs")
	if err != nil {
		t.Fatal(err)
	}

	t.Run("outsider dials us", func(t *testing.T) {
		server, err := ours.ServerConfig("studio")
		if err != nil {
			t.Fatal(err)
		}
		client, err := theirs.ClientConfig("impostor")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := handshake(t, server, client); err == nil {
			t.Fatal("a node from another cluster completed a handshake")
		}
	})

	t.Run("we dial an outsider", func(t *testing.T) {
		server, err := theirs.ServerConfig("impostor")
		if err != nil {
			t.Fatal(err)
		}
		client, err := ours.ClientConfig("barn")
		if err != nil {
			t.Fatal(err)
		}
		_, err = handshake(t, server, client)
		if err == nil {
			t.Fatal("we trusted a server from another cluster")
		}
		// And the error should point at the cause rather than leave an
		// operator reading about x509 internals.
		if !strings.Contains(err.Error(), "cluster-key") &&
			!strings.Contains(err.Error(), "unknown authority") &&
			!strings.Contains(err.Error(), "bad certificate") {
			t.Errorf("unhelpful error for a key mismatch: %v", err)
		}
	})
}

// A client presenting no certificate at all must be refused: the listener
// serves only the peer protocol, so there is nobody legitimate to be lenient
// towards.
func TestServerRefusesAClientWithNoCertificate(t *testing.T) {
	a, err := DeriveAuthority("shared")
	if err != nil {
		t.Fatal(err)
	}
	server, err := a.ServerConfig("studio")
	if err != nil {
		t.Fatal(err)
	}
	// A client that verifies our chain but offers nothing of its own.
	bare := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		RootCAs:            a.roots,
		InsecureSkipVerify: true,
	}
	if _, err := handshake(t, server, bare); err == nil {
		t.Fatal("a client with no certificate was accepted")
	}
}

func TestTLSIsPinnedToVersion13(t *testing.T) {
	a, err := DeriveAuthority("shared")
	if err != nil {
		t.Fatal(err)
	}
	server, err := a.ServerConfig("studio")
	if err != nil {
		t.Fatal(err)
	}
	client, err := a.ClientConfig("barn")
	if err != nil {
		t.Fatal(err)
	}
	// Every node runs the same binary, so there is no older peer to
	// accommodate and no reason to offer anything weaker.
	if server.MinVersion != tls.VersionTLS13 || client.MinVersion != tls.VersionTLS13 {
		t.Errorf("min versions = server %x client %x, want TLS 1.3 both",
			server.MinVersion, client.MinVersion)
	}

	// Pinning the client down to 1.2 should therefore fail to connect.
	client.MaxVersion = tls.VersionTLS12
	client.MinVersion = tls.VersionTLS12
	if _, err := handshake(t, server, client); err == nil {
		t.Error("a TLS 1.2 client was accepted")
	} else if !errors.Is(err, io.EOF) && !strings.Contains(err.Error(), "version") &&
		!strings.Contains(err.Error(), "protocol") {
		t.Logf("refused a 1.2 client with: %v", err)
	}
}

// testCtx is a context that is cancelled when the test ends.
func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}
