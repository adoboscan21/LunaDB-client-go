package client

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func generateTestCert(t *testing.T) (tls.Certificate, []byte) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa.GenerateKey failed: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
		IsCA:         true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatalf("x509.CreateCertificate failed: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("x509.MarshalECPrivateKey failed: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("tls.X509KeyPair failed: %v", err)
	}
	return tlsCert, certPEM
}

type mockWireServer struct {
	ln       net.Listener
	certPEM  []byte
	host     string
	port     int
	wg       sync.WaitGroup
	handler  func(conn net.Conn, cmd byte) (keepOpen bool)
	rawHello bool
	cmdCount atomic.Int64
}

func handleMockHello(conn net.Conn) bool {
	if _, err := mockReadBytes(conn); err != nil {
		return false
	}
	infoBytes, _ := bson.Marshal(bson.M{
		"protocol_version": 3,
		"server_version":   "3.3.0",
		"role":             "primary",
		"cluster_id":       "mock-cluster",
		"term":             uint64(1),
		"capabilities": []string{
			"structured_errors", "index_v2", "schema", "tx_options",
			"auth_token", "cursor", "analyze", "compact",
			"quota_errors", "timelines",
		},
	})
	_ = mockWriteResp(conn, StatusOK, "OK: LunaDB v3.3.0 ready", infoBytes)
	return true
}

func startMockTLSServer(t *testing.T, bindAddr string, fn func(conn net.Conn, cmd byte) bool) *mockWireServer {
	t.Helper()
	tlsCert, certPEM := generateTestCert(t)
	ln, err := tls.Listen("tcp", bindAddr, &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen(%s) failed: %v", bindAddr, err)
	}
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)

	srv := &mockWireServer{
		ln:      ln,
		certPEM: certPEM,
		host:    host,
		port:    port,
		handler: fn,
	}
	srv.wg.Add(1)
	go func() {
		defer srv.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			srv.wg.Add(1)
			go func(c net.Conn) {
				defer srv.wg.Done()
				defer c.Close()
				for {
					var cmdByte [1]byte
					if _, err := io.ReadFull(c, cmdByte[:]); err != nil {
						return
					}
					srv.cmdCount.Add(1)
					if cmdByte[0] == cmdHello && !srv.rawHello {
						if !handleMockHello(c) {
							return
						}
						continue
					}
					if !srv.handler(c, cmdByte[0]) {
						return
					}
				}
			}(conn)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		srv.wg.Wait()
	})
	return srv
}

func mockReadString(r io.Reader) (string, error) {
	var n uint32
	if err := binary.Read(r, byteOrder, &n); err != nil {
		return "", err
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return "", err
	}
	return string(b), nil
}

func mockReadBytes(r io.Reader) ([]byte, error) {
	var n uint32
	if err := binary.Read(r, byteOrder, &n); err != nil {
		return nil, err
	}
	b := make([]byte, n)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, err
	}
	return b, nil
}

func mockWriteResp(w io.Writer, status byte, msg string, data []byte) error {
	_, err := w.Write(encodeTestResponse(status, msg, data))
	return err
}

func handleMockAuth(conn net.Conn, expectedUser, expectedPass string) bool {
	u, err := mockReadString(conn)
	if err != nil {
		return false
	}
	p, err := mockReadString(conn)
	if err != nil {
		return false
	}
	if u == expectedUser && p == expectedPass {
		_ = mockWriteResp(conn, StatusOK, "OK: Authenticated", nil)
		return true
	}
	_ = mockWriteResp(conn, StatusUnauthorized, "Authentication failed", nil)
	return false
}

func TestTxTransportFailureNoStackOverflowAndNoPoolDeadlock(t *testing.T) {
	// Simulates GO-P0-01 and GO-P0-02 with PoolSize=1:
	// Drop socket on cmdCollectionItemSet inside Tx, then verify no recursion/panic,
	// Rollback() is safe no-op, and next Begin() auto-heals a fresh connection without deadlocking!
	var setCalls atomic.Int32
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdBeginEx:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			_ = mockWriteResp(conn, StatusOK, "OK: tx", []byte("tx-1"))
			return true
		case cmdCollectionItemSet:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			if setCalls.Add(1) == 1 {
				// Abrupt transport drop mid-TX!
				return false
			}
			doc, _ := bson.Marshal(bson.M{"_id": "k1"})
			env, _ := bson.Marshal(bson.M{"document": bson.Raw(doc)})
			_ = mockWriteResp(conn, StatusOK, "OK", env)
			return true
		case cmdCommit:
			_ = mockWriteResp(conn, StatusOK, "OK: committed", nil)
			return true
		case cmdRollback:
			_ = mockWriteResp(conn, StatusOK, "OK: rolled back", nil)
			return true
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      1,
		ReadTimeout:   2 * time.Second,
		WriteTimeout:  2 * time.Second,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer c.Close()

	tx, err := c.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	if tx.ID() != "tx-1" {
		t.Fatalf("expected tx.ID()='tx-1', got %q", tx.ID())
	}

	// First Set drops connection -> must return transport error cleanly (no stack overflow!)
	if _, err := tx.CollectionItemSet("items", "k1", bson.M{"v": 1}); err == nil {
		t.Fatalf("expected transport error on dropped socket")
	}

	// Subsequent Rollback and Commit on already-closed Tx must be safe and non-blocking.
	if resp, err := tx.Rollback(); resp != nil || err != nil {
		t.Fatalf("expected idempotent Rollback (nil, nil), got (%v, %v)", resp, err)
	}
	if _, err := tx.Commit(); !errors.Is(err, ErrTxClosed) {
		t.Fatalf("expected ErrTxClosed on Commit after drop, got %v", err)
	}

	// Pool (size 1) must auto-heal immediately for the next Tx without deadlocking!
	tx2, err := c.Begin()
	if err != nil {
		t.Fatalf("second Begin after transport drop failed: %v", err)
	}
	if resp, err := tx2.CollectionItemSet("items", "k1", bson.M{"v": 2}); err != nil || !resp.OK() {
		t.Fatalf("second Tx Set failed: resp=%v err=%v", resp, err)
	}
	if resp, err := tx2.Commit(); err != nil || !resp.OK() {
		t.Fatalf("second Tx Commit failed: resp=%v err=%v", resp, err)
	}
}

func TestTxCommitTransportDropNoDoubleReleaseAndLogicalErrorKeepsTxOpen(t *testing.T) {
	var commitCalls atomic.Int32
	var rollbackCalls atomic.Int32

	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdBeginEx:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			_ = mockWriteResp(conn, StatusOK, "OK", []byte("tx-sym"))
			return true
		case cmdCollectionItemMutate:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			_ = mockWriteResp(conn, StatusNotFound, "NOT FOUND: key missing", nil)
			return true
		case cmdCollectionItemGet:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_ = mockWriteResp(conn, StatusNotFound, "NOT FOUND", nil)
			return true
		case cmdRollback:
			rollbackCalls.Add(1)
			_ = mockWriteResp(conn, StatusOK, "OK: rolled back", nil)
			return true
		case cmdCommit:
			if commitCalls.Add(1) == 1 {
				return false // drop connection on first commit
			}
			_ = mockWriteResp(conn, StatusOK, "OK: committed", nil)
			return true
		case cmdCollectionList:
			data, _ := bson.Marshal(bson.M{"list": []string{"a"}})
			_ = mockWriteResp(conn, StatusOK, "OK", data)
			return true
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      1,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer c.Close()

	// 1. Logical server error inside Tx MUST keep Tx open so caller's Rollback() reaches server.
	tx, err := c.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	getRes, err := tx.CollectionItemGet("items", "missing")
	if err != nil || getRes.Found() {
		t.Fatalf("expected logical NOT_FOUND in Tx.Get, got found=%v err=%v", getRes.Found(), err)
	}
	updResp, err := tx.CollectionItemUpdate("items", "missing", bson.M{"a": 1})
	if err != nil || updResp.StatusCode != StatusNotFound {
		t.Fatalf("expected logical NOT_FOUND in Tx.Update, got resp=%v err=%v", updResp, err)
	}
	rbResp, err := tx.Rollback()
	if err != nil || !rbResp.OK() {
		t.Fatalf("expected explicit Rollback after logical error to succeed, got resp=%v err=%v", rbResp, err)
	}
	if rollbackCalls.Load() != 1 {
		t.Fatalf("expected server to receive Rollback, got %d", rollbackCalls.Load())
	}

	// 2. Transport drop on Commit must NOT double-release or deadlock PoolSize=1.
	tx2, err := c.Begin()
	if err != nil {
		t.Fatalf("Begin 2 failed: %v", err)
	}
	if _, err := tx2.Commit(); err == nil {
		t.Fatalf("expected Commit transport error")
	}
	// Pool must remain fully operational for subsequent calls.
	list, err := c.CollectionList()
	if err != nil || len(list) != 1 || list[0] != "a" {
		t.Fatalf("CollectionList after Commit drop failed: list=%v err=%v", list, err)
	}
}

func TestBeginErrorMessageIncludesServerErrorAndNoUnsafeRetries(t *testing.T) {
	var setAttempts atomic.Int32
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdBeginEx:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			_ = mockWriteResp(conn, StatusError, "ERROR: tx rejected", nil)
			return true
		case cmdCollectionItemSet:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			setAttempts.Add(1)
			// Server drops after receiving write (may have committed!) -> client MUST NOT auto-retry!
			return false
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      2,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer c.Close()

	// Begin logical failure must wrap *ServerError (never "<nil>").
	_, err := c.Begin()
	var srvErr *ServerError
	if err == nil || !errors.As(err, &srvErr) || !strings.Contains(err.Error(), "tx rejected") {
		t.Fatalf("expected *ServerError with 'tx rejected', got %v", err)
	}

	// Non-idempotent Set failing after bytes hit wire MUST NOT be retried automatically.
	if _, err := c.CollectionItemSet("orders", "k1", bson.M{"a": 1}); err == nil {
		t.Fatalf("expected transport error on dropped Set")
	}
	if got := setAttempts.Load(); got != 1 {
		t.Fatalf("UNSAFE RETRY DETECTED: expected exactly 1 Set attempt, got %d", got)
	}
}

func TestCloseUnderConcurrentLoadAndWaitersRaceFree(t *testing.T) {
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdCollectionList:
			time.Sleep(30 * time.Millisecond)
			data, _ := bson.Marshal(bson.M{"list": []string{"x"}})
			_ = mockWriteResp(conn, StatusOK, "OK", data)
			return true
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:           srv.host,
		Port:           srv.port,
		Username:       "admin",
		Password:       "adminpass",
		ServerCertPEM:  srv.certPEM,
		PoolSize:       2,
		AcquireTimeout: 2 * time.Second,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	// Connect is idempotent.
	if err := c.Connect(); err != nil {
		t.Fatalf("second Connect should be no-op, got %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 5; j++ {
				_, _ = c.CollectionList()
			}
		}()
	}

	time.Sleep(20 * time.Millisecond)
	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	// Second Close is idempotent.
	if err := c.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	wg.Wait()

	if c.IsAuthenticated() {
		t.Fatalf("expected IsAuthenticated() == false after Close()")
	}
	if _, err := c.CollectionList(); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("expected ErrClientClosed after Close(), got %v", err)
	}
}

func TestTxConcurrentOperationsSerializedAndContextCancellation(t *testing.T) {
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdBeginEx:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			_ = mockWriteResp(conn, StatusOK, "OK", []byte("tx-conc"))
			return true
		case cmdCollectionItemSet:
			_, _ = mockReadString(conn)
			key, _ := mockReadString(conn)
			_, _ = mockReadBytes(conn)
			if key == "slow" {
				time.Sleep(500 * time.Millisecond)
			}
			doc, _ := bson.Marshal(bson.M{"_id": key})
			env, _ := bson.Marshal(bson.M{"document": bson.Raw(doc)})
			_ = mockWriteResp(conn, StatusOK, "OK", env)
			return true
		case cmdCommit:
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
			return true
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      2,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer c.Close()

	// 1. Concurrent goroutines hitting the same Tx must serialize cleanly under -race.
	tx, err := c.Begin()
	if err != nil {
		t.Fatalf("Begin failed: %v", err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			resp, err := tx.CollectionItemSet("col", "k-"+strconv.Itoa(n), bson.M{"n": n})
			if err != nil || !resp.OK() {
				t.Errorf("concurrent Tx Set failed: resp=%v err=%v", resp, err)
			}
		}(i)
	}
	wg.Wait()
	if resp, err := tx.Commit(); err != nil || !resp.OK() {
		t.Fatalf("Commit failed: resp=%v err=%v", resp, err)
	}

	// 2. Context cancellation interrupts a slow read immediately.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = c.CollectionItemSetContext(ctx, "col", "slow", bson.M{"v": 1})
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed > 300*time.Millisecond {
		t.Fatalf("expected prompt cancellation, took %v", elapsed)
	}
}

func TestSessionInvalidationDiscardsClosedSocketAndHeals(t *testing.T) {
	var listCalls atomic.Int32
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdCollectionList:
			if listCalls.Add(1) == 1 {
				_ = mockWriteResp(conn, StatusUnauthorized, "UNAUTHORIZED: Session invalidated.", nil)
				return false // server closes socket right after Session invalidated!
			}
			data, _ := bson.Marshal(bson.M{"list": []string{"recovered"}})
			_ = mockWriteResp(conn, StatusOK, "OK", data)
			return true
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      1,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer c.Close()

	if _, err := c.CollectionList(); err == nil {
		t.Fatalf("expected error on invalidated session")
	}
	if c.IsAuthenticated() {
		t.Fatalf("expected IsAuthenticated() == false after Session invalidated")
	}

	// Next call must dial a brand new connection rather than hitting EOF on the server-closed socket.
	list, err := c.CollectionList()
	if err != nil || len(list) != 1 || list[0] != "recovered" {
		t.Fatalf("expected seamless recovery after session invalidation, got list=%v err=%v", list, err)
	}
}

func TestTLSHardeningInvalidPEMAndIPv6(t *testing.T) {
	// 1. Invalid PEM must fail closed during Connect().
	badCertPath := filepath.Join(t.TempDir(), "bad.crt")
	_ = os.WriteFile(badCertPath, []byte("not-a-valid-pem-certificate"), 0600)

	cBad := NewClient(ClientOptions{
		Host:           "127.0.0.1",
		Port:           5876,
		Username:       "admin",
		Password:       "adminpass",
		ServerCertPath: badCertPath,
	})
	if err := cBad.Connect(); err == nil || !strings.Contains(err.Error(), "PEM") {
		t.Fatalf("expected PEM parse error on invalid cert, got %v", err)
	}

	// 2. Credentials validation (>72 bytes bcrypt or empty) must fail fast.
	cEmpty := NewClient(ClientOptions{Host: "127.0.0.1", Port: 5876, Username: "admin"})
	if err := cEmpty.Connect(); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials for empty password, got %v", err)
	}
	cLongPass := NewClient(ClientOptions{Host: "127.0.0.1", Port: 5876, Username: "admin", Password: strings.Repeat("x", 73)})
	if err := cLongPass.Connect(); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials for >72-byte password, got %v", err)
	}

	// 3. IPv6 literal "::1" with TLS CA verification.
	ln6, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skipf("IPv6 loopback unavailable in this environment: %v", err)
	}
	_ = ln6.Close()

	srv6 := startMockTLSServer(t, "[::1]:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdCollectionList:
			data, _ := bson.Marshal(bson.M{"list": []string{"ipv6_ok"}})
			_ = mockWriteResp(conn, StatusOK, "OK", data)
			return true
		default:
			return false
		}
	})
	c6 := NewClient(ClientOptions{
		Host:          "::1",
		Port:          srv6.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv6.certPEM,
		PoolSize:      1,
	})
	if err := c6.Connect(); err != nil {
		t.Fatalf("IPv6 TLS Connect failed: %v", err)
	}
	defer c6.Close()
	list, err := c6.CollectionList()
	if err != nil || len(list) != 1 || list[0] != "ipv6_ok" {
		t.Fatalf("IPv6 CollectionList failed: list=%v err=%v", list, err)
	}
}

func TestAllAdminAndUserOpcodesWireEncoding(t *testing.T) {
	var seen []byte
	var mu sync.Mutex

	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		mu.Lock()
		seen = append(seen, cmd)
		mu.Unlock()

		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "root", "rootpass")
		case cmdCollectionItemList:
			col, _ := mockReadString(conn)
			data, _ := bson.Marshal(bson.M{"results": bson.A{bson.M{"_id": "1", "col": col}}})
			_ = mockWriteResp(conn, StatusOK, "OK", data)
			return true
		case cmdChangeUserPassword:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
			return true
		case cmdUserCreate:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
			return true
		case cmdUserUpdate:
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
			return true
		case cmdUserDelete:
			_, _ = mockReadString(conn)
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
			return true
		case cmdBackup:
			_ = mockWriteResp(conn, StatusOK, "OK: Saved as 'snap.db'", nil)
			return true
		case cmdRestore:
			_, _ = mockReadString(conn)
			_ = mockWriteResp(conn, StatusOK, "OK: Restored", nil)
			return true
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "root",
		Password:      "rootpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      1,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer c.Close()

	listResp, err := c.CollectionItemList("orders")
	if err != nil || !listResp.OK() {
		t.Fatalf("CollectionItemList failed: resp=%v err=%v", listResp, err)
	}
	var items []bson.M
	if err := listResp.UnmarshalResults(&items); err != nil || len(items) != 1 || items[0]["col"] != "orders" {
		t.Fatalf("UnmarshalResults failed: items=%v err=%v", items, err)
	}

	if resp, err := c.UserCreate("bob", "Pass123!", map[string]string{"orders": "read"}); err != nil || !resp.OK() {
		t.Fatalf("UserCreate failed: resp=%v err=%v", resp, err)
	}
	if resp, err := c.UserUpdate("bob", map[string]string{"orders": "write"}); err != nil || !resp.OK() {
		t.Fatalf("UserUpdate failed: resp=%v err=%v", resp, err)
	}
	if resp, err := c.ChangeUserPassword("bob", "NewPass456!"); err != nil || !resp.OK() {
		t.Fatalf("ChangeUserPassword failed: resp=%v err=%v", resp, err)
	}
	if resp, err := c.UserDelete("bob"); err != nil || !resp.OK() {
		t.Fatalf("UserDelete failed: resp=%v err=%v", resp, err)
	}
	if resp, err := c.Backup(); err != nil || !resp.OK() {
		t.Fatalf("Backup failed: resp=%v err=%v", resp, err)
	}
	if resp, err := c.Restore("snap.db"); err != nil || !resp.OK() {
		t.Fatalf("Restore failed: resp=%v err=%v", resp, err)
	}

	// Verify >72B password rejected before wire
	if _, err := c.UserCreate("bob", strings.Repeat("p", 73), nil); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials on >72B password in UserCreate, got %v", err)
	}
	if _, err := c.ChangeUserPassword("bob", strings.Repeat("p", 73)); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("expected ErrInvalidCredentials on >72B password in ChangeUserPassword, got %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if !bytes.Contains(seen, []byte{
		cmdCollectionItemList, cmdUserCreate, cmdUserUpdate,
		cmdChangeUserPassword, cmdUserDelete, cmdBackup, cmdRestore,
	}) {
		t.Fatalf("unexpected opcode sequence: %v", seen)
	}
}

type hookConn struct {
	net.Conn
	mu                sync.Mutex
	onWrite           func(p []byte, n int, err error)
	onRead            func(p []byte, n int, err error) (int, error)
	onSetDeadline     func(t time.Time)
	lastDeadline      time.Time
	setDeadlineCalls  []time.Time
}

func (hc *hookConn) Write(p []byte) (int, error) {
	n, err := hc.Conn.Write(p)
	hc.mu.Lock()
	cb := hc.onWrite
	hc.mu.Unlock()
	if cb != nil {
		cb(p, n, err)
	}
	return n, err
}

func (hc *hookConn) Read(p []byte) (int, error) {
	hc.mu.Lock()
	cb := hc.onRead
	hc.mu.Unlock()
	if cb != nil {
		return cb(p, 0, nil)
	}
	return hc.Conn.Read(p)
}

func (hc *hookConn) SetDeadline(t time.Time) error {
	hc.mu.Lock()
	hc.lastDeadline = t
	hc.setDeadlineCalls = append(hc.setDeadlineCalls, t)
	cb := hc.onSetDeadline
	hc.mu.Unlock()
	err := hc.Conn.SetDeadline(t)
	if cb != nil {
		cb(t)
	}
	return err
}

func TestRoundTripCancelBeforeSetReadDeadline(t *testing.T) {
	// Reproduces the exact race where ctx (WithCancel, no deadline) is cancelled
	// AFTER writeFull returns and BEFORE SetReadDeadline runs.
	// Without dlMu + ctxCancelled, SetReadDeadline(now+ReadTimeout) overwrote time.Unix(1, 0)
	// and blocked for the full ReadTimeout (5s).
	var dialCount atomic.Int32
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	deadlineHit := make(chan struct{}, 1)

	c := NewClient(ClientOptions{
		Host:         "127.0.0.1",
		Port:         5876,
		Username:     "admin",
		Password:     "adminpass",
		PoolSize:     1,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	})

	var serverWG sync.WaitGroup
	c.testDialHook = func(dctx context.Context) (net.Conn, error) {
		n := dialCount.Add(1)
		clientEnd, serverEnd := net.Pipe()
		serverWG.Add(1)
		go func(connNum int32) {
			defer serverWG.Done()
			defer serverEnd.Close()
			for {
				var cmd [1]byte
				if _, err := io.ReadFull(serverEnd, cmd[:]); err != nil {
					return
				}
				switch cmd[0] {
				case cmdHello:
					if !handleMockHello(serverEnd) {
						return
					}
				case cmdAuthenticate:
					if !handleMockAuth(serverEnd, "admin", "adminpass") {
						return
					}
				case cmdCollectionList:
					if connNum == 1 {
						// Never reply on connection 1; wait until client closes socket.
						var drain [1]byte
						_, _ = serverEnd.Read(drain[:])
						return
					}
					data, _ := bson.Marshal(bson.M{"list": []string{"healed"}})
					_ = mockWriteResp(serverEnd, StatusOK, "OK", data)
				default:
					return
				}
			}
		}(n)

		if n != 1 {
			return clientEnd, nil
		}

		var writeNum atomic.Int32
		hc := &hookConn{Conn: clientEnd}
		hc.onSetDeadline = func(dl time.Time) {
			if dl.Equal(time.Unix(1, 0)) {
				select {
				case deadlineHit <- struct{}{}:
				default:
				}
			}
		}
		hc.onWrite = func(p []byte, _ int, err error) {
			if err != nil {
				return
			}
			// Write #1 is HELLO; Write #2 is AUTH; Write #3 is CollectionList.
			// Cancel ctx right after writeFull finishes, before SetReadDeadline runs,
			// and wait until AfterFunc has executed SetDeadline(time.Unix(1, 0)).
			if writeNum.Add(1) == 3 {
				cancel()
				<-deadlineHit
			}
		}
		return hc, nil
	}

	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer func() {
		_ = c.Close()
		serverWG.Wait()
	}()

	start := time.Now()
	_, err := c.CollectionListContext(ctx)
	elapsed := time.Since(start)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("cancellation was overwritten by ReadTimeout; took %v", elapsed)
	}

	// Broken socket must have been discarded and the pool must auto-heal on the next call.
	list, err := c.CollectionList()
	if err != nil || len(list) != 1 || list[0] != "healed" {
		t.Fatalf("expected healed CollectionList, got list=%v err=%v", list, err)
	}
	if got := dialCount.Load(); got != 2 {
		t.Fatalf("expected broken socket to be discarded and redialed (dialCount=2), got %d", got)
	}
}

func TestRoundTripCancelJustBeforeDeferDoesNotPoisonNextRequest(t *testing.T) {
	// Cancels ctx right as readResponseFrame finishes reading the final byte of response #1,
	// forcing stopCancel() to return false while roundTrip returns (resp, nil).
	// Verifies defer waits for AfterFunc and resets SetDeadline(time.Time{}) so request #2
	// reuses the exact same socket cleanly without spurious timeout.
	var dialCount atomic.Int32
	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	c := NewClient(ClientOptions{
		Host:         "127.0.0.1",
		Port:         5876,
		Username:     "admin",
		Password:     "adminpass",
		PoolSize:     1,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	var wrappedConn *hookConn
	var serverWG sync.WaitGroup
	c.testDialHook = func(dctx context.Context) (net.Conn, error) {
		dialCount.Add(1)
		clientEnd, serverEnd := net.Pipe()
		serverWG.Add(1)
		go func() {
			defer serverWG.Done()
			defer serverEnd.Close()
			var listCall int
			for {
				var cmd [1]byte
				if _, err := io.ReadFull(serverEnd, cmd[:]); err != nil {
					return
				}
				switch cmd[0] {
				case cmdHello:
					if !handleMockHello(serverEnd) {
						return
					}
				case cmdAuthenticate:
					if !handleMockAuth(serverEnd, "admin", "adminpass") {
						return
					}
				case cmdCollectionList:
					listCall++
					data, _ := bson.Marshal(bson.M{"list": []string{"call-" + strconv.Itoa(listCall)}})
					_ = mockWriteResp(serverEnd, StatusOK, "OK", data)
				default:
					return
				}
			}
		}()

		hc := &hookConn{Conn: clientEnd}
		wrappedConn = hc
		var readNum atomic.Int32
		afterHit := make(chan struct{}, 1)
		hc.onSetDeadline = func(dl time.Time) {
			if dl.Equal(time.Unix(1, 0)) {
				select {
				case afterHit <- struct{}{}:
				default:
				}
			}
		}
		hc.onRead = func(p []byte, _ int, _ error) (int, error) {
			n, err := hc.Conn.Read(p)
			// Read #1 is HELLO response; Read #2 is AUTH response; Read #3 is the complete response for call #1.
			if err == nil && readNum.Add(1) == 3 {
				cancel1()
				// Ensure AfterFunc actually triggers before roundTrip's defer runs stopCancel().
				<-afterHit
			}
			return n, err
		}
		return hc, nil
	}

	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer func() {
		_ = c.Close()
		serverWG.Wait()
	}()

	list1, err := c.CollectionListContext(ctx1)
	if err != nil || len(list1) != 1 || list1[0] != "call-1" {
		t.Fatalf("expected call-1 to succeed cleanly, got list=%v err=%v", list1, err)
	}

	wrappedConn.mu.Lock()
	lastDL := wrappedConn.lastDeadline
	wrappedConn.mu.Unlock()
	if !lastDL.IsZero() {
		t.Fatalf("expected last SetDeadline on reused socket to be zero time, got %v", lastDL)
	}

	// Next request MUST reuse the same socket cleanly (no expired deadline / race).
	list2, err := c.CollectionList()
	if err != nil || len(list2) != 1 || list2[0] != "call-2" {
		t.Fatalf("expected call-2 on same socket to succeed, got list=%v err=%v", list2, err)
	}
	if got := dialCount.Load(); got != 1 {
		t.Fatalf("expected socket reuse (dialCount=1), got %d", got)
	}
}

func TestCloseInterruptsSlowDialAndAuth(t *testing.T) {
	// 1. Slow TCP/TLS dial interrupted immediately by Close().
	dialStarted := make(chan struct{}, 1)
	c1 := NewClient(ClientOptions{
		Host:        "127.0.0.1",
		Port:        5876,
		Username:    "admin",
		Password:    "adminpass",
		PoolSize:    1,
		DialTimeout: 5 * time.Second,
	})
	c1.testDialHook = func(ctx context.Context) (net.Conn, error) {
		select {
		case dialStarted <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}

	errCh1 := make(chan error, 1)
	start1 := time.Now()
	go func() {
		errCh1 <- c1.Connect()
	}()
	<-dialStarted
	_ = c1.Close()

	err1 := <-errCh1
	elapsed1 := time.Since(start1)
	if !errors.Is(err1, ErrClientClosed) {
		t.Fatalf("expected ErrClientClosed when Close() aborts slow dial, got %v", err1)
	}
	if elapsed1 > 500*time.Millisecond {
		t.Fatalf("Close() did not abort slow dial promptly; took %v", elapsed1)
	}

	// 2. Slow AUTH exchange on a real TLS socket interrupted immediately by Close().
	authArrived := make(chan struct{}, 1)
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		if cmd == cmdAuthenticate {
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			select {
			case authArrived <- struct{}{}:
			default:
			}
			// Stall until client closes the TLS socket.
			var buf [1]byte
			_, _ = conn.Read(buf[:])
		}
		return false
	})

	c2 := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      1,
		DialTimeout:   5 * time.Second,
	})
	errCh2 := make(chan error, 1)
	start2 := time.Now()
	go func() {
		errCh2 <- c2.Connect()
	}()
	<-authArrived
	_ = c2.Close()

	err2 := <-errCh2
	elapsed2 := time.Since(start2)
	if !errors.Is(err2, ErrClientClosed) {
		t.Fatalf("expected ErrClientClosed when Close() aborts slow AUTH, got %v", err2)
	}
	if elapsed2 > 500*time.Millisecond {
		t.Fatalf("Close() did not abort slow AUTH promptly; took %v", elapsed2)
	}
}

func TestRoundTripCtxDeadlineRaceReturnsContextDeadlineExceeded(t *testing.T) {
	// Simulates the netpoller returning os.ErrDeadlineExceeded from a ctx-derived deadline
	// slightly before ctx.Err() flips to context.DeadlineExceeded.
	var dialCount atomic.Int32
	c := NewClient(ClientOptions{
		Host:         "127.0.0.1",
		Port:         5876,
		Username:     "admin",
		Password:     "adminpass",
		PoolSize:     1,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
	})

	var serverWG sync.WaitGroup
	c.testDialHook = func(dctx context.Context) (net.Conn, error) {
		n := dialCount.Add(1)
		clientEnd, serverEnd := net.Pipe()
		serverWG.Add(1)
		go func(connNum int32) {
			defer serverWG.Done()
			defer serverEnd.Close()
			for {
				var cmd [1]byte
				if _, err := io.ReadFull(serverEnd, cmd[:]); err != nil {
					return
				}
				switch cmd[0] {
				case cmdHello:
					if !handleMockHello(serverEnd) {
						return
					}
				case cmdAuthenticate:
					if !handleMockAuth(serverEnd, "admin", "adminpass") {
						return
					}
				case cmdCollectionList:
					if connNum == 1 {
						var drain [1]byte
						_, _ = serverEnd.Read(drain[:])
						return
					}
					data, _ := bson.Marshal(bson.M{"list": []string{"ok-after-timeout"}})
					_ = mockWriteResp(serverEnd, StatusOK, "OK", data)
				default:
					return
				}
			}
		}(n)

		if n != 1 {
			return clientEnd, nil
		}
		var readNum atomic.Int32
		hc := &hookConn{Conn: clientEnd}
		hc.onRead = func(p []byte, _ int, _ error) (int, error) {
			if readNum.Add(1) <= 2 {
				return hc.Conn.Read(p) // HELLO + AUTH responses
			}
			// Simulate netpoller deadline firing before ctx.Err() is updated.
			return 0, &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
		}
		return hc, nil
	}

	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer func() {
		_ = c.Close()
		serverWG.Wait()
	}()

	// Context deadline (1s) is strictly shorter than ReadTimeout (10s) -> readFromCtx == true.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := c.CollectionListContext(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}

	// Socket must have been discarded and replaced on the next call.
	list, err := c.CollectionList()
	if err != nil || len(list) != 1 || list[0] != "ok-after-timeout" {
		t.Fatalf("expected healed CollectionList after deadline race, got list=%v err=%v", list, err)
	}
	if got := dialCount.Load(); got != 2 {
		t.Fatalf("expected socket discard + redial (dialCount=2), got %d", got)
	}
}

func TestParseURIAndCredentialRedaction(t *testing.T) {
	uri := "lunadb://alice:S3cr3t%21Pass@ep-abc123.us-east-1.lunadb.cloud:15876/analytics?poolSize=12&minPoolSize=2&maxIdleTime=45s&lazy=true&dialTimeout=4s&requestTimeout=15s&acquireTimeout=3s&servername=ep-abc123.lunadb.cloud&ca=/tmp/ca.pem&insecureSkipVerify=true"
	opts, err := ParseURI(uri)
	if err != nil {
		t.Fatalf("ParseURI failed: %v", err)
	}
	if opts.Host != "ep-abc123.us-east-1.lunadb.cloud" || opts.Port != 15876 {
		t.Fatalf("unexpected host/port: %s:%d", opts.Host, opts.Port)
	}
	if opts.Username != "alice" || opts.Password != "S3cr3t!Pass" || opts.Database != "analytics" {
		t.Fatalf("unexpected user/db: user=%q pass=%q db=%q", opts.Username, opts.Password, opts.Database)
	}
	if opts.PoolSize != 12 || opts.MinPoolSize != 2 || !opts.LazyConnect || opts.MaxIdleTime != 45*time.Second {
		t.Fatalf("unexpected pool/serverless options: %+v", opts)
	}
	if opts.DialTimeout != 4*time.Second || opts.ReadTimeout != 15*time.Second || opts.WriteTimeout != 15*time.Second || opts.AcquireTimeout != 3*time.Second {
		t.Fatalf("unexpected timeouts: %+v", opts)
	}
	if opts.ServerName != "ep-abc123.lunadb.cloud" || opts.ServerCertPath != "/tmp/ca.pem" || !opts.InsecureSkipVerify {
		t.Fatalf("unexpected TLS options: %+v", opts)
	}
	if strings.Contains(opts.String(), "S3cr3t!Pass") {
		t.Fatalf("ClientOptions.String() leaked password: %s", opts.String())
	}

	// IPv6 + default port + lunadbs:// + token
	opts6, err := ParseURI("lunadbs://[::1]/tenant_1?token=v2.supersecret.hmac&maxIdleTimeMs=5000")
	if err != nil {
		t.Fatalf("ParseURI IPv6 failed: %v", err)
	}
	if opts6.Host != "::1" || opts6.Port != DefaultPort || opts6.Token != "v2.supersecret.hmac" || opts6.MaxIdleTime != 5*time.Second {
		t.Fatalf("unexpected IPv6 parsed options: %+v", opts6)
	}

	// Invalid scheme / malformed URIs MUST redact passwords and tokens!
	badInputs := []string{
		"http://admin:TopSecretPass123@127.0.0.1:5876",
		"lunadb://admin:TopSecretPass123@:5876?token=TopSecretTok999",
		"lunadb://admin:TopSecretPass123@127.0.0.1:99999?token=TopSecretTok999",
	}
	for _, raw := range badInputs {
		_, pErr := ParseURI(raw)
		if pErr == nil {
			t.Fatalf("expected ParseURI error for %q", raw)
		}
		errMsg := pErr.Error()
		if strings.Contains(errMsg, "TopSecretPass123") || strings.Contains(errMsg, "TopSecretTok999") {
			t.Fatalf("SECURITY LEAK: ParseURI error leaked credentials: %s", errMsg)
		}
	}
}

func TestLazyConnectMaxIdleTimeAndDeadSocketReadRecovery(t *testing.T) {
	var connections atomic.Int32
	var dropNextReadOnConn1 atomic.Bool
	var setHits atomic.Int32

	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		connIdx := connections.Load()
		switch cmd {
		case cmdAuthenticate:
			connections.Add(1)
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdCollectionItemGet:
			_, _ = mockReadString(conn)
			key, _ := mockReadString(conn)
			if dropNextReadOnConn1.CompareAndSwap(true, false) {
				// Simulate stale NAT/Scale-to-Zero idle socket dropping right as read hits it!
				return false
			}
			doc, _ := bson.Marshal(bson.M{"_id": key, "conn": connIdx})
			_ = mockWriteResp(conn, StatusOK, "OK", doc)
			return true
		case cmdCollectionItemSet:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			setHits.Add(1)
			// Simulate abrupt socket drop during mutation -> MUST NOT auto-retry!
			return false
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Database:      "app_db",
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      2,
		LazyConnect:   true,
		MaxIdleTime:   60 * time.Millisecond,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Lazy Connect failed: %v", err)
	}
	defer c.Close()

	// 1. LazyConnect opens 0 sockets eagerly.
	if got := connections.Load(); got != 0 {
		t.Fatalf("expected 0 eager connections with LazyConnect, got %d", got)
	}

	// 2. First Get dials on demand and negotiates v2.1 ServerInfo (including Term).
	res1, err := c.CollectionItemGet("items", "k1")
	if err != nil || !res1.Found() {
		t.Fatalf("first Get failed: res=%v err=%v", res1, err)
	}
	if got := connections.Load(); got != 1 {
		t.Fatalf("expected 1 connection after first Get, got %d", got)
	}
	if info := c.ServerInfo(); info == nil || info.ServerVersion != "3.3.0" || info.Term != 1 {
		t.Fatalf("unexpected ServerInfo: %+v", info)
	}

	// 3. Dead reused idle socket on idempotent Get heals transparently in one caller invocation!
	dropNextReadOnConn1.Store(true)
	res2, err := c.CollectionItemGet("items", "k2")
	if err != nil || !res2.Found() {
		t.Fatalf("expected transparent dead-socket recovery on Get, got res=%v err=%v", res2, err)
	}
	if got := connections.Load(); got != 2 {
		t.Fatalf("expected redial on dead idle read socket (connections=2), got %d", got)
	}

	// 4. Wait past MaxIdleTime (60ms) -> next Get must evict expired idle socket and dial #3!
	time.Sleep(85 * time.Millisecond)
	res3, err := c.CollectionItemGet("items", "k3")
	if err != nil || !res3.Found() {
		t.Fatalf("Get after MaxIdleTime failed: res=%v err=%v", res3, err)
	}
	if got := connections.Load(); got != 3 {
		t.Fatalf("expected expired idle socket eviction + fresh dial (connections=3), got %d", got)
	}

	// 5. Reused idle socket failing on non-idempotent Set MUST NOT retry!
	if _, err := c.CollectionItemSet("items", "mut1", bson.M{"v": 1}); err == nil {
		t.Fatalf("expected error on dropped Set")
	}
	if got := setHits.Load(); got != 1 {
		t.Fatalf("UNSAFE MUTATION RETRY: expected 1 Set hit, got %d", got)
	}
}

func TestEndpointWakingRetryAndV21StructuredErrors(t *testing.T) {
	var helloAttempts atomic.Int32

	tlsCert, certPEM := generateTestCert(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{tlsCert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("tls.Listen: %v", err)
	}
	host, portStr, _ := net.SplitHostPort(ln.Addr().String())
	port, _ := strconv.Atoi(portStr)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				defer c.Close()
				for {
					var cmd [1]byte
					if _, err := io.ReadFull(c, cmd[:]); err != nil {
						return
					}
					switch cmd[0] {
					case cmdHello:
						_, _ = mockReadBytes(c)
						if helloAttempts.Add(1) <= 2 {
							errDoc, _ := bson.Marshal(bson.M{
								"code":      ErrCodeEndpointWaking,
								"message":   "endpoint waking from scale-to-zero",
								"retryable": true,
							})
							_ = mockWriteResp(c, StatusError, "ERROR: waking", errDoc)
							return
						}
						infoBytes, _ := bson.Marshal(bson.M{
							"protocol_version": 3,
							"server_version":   "3.3.0",
							"role":             "primary",
							"cluster_id":       "woke-cluster",
							"term":             uint64(3),
						})
						_ = mockWriteResp(c, StatusOK, "OK", infoBytes)
					case cmdAuthenticate:
						if !handleMockAuth(c, "admin", "adminpass") {
							return
						}
					case cmdCollectionCreate:
						col, _ := mockReadString(c)
						code := ErrCodeQuotaExceeded
						switch col {
						case "rate":
							code = ErrCodeRateLimited
						case "susp":
							code = ErrCodeTenantSuspended
						case "fenced":
							code = ErrCodeFencedPrimary
						}
						errDoc, _ := bson.Marshal(bson.M{
							"code":      code,
							"message":   "simulated " + code,
							"retryable": code == ErrCodeRateLimited || code == ErrCodeFencedPrimary,
						})
						_ = mockWriteResp(c, StatusError, "ERROR: "+code, errDoc)
					default:
						return
					}
				}
			}(conn)
		}
	}()
	defer func() {
		_ = ln.Close()
		wg.Wait()
	}()

	certFile := filepath.Join(t.TempDir(), "ca.pem")
	_ = os.WriteFile(certFile, certPEM, 0600)

	uri := "lunadb://admin:adminpass@" + net.JoinHostPort(host, strconv.Itoa(port)) + "/prod?ca=" + url.QueryEscape(certFile) + "&wakeRetryAttempts=3"
	client, err := NewClientFromURI(uri)
	if err != nil {
		t.Fatalf("NewClientFromURI failed: %v", err)
	}
	if err := client.Connect(); err != nil {
		t.Fatalf("Connect should succeed after waking retries, got: %v", err)
	}
	defer client.Close()

	if got := helloAttempts.Load(); got != 3 {
		t.Fatalf("expected 3 hello attempts (2 waking + 1 ready), got %d", got)
	}
	if client.Database() != "prod" {
		t.Fatalf("expected Database()='prod', got %q", client.Database())
	}
	if info := client.ServerInfo(); info == nil || info.Term != 3 {
		t.Fatalf("expected ServerInfo.Term == 3, got %+v", info)
	}

	cases := []struct {
		col      string
		sentinel error
		check    func(*ServerError) bool
	}{
		{"quota", ErrQuotaExceeded, (*ServerError).IsQuotaExceeded},
		{"rate", ErrRateLimited, (*ServerError).IsRateLimited},
		{"susp", ErrTenantSuspended, (*ServerError).IsTenantSuspended},
		{"fenced", ErrFencedPrimary, (*ServerError).IsFencedPrimary},
	}
	for _, tc := range cases {
		resp, err := client.CollectionCreate(tc.col)
		if err != nil {
			t.Fatalf("unexpected transport error for %s: %v", tc.col, err)
		}
		sErr := resp.Err()
		if !errors.Is(sErr, tc.sentinel) {
			t.Fatalf("expected errors.Is(%v) for %s, got %v", tc.sentinel, tc.col, sErr)
		}
		var typed *ServerError
		if !errors.As(sErr, &typed) || !tc.check(typed) {
			t.Fatalf("expected *ServerError predicate true for %s, got %+v", tc.col, typed)
		}
	}
}

func TestTxRollbackErrorEvictsPoisonedConnectionFromPool(t *testing.T) {
	// Defense in depth: if ROLLBACK fails with a server error (e.g. ERR_RATE_LIMITED) or transport error,
	// the SDK MUST destroy/evict the dirty connection instead of returning it to the pool, so the next
	// RunInTx acquires a fresh connection and never hits "A transaction is already in progress".
	var dialCount atomic.Int32
	var poisonedBeginRejected atomic.Int32
	var serverWG sync.WaitGroup

	c := NewClient(ClientOptions{
		Host:         "127.0.0.1",
		Port:         5876,
		Username:     "admin",
		Password:     "adminpass",
		PoolSize:     1,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	c.testDialHook = func(ctx context.Context) (net.Conn, error) {
		connID := dialCount.Add(1)
		clientEnd, serverEnd := net.Pipe()
		serverWG.Add(1)
		go func(id int32) {
			defer serverWG.Done()
			defer serverEnd.Close()
			inTx := false
			for {
				var cmd [1]byte
				if _, err := io.ReadFull(serverEnd, cmd[:]); err != nil {
					return
				}
				switch cmd[0] {
				case cmdHello:
					if !handleMockHello(serverEnd) {
						return
					}
				case cmdAuthenticate:
					if !handleMockAuth(serverEnd, "admin", "adminpass") {
						return
					}
				case cmdBeginEx:
					if _, err := mockReadBytes(serverEnd); err != nil {
						return
					}
					if inTx {
						poisonedBeginRejected.Add(1)
						_ = mockWriteResp(serverEnd, StatusError, "ERROR: A transaction is already in progress.", nil)
						continue
					}
					inTx = true
					_ = mockWriteResp(serverEnd, StatusOK, "OK", []byte("tx-"+strconv.Itoa(int(id))))
				case cmdRollback:
					if id == 1 {
						// Simulate server rejecting ROLLBACK with ERR_RATE_LIMITED while leaving tx open on conn #1!
						errBSON, _ := bson.Marshal(bson.M{
							"code":      ErrCodeRateLimited,
							"retryable": true,
							"message":   "operation rate limit exceeded",
						})
						_ = mockWriteResp(serverEnd, StatusError, "ERROR: operation rate limit exceeded", errBSON)
						continue
					}
					if id == 2 {
						// Simulate abrupt transport failure during ROLLBACK on conn #2!
						return
					}
					inTx = false
					_ = mockWriteResp(serverEnd, StatusOK, "OK", nil)
				case cmdCommit:
					inTx = false
					_ = mockWriteResp(serverEnd, StatusOK, "OK", nil)
				default:
					return
				}
			}
		}(connID)
		return clientEnd, nil
	}

	if err := c.Connect(); err != nil {
		t.Fatalf("Connect failed: %v", err)
	}
	defer func() {
		_ = c.Close()
		serverWG.Wait()
	}()

	// Case 1: Callback fails -> Rollback gets ERR_RATE_LIMITED -> conn #1 MUST be discarded.
	boom := errors.New("callback failure")
	if err := c.RunInTx(context.Background(), func(tx *Tx) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("expected callback error, got %v", err)
	}

	// Case 2: Next RunInTx dials fresh conn #2; callback fails -> Rollback hits EOF -> conn #2 MUST be discarded.
	if err := c.RunInTx(context.Background(), func(tx *Tx) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("expected callback error on conn #2, got %v", err)
	}

	// Case 3: Next RunInTx dials fresh conn #3 and commits cleanly with 0 poisoned BEGIN errors.
	if err := c.RunInTx(context.Background(), func(tx *Tx) error { return nil }); err != nil {
		t.Fatalf("expected clean RunInTx on fresh conn #3, got %v", err)
	}

	if got := poisonedBeginRejected.Load(); got != 0 {
		t.Fatalf("expected 0 'A transaction is already in progress' errors, got %d", got)
	}
	if got := dialCount.Load(); got != 3 {
		t.Fatalf("expected 3 fresh dials (conn #1 & #2 evicted after failed rollbacks), got %d", got)
	}
}

func TestPhase0_SetUnwrapsEnvelopeAndTxCollectionQuery(t *testing.T) {
	var txSawQuery atomic.Bool
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdCollectionItemSet:
			_, _ = mockReadString(conn)
			key, _ := mockReadString(conn)
			_, _ = mockReadBytes(conn)
			doc, _ := bson.Marshal(bson.M{"_id": key, "name": "Ada"})
			env, _ := bson.Marshal(bson.M{"document": bson.Raw(doc), "commit_lsn": int64(321)})
			_ = mockWriteResp(conn, StatusOK, "OK", env)
			return true
		case cmdBeginEx:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			_ = mockWriteResp(conn, StatusOK, "OK", []byte("tx-q-1"))
			return true
		case cmdCollectionQuery:
			col, _ := mockReadString(conn)
			_, _ = mockReadBytes(conn)
			if col == "users" {
				txSawQuery.Store(true)
			}
			res, _ := bson.Marshal(bson.M{"results": []bson.M{{"_id": "u1", "name": "Ada"}}})
			_ = mockWriteResp(conn, StatusOK, "OK", res)
			return true
		case cmdCommit:
			raw, _ := bson.Marshal(bson.M{"commit_lsn": int64(322)})
			_ = mockWriteResp(conn, StatusOK, "OK", raw)
			return true
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      2,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer c.Close()

	setResp, err := c.CollectionItemSetContext(context.Background(), "users", "u1", bson.M{"name": "Ada"})
	if err != nil || !setResp.OK() {
		t.Fatalf("CollectionItemSetContext failed: resp=%v err=%v", setResp, err)
	}
	if setResp.CommitLSN() != 321 || c.SessionLSN() != 321 {
		t.Fatalf("expected commit_lsn=321 observed, got resp=%d session=%d", setResp.CommitLSN(), c.SessionLSN())
	}
	var doc bson.M
	if err := setResp.BSON(&doc); err != nil {
		t.Fatalf("setResp.BSON failed: %v", err)
	}
	if doc["_id"] != "u1" || doc["name"] != "Ada" {
		t.Fatalf("expected unwrapped document, got %+v", doc)
	}

	tx, err := c.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	lim := 10
	qResp, err := tx.CollectionQueryContext(context.Background(), "users", Query{Limit: &lim})
	if err != nil || !qResp.OK() {
		t.Fatalf("tx.CollectionQueryContext failed: resp=%v err=%v", qResp, err)
	}
	var rows []bson.M
	if err := qResp.UnmarshalResults(&rows); err != nil || len(rows) != 1 || rows[0]["_id"] != "u1" {
		t.Fatalf("unexpected tx query results: rows=%+v err=%v", rows, err)
	}
	if !txSawQuery.Load() {
		t.Fatal("expected server to receive cmdCollectionQuery on pinned TX connection")
	}
	if _, err := tx.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if c.SessionLSN() != 322 {
		t.Fatalf("expected SessionLSN=322 after commit, got %d", c.SessionLSN())
	}
}

func TestPhase1_MGetClientAndTx(t *testing.T) {
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdCollectionItemGetMany:
			_, _ = mockReadString(conn)
			var cnt uint32
			if err := binary.Read(conn, byteOrder, &cnt); err != nil {
				return false
			}
			for i := uint32(0); i < cnt; i++ {
				if _, err := mockReadString(conn); err != nil {
					return false
				}
			}
			d1, _ := bson.Marshal(bson.M{"_id": "k1", "v": int64(10)})
			resp, _ := bson.Marshal(bson.M{
				"results": []bson.M{{"_id": "k1", "doc": bson.Raw(d1)}},
				"missing": []string{"k2"},
			})
			_ = mockWriteResp(conn, StatusOK, "OK", resp)
			return true
		case cmdBeginEx:
			_, _ = mockReadBytes(conn)
			_ = mockWriteResp(conn, StatusOK, "OK", []byte("tx-mget"))
			return true
		case cmdCommit:
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
			return true
		default:
			return false
		}
	})

	c := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      2,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer c.Close()

	res, err := c.CollectionItemGetMany("items", []string{"k1", "k2"})
	if err != nil {
		t.Fatalf("CollectionItemGetMany: %v", err)
	}
	var doc bson.M
	ok, err := res.DecodeInto("k1", &doc)
	if err != nil || !ok || doc["v"] != int64(10) || len(res.Missing) != 1 || res.Missing[0] != "k2" {
		t.Fatalf("unexpected mget result: ok=%v doc=%+v missing=%v err=%v", ok, doc, res.Missing, err)
	}

	tx, err := c.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	txRes, err := tx.CollectionItemGetMany("items", []string{"k1", "k2"})
	if err != nil || len(txRes.Items) != 1 || len(txRes.Missing) != 1 {
		t.Fatalf("unexpected tx mget result: %+v err=%v", txRes, err)
	}
	_, _ = tx.Commit()
}

func TestLookupClause_2LevelNestedRoundTrip_BSONAndJSON(t *testing.T) {
	lim := 2
	lk := LookupClause{
		FromCollection: "orders",
		LocalField:     "_id",
		ForeignField:   "user_id",
		As:             "orders",
		Filter:         map[string]any{"field": "status", "op": "=", "value": "paid"},
		Projection:     []string{"_id", "total"},
		OrderBy:        []OrderByClause{{Field: "total", Direction: "desc"}},
		Limit:          &lim,
		Lookups: []LookupClause{
			{
				FromCollection: "order_items",
				LocalField:     "_id",
				ForeignField:   "order_id",
				As:             "items",
				Projection:     []string{"sku"},
			},
		},
	}

	rawBSON, err := bson.Marshal(lk)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	var gotBSON LookupClause
	if err := bson.Unmarshal(rawBSON, &gotBSON); err != nil {
		t.Fatalf("bson.Unmarshal: %v", err)
	}
	if gotBSON.FromCollection != "orders" || gotBSON.Limit == nil || *gotBSON.Limit != 2 || len(gotBSON.Lookups) != 1 || gotBSON.Lookups[0].FromCollection != "order_items" {
		t.Fatalf("BSON round-trip mismatch: %+v", gotBSON)
	}

	rawJSON, err := json.Marshal(lk)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var gotJSON LookupClause
	if err := json.Unmarshal(rawJSON, &gotJSON); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if gotJSON.FromCollection != "orders" || gotJSON.Limit == nil || *gotJSON.Limit != 2 || len(gotJSON.OrderBy) != 1 || gotJSON.OrderBy[0].Direction != "desc" || len(gotJSON.Lookups) != 1 || gotJSON.Lookups[0].As != "items" {
		t.Fatalf("JSON round-trip mismatch: %+v", gotJSON)
	}
}

func TestRollupQuery_CausalReadPreferenceAndMinLSN(t *testing.T) {
	var captured RollupQueryRequest
	var sawCaps []string
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdHello:
			raw, err := mockReadBytes(conn)
			if err == nil {
				var hello map[string]any
				_ = bson.Unmarshal(raw, &hello)
				if arr, ok := hello["capabilities"].(bson.A); ok {
					for _, e := range arr {
						if s, ok := e.(string); ok {
							sawCaps = append(sawCaps, s)
						}
					}
				}
			}
			srvHello, _ := bson.Marshal(ServerInfo{ProtocolVersion: 3, ServerVersion: "3.3.0", Role: "primary", Term: 1})
			_ = mockWriteResp(conn, StatusOK, "OK", srvHello)
			return true
		case cmdAuthenticate:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
			return true
		case cmdRollupQuery:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			raw, _ := mockReadBytes(conn)
			_ = bson.Unmarshal(raw, &captured)
			out, _ := bson.Marshal(bson.M{"results": bson.A{bson.M{"day": "2026-12-27", "cnt": int64(3)}}})
			_ = mockWriteResp(conn, StatusOK, "OK", out)
			return true
		default:
			return false
		}
	})
	srv.rawHello = true

	c := NewClient(ClientOptions{
		Host:           srv.host,
		Port:           srv.port,
		Username:       "admin",
		Password:       "adminpass",
		ServerCertPEM:  srv.certPEM,
		PoolSize:       1,
		ReadPreference: ReadSecondaryPreferred,
	})
	if err := c.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer c.Close()
	c.ObserveLSN(77)

	rows, err := c.RollupQuery("sales", "rev_by_day", RollupQueryRequest{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("RollupQuery failed: rows=%v err=%v", rows, err)
	}
	if captured.ReadPreference != ReadSecondaryPreferred || captured.MinLSN != 77 {
		t.Fatalf("expected causal ReadSecondaryPreferred + MinLSN=77, got %+v", captured)
	}
	hasMGet, hasRollups := false, false
	for _, capName := range sawCaps {
		if capName == "mget" {
			hasMGet = true
		}
		if capName == "rollups" {
			hasRollups = true
		}
	}
	if !hasMGet || !hasRollups {
		t.Fatalf("expected CmdHello capabilities to include mget and rollups, got %v", sawCaps)
	}
}
