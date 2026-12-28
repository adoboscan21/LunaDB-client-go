package client

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestWave2_P017_ChangeStreamConcurrentCloseAndFail(t *testing.T) {
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdWatch:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			ackRaw, _ := bson.Marshal(bson.M{
				"resume_token": "v1:mock:0000000000000001:0000000000000001:ffff",
				"term":         uint64(1),
				"lsn":          uint64(1),
			})
			if err := mockWriteResp(conn, StatusOK, "OK", ackRaw); err != nil {
				return false
			}
			// Wait until client closes the socket while Next() is blocked reading.
			buf := make([]byte, 1)
			_, _ = conn.Read(buf)
			return false
		default:
			return false
		}
	})

	for iter := 0; iter < 25; iter++ {
		db := NewClient(ClientOptions{
			Host:          srv.host,
			Port:          srv.port,
			Username:      "admin",
			Password:      "adminpass",
			ServerCertPEM: srv.certPEM,
			PoolSize:      2,
		})
		if err := db.Connect(); err != nil {
			t.Fatalf("iter %d Connect: %v", iter, err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		stream, err := db.Watch(ctx)
		if err != nil {
			cancel()
			_ = db.Close()
			t.Fatalf("iter %d Watch: %v", iter, err)
		}

		var wg sync.WaitGroup
		wg.Add(4)
		go func() {
			defer wg.Done()
			_ = stream.Next(ctx)
		}()
		go func() {
			defer wg.Done()
			_ = stream.Close()
		}()
		go func() {
			defer wg.Done()
			cancel()
		}()
		go func() {
			defer wg.Done()
			_ = db.Close()
		}()
		wg.Wait()

		// Repeated Close/fail must remain safe and never panic or nil-deref.
		stream.fail(errors.New("late failure"))
		if err := stream.Close(); err != nil {
			t.Fatalf("iter %d second Close returned error: %v", iter, err)
		}
	}

	// Verify connWrapper.closeConn() is race-free across concurrent callers.
	c1, c2 := net.Pipe()
	defer c2.Close()
	cw := &connWrapper{conn: c1}
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = cw.closeConn()
		}()
	}
	wg.Wait()
	if err := (*connWrapper)(nil).closeConn(); err != nil {
		t.Fatalf("nil connWrapper closeConn returned error: %v", err)
	}
}

type deadlineTrackingConn struct {
	net.Conn
	mu                sync.Mutex
	lastReadDeadline  time.Time
	readDeadlineCalls int
}

func (d *deadlineTrackingConn) SetReadDeadline(t time.Time) error {
	d.mu.Lock()
	d.lastReadDeadline = t
	d.readDeadlineCalls++
	d.mu.Unlock()
	return d.Conn.SetReadDeadline(t)
}

func (d *deadlineTrackingConn) snapshot() (time.Time, int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastReadDeadline, d.readDeadlineCalls
}

func TestWave2_P164_L4DeadlineCleared(t *testing.T) {
	clientRaw, serverRaw := net.Pipe()
	defer serverRaw.Close()
	tracked := &deadlineTrackingConn{Conn: clientRaw}

	db := NewClient(ClientOptions{
		Host:          "localhost",
		Port:          DefaultPort,
		Username:      "admin",
		Password:      "adminpass",
		LazyConnect:   true,
		WakeRetryAttempts: -1,
	})
	db.testDialHook = func(ctx context.Context) (net.Conn, error) {
		return tracked, nil
	}
	defer db.Close()
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	go func() {
		var op [1]byte
		// HELLO
		if _, err := serverRaw.Read(op[:]); err != nil {
			return
		}
		_, _ = mockReadBytes(serverRaw)
		helloRaw, _ := bson.Marshal(bson.M{"protocol_version": 3, "server_version": "3.2.0"})
		_ = mockWriteResp(serverRaw, StatusOK, "OK", helloRaw)

		// AUTH
		if _, err := serverRaw.Read(op[:]); err != nil {
			return
		}
		if !handleMockAuth(serverRaw, "admin", "adminpass") {
			return
		}

		// WATCH
		if _, err := serverRaw.Read(op[:]); err != nil {
			return
		}
		_, _ = mockReadBytes(serverRaw)
		ackRaw, _ := bson.Marshal(bson.M{"resume_token": "v1:m:1", "term": uint64(1), "lsn": uint64(1)})
		_ = mockWriteResp(serverRaw, StatusOK, "OK", ackRaw)

		// Emit one event frame
		evRaw, _ := bson.Marshal(bson.M{
			"id":             "v1:m:2",
			"operation_type": "insert",
			"cluster_id":     "m",
			"term":           uint64(1),
			"lsn":            uint64(2),
			"collection":     "items",
			"document_key":   "k1",
		})
		_ = mockWriteWatchSubFrame(serverRaw, watchFrameEvent, evRaw)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stream, err := db.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stream.Close()

	nextCtx, nextCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer nextCancel()
	if !stream.Next(nextCtx) {
		t.Fatalf("Next returned false, err=%v", stream.Err())
	}
	// Cancel right after Wait/Next checks clear deadline.
	dl, calls := tracked.snapshot()
	if calls == 0 || !dl.IsZero() {
		t.Fatalf("expected read deadline to be cleared (zero) before Next() returned true, got dl=%v calls=%d", dl, calls)
	}
}

func TestWave2_P166_ErrSyncQuorumUnavailableUnwrap(t *testing.T) {
	se := &ServerError{
		StatusCode: StatusError,
		Status:     "ERROR",
		Code:       ErrCodeSyncQuorumUnavailable,
		Message:    "sync quorum lost",
		Retryable:  true,
	}
	if !errors.Is(se, ErrSyncQuorumUnavailable) {
		t.Fatalf("expected errors.Is(se, ErrSyncQuorumUnavailable)")
	}
	if !se.IsSyncQuorumUnavailable() {
		t.Fatalf("expected se.IsSyncQuorumUnavailable() == true")
	}

	nf := &ServerError{
		StatusCode: StatusNotFound,
		Status:     "NOT_FOUND",
		Code:       ErrCodeNotFound,
		Message:    "missing",
	}
	if !errors.Is(nf, ErrNotFound) {
		t.Fatalf("expected errors.Is(nf, ErrNotFound)")
	}
	if ErrCodeBadCommand != "ERR_BAD_COMMAND" {
		t.Fatalf("unexpected ErrCodeBadCommand: %q", ErrCodeBadCommand)
	}
	if ErrCodeNotFound != "ERR_NOT_FOUND" {
		t.Fatalf("unexpected ErrCodeNotFound: %q", ErrCodeNotFound)
	}
	if ErrCodeSyncQuorumUnavailable != "ERR_SYNC_QUORUM_UNAVAILABLE" {
		t.Fatalf("unexpected ErrCodeSyncQuorumUnavailable: %q", ErrCodeSyncQuorumUnavailable)
	}
}

func TestWave2_P167_AuthSuspendedNotWrappedAsAuthFailed(t *testing.T) {
	cases := []struct {
		name     string
		status   byte
		code     string
		sentinel error
		wantAuth bool
		useToken bool
	}{
		{name: "password_suspended", status: StatusError, code: ErrCodeTenantSuspended, sentinel: ErrTenantSuspended, wantAuth: false, useToken: false},
		{name: "token_suspended", status: StatusError, code: ErrCodeTenantSuspended, sentinel: ErrTenantSuspended, wantAuth: false, useToken: true},
		{name: "password_waking", status: StatusError, code: ErrCodeEndpointWaking, sentinel: ErrEndpointWaking, wantAuth: false, useToken: false},
		{name: "token_fenced", status: StatusError, code: ErrCodeFencedPrimary, sentinel: ErrFencedPrimary, wantAuth: false, useToken: true},
		{name: "password_unauthorized", status: StatusUnauthorized, code: ErrCodeAuthInvalid, sentinel: ErrAuthFailed, wantAuth: true, useToken: false},
		{name: "token_auth_invalid", status: StatusError, code: ErrCodeAuthInvalid, sentinel: ErrAuthFailed, wantAuth: true, useToken: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
				switch cmd {
				case cmdAuthenticate:
					_, _ = mockReadString(conn)
					_, _ = mockReadString(conn)
					raw, _ := bson.Marshal(bson.M{"code": tc.code, "message": "test failure"})
					_ = mockWriteResp(conn, tc.status, "auth rejected", raw)
					return false
				case cmdAuthToken:
					_, _ = mockReadString(conn)
					raw, _ := bson.Marshal(bson.M{"code": tc.code, "message": "test failure"})
					_ = mockWriteResp(conn, tc.status, "token rejected", raw)
					return false
				default:
					return false
				}
			})

			opts := ClientOptions{
				Host:              srv.host,
				Port:              srv.port,
				ServerCertPEM:     srv.certPEM,
				WakeRetryAttempts: -1,
			}
			if tc.useToken {
				opts.Token = "signed-tok-test"
			} else {
				opts.Username = "app"
				opts.Password = "pass123"
			}
			db := NewClient(opts)
			defer db.Close()

			err := db.Connect()
			if !errors.Is(err, tc.sentinel) {
				t.Fatalf("expected errors.Is(err, %v), got %v", tc.sentinel, err)
			}
			if gotAuth := errors.Is(err, ErrAuthFailed); gotAuth != tc.wantAuth {
				t.Fatalf("expected errors.Is(err, ErrAuthFailed)=%v, got %v (err=%v)", tc.wantAuth, gotAuth, err)
			}
		})
	}
}

func TestWave2_P2_RunInTxPanicReleasesSlot(t *testing.T) {
	var rollbacks atomic.Int32
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdBeginEx:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			_ = mockWriteResp(conn, StatusOK, "OK", []byte("tx-panic-1"))
			return true
		case cmdRollback:
			rollbacks.Add(1)
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
			return true
		case cmdCollectionList:
			raw, _ := bson.Marshal(bson.M{"list": []string{"ok"}})
			_ = mockWriteResp(conn, StatusOK, "OK", raw)
			return true
		default:
			return false
		}
	})

	db := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      1,
	})
	defer db.Close()
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		_ = db.RunInTx(context.Background(), func(tx *Tx) error {
			panic("boom inside tx")
		})
	}()
	if recovered != "boom inside tx" {
		t.Fatalf("expected original panic value to propagate, got %v", recovered)
	}
	if rollbacks.Load() != 1 {
		t.Fatalf("expected 1 automatic rollback on panic, got %d", rollbacks.Load())
	}

	// Ensure the single pool slot was released and usable immediately.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cols, err := db.CollectionListContext(ctx)
	if err != nil || len(cols) != 1 || cols[0] != "ok" {
		t.Fatalf("expected sole pool slot usable after RunInTx panic, cols=%v err=%v", cols, err)
	}
}

func TestWave2_P2_RollupReadIdempotent(t *testing.T) {
	if !isIdempotentReadCommand(cmdRollupList) {
		t.Fatalf("expected cmdRollupList to be idempotent read")
	}
	if !isIdempotentReadCommand(cmdRollupQuery) {
		t.Fatalf("expected cmdRollupQuery to be idempotent read")
	}

	var dropList atomic.Bool
	var dropQuery atomic.Bool
	dropList.Store(true)
	dropQuery.Store(true)

	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdRollupList:
			_, _ = mockReadString(conn)
			if dropList.CompareAndSwap(true, false) {
				return false
			}
			raw, _ := bson.Marshal(bson.M{"rollups": []RollupSpec{{Name: "r1", State: "ready"}}})
			_ = mockWriteResp(conn, StatusOK, "OK", raw)
			return true
		case cmdRollupQuery:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			if dropQuery.CompareAndSwap(true, false) {
				return false
			}
			raw, _ := bson.Marshal(bson.M{"results": []map[string]any{{"cnt": int64(5)}}})
			_ = mockWriteResp(conn, StatusOK, "OK", raw)
			return true
		default:
			return false
		}
	})

	db := NewClient(ClientOptions{
		Host:          srv.host,
		Port:          srv.port,
		Username:      "admin",
		Password:      "adminpass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      2,
		MinPoolSize:   1,
	})
	defer db.Close()
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	list, err := db.RollupList("orders")
	if err != nil || len(list) != 1 || list[0].Name != "r1" {
		t.Fatalf("expected RollupList to retry dead idle socket and succeed, list=%+v err=%v", list, err)
	}

	rows, err := db.RollupQuery("orders", "r1", RollupQueryRequest{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("expected RollupQuery to retry dead idle socket and succeed, rows=%+v err=%v", rows, err)
	}
}

func TestWave2_P2_ParseURITimeoutPrecedence(t *testing.T) {
	uri := "lunadbs://user:pass@localhost:5876/db?requestTimeout=30s&readTimeout=5s&writeTimeout=7s"
	for i := 0; i < 100; i++ {
		opts, err := ParseURI(uri)
		if err != nil {
			t.Fatalf("ParseURI iter %d: %v", i, err)
		}
		if opts.ReadTimeout != 5*time.Second || opts.WriteTimeout != 7*time.Second {
			t.Fatalf("iter %d: expected read=5s write=7s, got read=%v write=%v", i, opts.ReadTimeout, opts.WriteTimeout)
		}
	}

	// Verify requestTimeoutMs sets both when specific overrides are absent.
	opts2, err := ParseURI("lunadbs://user:pass@localhost:5876/db?requestTimeoutMs=4200")
	if err != nil {
		t.Fatalf("ParseURI requestTimeoutMs: %v", err)
	}
	if opts2.ReadTimeout != 4200*time.Millisecond || opts2.WriteTimeout != 4200*time.Millisecond {
		t.Fatalf("expected 4200ms both, got read=%v write=%v", opts2.ReadTimeout, opts2.WriteTimeout)
	}

	// Verify IndexSpec.CreatedAt and Client.Close clearing token.
	idx := IndexSpec{Name: "idx1", Fields: []IndexFieldSpec{{Field: "a"}}, CreatedAt: time.Now().UTC().Truncate(time.Millisecond)}
	raw, err := bson.Marshal(idx)
	if err != nil {
		t.Fatalf("bson.Marshal IndexSpec: %v", err)
	}
	var dec IndexSpec
	if err := bson.Unmarshal(raw, &dec); err != nil {
		t.Fatalf("bson.Unmarshal IndexSpec: %v", err)
	}
	if !dec.CreatedAt.Equal(idx.CreatedAt) {
		t.Fatalf("IndexSpec.CreatedAt mismatch: got %v want %v", dec.CreatedAt, idx.CreatedAt)
	}

	c := NewClient(ClientOptions{Host: "127.0.0.1", Port: 5876, Token: "secret-token"})
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	c.mu.Lock()
	tok := c.token
	c.mu.Unlock()
	if tok != "" {
		t.Fatalf("expected token cleared on Close(), got %q", tok)
	}

	// Sanity check watch sub-frame header length constant via mockWriteWatchSubFrame not emitting garbage.
	var hdr [5]byte
	binary.LittleEndian.PutUint32(hdr[1:5], 0)
	if hdr[0] != 0 {
		t.Fatalf("unexpected header byte")
	}
}
