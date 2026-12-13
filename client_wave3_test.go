package client

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestWave3_BeginAndBeginExRecoverFromDeadIdleSocketAndEvictSiblings(t *testing.T) {
	var totalAuthedConns atomic.Int32
	var dropFirstBegin atomic.Bool
	dropFirstBegin.Store(true)

	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			if handleMockAuth(conn, "admin", "adminpass") {
				totalAuthedConns.Add(1)
				return true
			}
			return false
		case cmdCollectionList:
			raw, _ := bson.Marshal(bson.M{"list": []string{"users"}})
			_ = mockWriteResp(conn, StatusOK, "OK", raw)
			return true
		case cmdBegin:
			if dropFirstBegin.CompareAndSwap(true, false) {
				// Simulate silent idle socket drop (e.g., server restart / NAT / proxy idle drop).
				return false
			}
			_ = mockWriteResp(conn, StatusOK, "OK", []byte("tx-fresh-1"))
			return true
		case cmdBeginEx:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			if dropFirstBegin.CompareAndSwap(true, false) {
				return false
			}
			_ = mockWriteResp(conn, StatusOK, "OK", []byte("tx-ex-fresh-1"))
			return true
		case cmdRollback:
			_ = mockWriteResp(conn, StatusOK, "OK", nil)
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
		PoolSize:      4,
		MinPoolSize:   3,
	})
	defer db.Close()

	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if got := totalAuthedConns.Load(); got != 3 {
		t.Fatalf("expected 3 pre-warmed connections, got %d", got)
	}

	// 1. Begin() hits dead reused idle socket -> evicts older idle siblings + succeeds via 1 transparent redial.
	tx, err := db.BeginContext(context.Background())
	if err != nil {
		t.Fatalf("BeginContext failed to recover from dead idle socket: %v", err)
	}
	if tx.ID() != "tx-fresh-1" {
		t.Fatalf("unexpected tx ID %q", tx.ID())
	}
	// All 3 old generation idle sockets should have been evicted/replaced by 1 fresh dial (total dials = 4).
	db.mu.Lock()
	idleCountDuringTx := len(db.idle)
	db.mu.Unlock()
	if idleCountDuringTx != 0 {
		t.Fatalf("expected stale idle sibling sockets to be evicted, got %d remaining", idleCountDuringTx)
	}
	if _, err := tx.Rollback(); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	// 2. BeginEx() hits dead reused idle socket -> recovers via 1 transparent redial.
	dropFirstBegin.Store(true)
	txEx, err := db.BeginExContext(context.Background(), TxOptions{ReadOnly: true, TimeoutMs: 2000})
	if err != nil {
		t.Fatalf("BeginExContext failed to recover from dead idle socket: %v", err)
	}
	if txEx.ID() != "tx-ex-fresh-1" {
		t.Fatalf("unexpected txEx ID %q", txEx.ID())
	}
	_, _ = txEx.Rollback()
}

func TestWave3_HALifecycleStructuredErrorsEvictSocketAndIdlePool(t *testing.T) {
	codes := []struct {
		code     string
		sentinel error
	}{
		{code: ErrCodeFencedPrimary, sentinel: ErrFencedPrimary},
		{code: ErrCodeTenantSuspended, sentinel: ErrTenantSuspended},
		{code: ErrCodeEndpointWaking, sentinel: ErrEndpointWaking},
	}

	for _, tc := range codes {
		t.Run(tc.code, func(t *testing.T) {
			var returnCode atomic.Bool
			var dials atomic.Int32

			srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
				switch cmd {
				case cmdAuthenticate:
					if handleMockAuth(conn, "admin", "adminpass") {
						dials.Add(1)
						return true
					}
					return false
				case cmdCollectionList:
					if returnCode.Load() {
						errDoc, _ := bson.Marshal(bson.M{
							"code":      tc.code,
							"message":   "simulated lifecycle state",
							"retryable": tc.code != ErrCodeTenantSuspended,
						})
						_ = mockWriteResp(conn, StatusError, "lifecycle fence", errDoc)
						return true
					}
					raw, _ := bson.Marshal(bson.M{"list": []string{"ok_col"}})
					_ = mockWriteResp(conn, StatusOK, "OK", raw)
					return true
				default:
					return false
				}
			})

			db := NewClient(ClientOptions{
				Host:              srv.host,
				Port:              srv.port,
				Username:          "admin",
				Password:          "adminpass",
				ServerCertPEM:     srv.certPEM,
				PoolSize:          4,
				MinPoolSize:       3,
				WakeRetryAttempts: -1,
			})
			defer db.Close()

			if err := db.Connect(); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			time.Sleep(5 * time.Millisecond)

			returnCode.Store(true)
			_, err := db.CollectionList()
			if !errors.Is(err, tc.sentinel) {
				t.Fatalf("expected errors.Is(%v), got %v", tc.sentinel, err)
			}

			db.mu.Lock()
			idleRemaining := len(db.idle)
			activeRemaining := db.activeSlots
			db.mu.Unlock()
			if idleRemaining != 0 || activeRemaining != 0 {
				t.Fatalf("expected 0 idle and 0 active connections after %s eviction, got idle=%d active=%d",
					tc.code, idleRemaining, activeRemaining)
			}
		})
	}
}
