package client

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func mockWriteWatchSubFrame(conn net.Conn, kind byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = kind
	binary.LittleEndian.PutUint32(hdr[1:5], uint32(len(payload)))
	if _, err := conn.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		_, err := conn.Write(payload)
		return err
	}
	return nil
}

func TestPhaseB_ClientWatchDedicatedSocketHeartbeatAndEnd(t *testing.T) {
	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdWatch:
			rawOpts, err := mockReadBytes(conn)
			if err != nil {
				return false
			}
			var opts WatchOptions
			_ = bson.Unmarshal(rawOpts, &opts)
			if opts.ResumeAfter == "expired-tok" {
				errRaw, _ := bson.Marshal(bson.M{
					"code":      ErrCodeResumeTokenExpired,
					"message":   "WAL segment pruned",
					"retryable": false,
					"details":   bson.M{"current_resume_token": "v1:mockcluster0:0000000000000001:000000000000000a:ffff"},
				})
				_ = mockWriteResp(conn, StatusError, "ERROR: expired", errRaw)
				return true
			}
			ackRaw, _ := bson.Marshal(bson.M{
				"resume_token": "v1:mockcluster0:0000000000000001:0000000000000005:ffff",
				"term":         uint64(1),
				"lsn":          uint64(5),
			})
			_ = mockWriteResp(conn, StatusOK, "OK: Change stream active", ackRaw)

			hbRaw, _ := bson.Marshal(bson.M{
				"resume_token": "v1:mockcluster0:0000000000000001:0000000000000006:ffff",
				"term":         uint64(1),
				"lsn":          uint64(6),
			})
			_ = mockWriteWatchSubFrame(conn, watchFrameHeartbeat, hbRaw)

			evRaw, _ := bson.Marshal(bson.M{
				"id":             "v1:mockcluster0:0000000000000001:0000000000000007:0000",
				"operation_type": "update",
				"cluster_id":     "mock-cluster",
				"term":           uint64(1),
				"lsn":            uint64(7),
				"timestamp":      "2026-12-14T00:00:00.000Z",
				"collection":     "posts",
				"document_key":   "p-1",
				"update_description": bson.M{
					"updated_fields": bson.M{"likes": int64(11)},
					"removed_fields": []string{},
				},
			})
			_ = mockWriteWatchSubFrame(conn, watchFrameEvent, evRaw)

			endRaw, _ := bson.Marshal(bson.M{
				"code":      ErrCodeTenantSuspended,
				"message":   "scale_to_zero",
				"retryable": true,
				"details": bson.M{
					"reason":       "scale_to_zero",
					"resume_token": "v1:mockcluster0:0000000000000001:0000000000000008:ffff",
				},
			})
			_ = mockWriteWatchSubFrame(conn, watchFrameEnd, endRaw)
			return false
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
		PoolSize:      1, // PoolSize=1 proves Watch uses a dedicated non-pooled socket!
	})
	defer db.Close()
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Expired token fails immediately with ErrResumeTokenExpired
	_, expErr := db.Watch(ctx, WatchOptions{ResumeAfter: "expired-tok"})
	if !errors.Is(expErr, ErrResumeTokenExpired) {
		t.Fatalf("expected ErrResumeTokenExpired, got %v", expErr)
	}

	stream, err := db.Watch(ctx, WatchOptions{Collections: []string{"posts"}})
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stream.Close()

	if !stream.Next(ctx) {
		t.Fatalf("expected Next() == true for first event, err=%v", stream.Err())
	}
	ev := stream.Event()
	if ev.OperationType != "update" || ev.DocumentKey != "p-1" || ev.LSN != 7 {
		t.Fatalf("unexpected ChangeEvent: %+v", ev)
	}
	if stream.ResumeToken() != "v1:mockcluster0:0000000000000001:0000000000000007:0000" {
		t.Fatalf("unexpected resume token after event: %s", stream.ResumeToken())
	}

	if stream.Next(ctx) {
		t.Fatalf("expected Next() == false on WatchFrameEnd")
	}
	if !errors.Is(stream.Err(), ErrTenantSuspended) {
		t.Fatalf("expected ErrTenantSuspended on WatchFrameEnd, got %v", stream.Err())
	}
	if stream.ResumeToken() != "v1:mockcluster0:0000000000000001:0000000000000008:ffff" {
		t.Fatalf("expected final resume token from WatchFrameEnd details, got %s", stream.ResumeToken())
	}
}

func TestPhaseC_HybridSearchAndVectorIndexSpecSerialization(t *testing.T) {
	spec := IndexSpec{
		Name:   "idx_vec_emb",
		Type:   "vector",
		Fields: []IndexFieldSpec{{Field: "embedding"}},
		Vector: &VectorIndexOptions{
			Dimensions:     384,
			Metric:         "cosine",
			Quantization:   "int8",
			M:              16,
			EfConstruction: 128,
		},
	}
	rawSpec, err := bson.Marshal(spec)
	if err != nil {
		t.Fatalf("Marshal vector IndexSpec: %v", err)
	}
	var decSpec IndexSpec
	if err := bson.Unmarshal(rawSpec, &decSpec); err != nil {
		t.Fatalf("Unmarshal vector IndexSpec: %v", err)
	}
	if decSpec.Type != "vector" || decSpec.Vector == nil || decSpec.Vector.Dimensions != 384 || decSpec.Vector.Quantization != "int8" {
		t.Fatalf("roundtrip vector IndexSpec mismatch: %+v", decSpec)
	}

	maxD := 0.25
	q := Query{
		Filter: map[string]any{"field": "active", "op": "=", "value": true},
		Search: &TextSearchClause{
			Query:    "distributed engine",
			Operator: "and",
			Phrases:  []string{"low latency"},
			MinScore: 0.5,
		},
		VectorSearch: &VectorSearchClause{
			Field:       "embedding",
			Vector:      []float32{0.5, -0.25, 0.75},
			K:           10,
			EfSearch:    64,
			MaxDistance: &maxD,
		},
	}
	rawQ, err := bson.Marshal(q)
	if err != nil {
		t.Fatalf("Marshal hybrid Query: %v", err)
	}
	var decQ Query
	if err := bson.Unmarshal(rawQ, &decQ); err != nil {
		t.Fatalf("Unmarshal hybrid Query: %v", err)
	}
	if decQ.Search == nil || decQ.Search.Query != "distributed engine" || decQ.VectorSearch == nil || decQ.VectorSearch.K != 10 {
		t.Fatalf("roundtrip hybrid Query mismatch: %+v", decQ)
	}
}
