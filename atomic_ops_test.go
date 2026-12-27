package client

import (
	"context"
	"errors"
	"net"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

func TestPhaseA_UpdateOpsBuilderAndCommitLSN(t *testing.T) {
	ops := Update().
		Inc("stats.likes", 3).
		Set("profile.handle", "@luna").
		Unset("legacy_flag").
		Min("stats.low_score", 10).
		Max("stats.high_score", 99).
		PushEach("recent_events", []any{"e1", "e2"}, -5).
		AddToSetEach("tags", []any{"go", "edge"}).
		Pull("blocked", "spam")

	doc := ops.Build()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal(UpdateOps): %v", err)
	}
	var decoded bson.M
	if err := bson.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("bson.Unmarshal(UpdateOps): %v", err)
	}
	for _, k := range []string{"$inc", "$set", "$unset", "$min", "$max", "$push", "$addToSet", "$pull"} {
		if _, ok := decoded[k]; !ok {
			t.Fatalf("missing operator %s in built UpdateOps: %+v", k, decoded)
		}
	}

	rawLSN, _ := bson.Marshal(bson.M{"commit_lsn": int64(9001)})
	respBSON := &CommandResponse{StatusCode: StatusOK, Status: "OK", Message: "OK", RawData: rawLSN}
	if got := respBSON.CommitLSN(); got != 9001 {
		t.Fatalf("expected CommitLSN=9001 from BSON payload, got %d", got)
	}
	// Plain text message tags [lsn=...] are no longer scraped under Zero-Legacy v3.2.
	respMsgOnly := &CommandResponse{StatusCode: StatusOK, Status: "OK", Message: "OK: Mutated [lsn=4281]"}
	if got := respMsgOnly.CommitLSN(); got != 0 {
		t.Fatalf("expected CommitLSN=0 without BSON commit_lsn, got %d", got)
	}
}

func TestPhaseA_CollectionItemMutateAndTxMutateWire(t *testing.T) {
	var seenCol, seenKey string
	var seenReq bson.M
	var txMutateCalls int

	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdBeginEx:
			if _, err := mockReadBytes(conn); err != nil {
				return false
			}
			_ = mockWriteResp(conn, StatusOK, "OK", []byte("tx-mut-1"))
			return true
		case cmdCommit:
			raw, _ := bson.Marshal(bson.M{"commit_lsn": int64(777)})
			_ = mockWriteResp(conn, StatusOK, "OK: Committed", raw)
			return true
		case cmdCollectionItemMutate:
			col, err1 := mockReadString(conn)
			key, err2 := mockReadString(conn)
			reqBytes, err3 := mockReadBytes(conn)
			if err1 != nil || err2 != nil || err3 != nil {
				return false
			}
			seenCol = col
			seenKey = key
			seenReq = bson.M{}
			if err := bson.Unmarshal(reqBytes, &seenReq); err != nil {
				return false
			}
			if key == "overflow" {
				errRaw, _ := bson.Marshal(bson.M{
					"code":      ErrCodeNumericOverflow,
					"message":   "int64 addition overflow on stats.likes",
					"retryable": false,
				})
				_ = mockWriteResp(conn, StatusBadRequest, "BAD_REQUEST: overflow", errRaw)
				return true
			}
			txMutateCalls++
			afterDoc, _ := bson.Marshal(bson.M{"_id": key, "likes": int64(42)})
			respRaw, _ := bson.Marshal(bson.M{
				"matched":    true,
				"modified":   true,
				"upserted":   false,
				"exists":     true,
				"key":        key,
				"commit_lsn": int64(512),
				"document":   bson.Raw(afterDoc),
			})
			_ = mockWriteResp(conn, StatusOK, "OK: Mutated", respRaw)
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
	})
	defer db.Close()

	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	res, err := db.CollectionItemMutate(
		"posts",
		"post-1",
		Update().Inc("likes", 1).AddToSet("tags", "hot"),
		MutateOptions{
			Condition:      map[string]any{"archived": false},
			Upsert:         true,
			ReturnDocument: "after",
		},
	)
	if err != nil {
		t.Fatalf("CollectionItemMutate failed: %v", err)
	}
	if seenCol != "posts" || seenKey != "post-1" {
		t.Fatalf("unexpected wire target col=%q key=%q", seenCol, seenKey)
	}
	if seenReq["upsert"] != true || seenReq["return_document"] != "after" || seenReq["condition"] == nil {
		t.Fatalf("unexpected wire request options: %+v", seenReq)
	}
	if !res.Matched || !res.Modified || res.CommitLSN != 512 {
		t.Fatalf("unexpected MutateResult metadata: %+v", res)
	}
	var after struct {
		ID    string `bson:"_id"`
		Likes int64  `bson:"likes"`
	}
	if err := res.Value(&after); err != nil {
		t.Fatalf("Value: %v", err)
	}
	if after.ID != "post-1" || after.Likes != 42 {
		t.Fatalf("unexpected decoded after doc: %+v", after)
	}

	// Structured atomic error unwrapping
	_, err = db.CollectionItemMutateContext(context.Background(), "posts", "overflow", Update().Inc("likes", 1))
	if !errors.Is(err, ErrNumericOverflow) {
		t.Fatalf("expected errors.Is(err, ErrNumericOverflow), got %v", err)
	}

	// Transactional CollectionItemMutate + CommitLSN
	tx, err := db.Begin()
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	txRes, err := tx.CollectionItemMutate("posts", "post-tx", Update().Inc("likes", 5))
	if err != nil || !txRes.Modified {
		t.Fatalf("tx.CollectionItemMutate failed: res=%+v err=%v", txRes, err)
	}
	commitResp, err := tx.Commit()
	if err != nil || commitResp.CommitLSN() != 777 {
		t.Fatalf("tx.Commit expected CommitLSN=777, got lsn=%d err=%v", commitResp.CommitLSN(), err)
	}
}
