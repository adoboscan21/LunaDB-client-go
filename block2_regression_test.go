package client

import (
	"encoding/binary"
	"errors"
	"net"
	"sync"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

func TestBlock2_ExecuteFrameObserveLSNOnlyOnWrites(t *testing.T) {
	readAndNonWriteCmds := []byte{
		cmdCollectionList,
		cmdCollectionIndexList,
		cmdCollectionItemGet,
		cmdCollectionItemGetMany,
		cmdCollectionItemList,
		cmdCollectionQuery,
		cmdCollectionSchemaGet,
		cmdRollupList,
		cmdRollupQuery,
		cmdWatch,
		cmdBackup,
		cmdCompact,
		cmdAuthenticate,
		cmdAuthToken,
		cmdTokenIssue,
		cmdHello,
		cmdBeginEx,
		cmdRollback,
	}
	for _, cmd := range readAndNonWriteCmds {
		if isWriteCommand(cmd) {
			t.Fatalf("expected non-write opcode %d to return false from isWriteCommand", cmd)
		}
	}

	writeCmds := []byte{
		cmdCollectionCreate,
		cmdCollectionDelete,
		cmdCollectionIndexDelete,
		cmdCollectionItemSet,
		cmdCollectionItemSetMany,
		cmdCollectionItemDelete,
		cmdCollectionItemDeleteMany,
		cmdCollectionItemUpdateMany,
		cmdCollectionUpdateWhere,
		cmdCollectionDeleteWhere,
		cmdChangeUserPassword,
		cmdUserCreate,
		cmdUserUpdate,
		cmdUserDelete,
		cmdRestore,
		cmdCommit,
		cmdIndexCreateEx,
		cmdCollectionSchemaSet,
		cmdAnalyze,
		cmdCollectionItemMutate,
		cmdRollupCreate,
		cmdRollupDelete,
	}
	for _, cmd := range writeCmds {
		if !isWriteCommand(cmd) {
			t.Fatalf("expected write opcode %d to return true from isWriteCommand", cmd)
		}
	}

	poisonDoc, err := bson.Marshal(bson.M{"_id": "d1", "commit_lsn": int64(999999)})
	if err != nil {
		t.Fatalf("marshal poison doc: %v", err)
	}
	poisonQuery, err := bson.Marshal(bson.M{"commit_lsn": int64(888888), "results": []bson.M{{"_id": "d1", "commit_lsn": int64(888888)}}})
	if err != nil {
		t.Fatalf("marshal poison query: %v", err)
	}
	poisonList, err := bson.Marshal(bson.M{"commit_lsn": int64(777777), "list": []string{"items"}})
	if err != nil {
		t.Fatalf("marshal poison list: %v", err)
	}
	poisonRollups, err := bson.Marshal(bson.M{"commit_lsn": int64(666666), "rollups": []RollupSpec{}})
	if err != nil {
		t.Fatalf("marshal poison rollups: %v", err)
	}

	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "adminpass")
		case cmdCollectionItemGet:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			return mockWriteResp(conn, StatusOK, "OK", poisonDoc) == nil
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
			return mockWriteResp(conn, StatusOK, "OK", poisonQuery) == nil
		case cmdCollectionQuery:
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			return mockWriteResp(conn, StatusOK, "OK", poisonQuery) == nil
		case cmdRollupQuery:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			return mockWriteResp(conn, StatusOK, "OK", poisonQuery) == nil
		case cmdRollupList:
			_, _ = mockReadString(conn)
			return mockWriteResp(conn, StatusOK, "OK", poisonRollups) == nil
		case cmdCollectionList:
			return mockWriteResp(conn, StatusOK, "OK", poisonList) == nil
		case cmdCollectionIndexList:
			_, _ = mockReadString(conn)
			return mockWriteResp(conn, StatusOK, "OK", poisonList) == nil
		case cmdCollectionSchemaGet:
			_, _ = mockReadString(conn)
			return mockWriteResp(conn, StatusOK, "OK", poisonDoc) == nil
		case cmdCollectionItemSet:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			raw, _ := bson.Marshal(bson.M{"commit_lsn": int64(42), "document": bson.M{"_id": "k1"}})
			return mockWriteResp(conn, StatusOK, "OK", raw) == nil
		case cmdCollectionItemMutate:
			_, _ = mockReadString(conn)
			_, _ = mockReadString(conn)
			_, _ = mockReadBytes(conn)
			raw, _ := bson.Marshal(bson.M{"matched": true, "modified": true, "commit_lsn": int64(84)})
			return mockWriteResp(conn, StatusOK, "OK", raw) == nil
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
	})
	defer db.Close()
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	// Read opcodes with commit_lsn in payload must NOT poison SessionLSN.
	if _, err := db.CollectionItemGet("items", "d1"); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if _, err := db.CollectionItemGetMany("items", []string{"d1"}); err != nil {
		t.Fatalf("MGet: %v", err)
	}
	if _, err := db.CollectionQuery("items", Query{}); err != nil {
		t.Fatalf("Query: %v", err)
	}
	if _, err := db.RollupQuery("items", "r1", RollupQueryRequest{}); err != nil {
		t.Fatalf("RollupQuery: %v", err)
	}
	if _, err := db.RollupList("items"); err != nil {
		t.Fatalf("RollupList: %v", err)
	}
	if _, err := db.CollectionList(); err != nil {
		t.Fatalf("CollectionList: %v", err)
	}
	if _, err := db.CollectionIndexList("items"); err != nil {
		t.Fatalf("CollectionIndexList: %v", err)
	}
	if _, err := db.CollectionSchemaGet("items"); err != nil {
		t.Fatalf("CollectionSchemaGet: %v", err)
	}
	if got := db.SessionLSN(); got != 0 {
		t.Fatalf("expected SessionLSN=0 after read commands containing commit_lsn, got %d", got)
	}

	// Write opcodes DO advance SessionLSN.
	if _, err := db.CollectionItemSet("items", "k1", bson.M{"v": 1}); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if got := db.SessionLSN(); got != 42 {
		t.Fatalf("expected SessionLSN=42 after Set, got %d", got)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			_, _ = db.CollectionItemGet("items", "d1")
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := db.CollectionItemMutate("items", "k1", Update().Inc("v", 1)); err != nil {
			t.Errorf("Mutate: %v", err)
		}
	}()
	wg.Wait()

	if got := db.SessionLSN(); got != 84 {
		t.Fatalf("expected SessionLSN=84 after concurrent Mutate + poisoned Gets, got %d", got)
	}
}

func TestBlock2_ServerErrorStatusNotFoundUnwrapsWithoutCode(t *testing.T) {
	bareNotFound := &ServerError{
		StatusCode: StatusNotFound,
		Status:     "NOT_FOUND",
		Message:    "key missing",
	}
	if !errors.Is(bareNotFound, ErrNotFound) {
		t.Fatalf("expected bare StatusNotFound ServerError to unwrap to ErrNotFound, got %v", bareNotFound)
	}

	respErr := (&CommandResponse{
		StatusCode: StatusNotFound,
		Status:     "NOT_FOUND",
		Message:    "missing document",
	}).Err()
	if !errors.Is(respErr, ErrNotFound) {
		t.Fatalf("expected CommandResponse(StatusNotFound).Err() to match ErrNotFound, got %v", respErr)
	}

	structuredOther := &ServerError{
		StatusCode: StatusNotFound,
		Status:     "NOT_FOUND",
		Code:       ErrCodeResumeTokenExpired,
		Message:    "token expired",
	}
	if !errors.Is(structuredOther, ErrResumeTokenExpired) {
		t.Fatalf("expected structured code to still unwrap to ErrResumeTokenExpired")
	}
	if errors.Is(structuredOther, ErrNotFound) {
		t.Fatalf("expected non-ErrCodeNotFound structured code not to be overwritten with ErrNotFound")
	}

	plainError := &ServerError{
		StatusCode: StatusError,
		Status:     "ERROR",
		Message:    "generic failure",
	}
	if errors.Is(plainError, ErrNotFound) {
		t.Fatalf("expected StatusError without code not to match ErrNotFound")
	}
}
