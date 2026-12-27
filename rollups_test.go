package client

import (
	"context"
	"net"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestRollupsL4WireOpcodes41To44(t *testing.T) {
	var createdSpec RollupSpec
	var deletedCol, deletedName string
	var queryReq RollupQueryRequest

	srv := startMockTLSServer(t, "127.0.0.1:0", func(conn net.Conn, cmd byte) bool {
		switch cmd {
		case cmdAuthenticate:
			return handleMockAuth(conn, "admin", "pass")
		case cmdRollupCreate:
			col, err := mockReadString(conn)
			if err != nil || col != "orders" {
				return false
			}
			specBytes, err := mockReadBytes(conn)
			if err != nil {
				return false
			}
			if err := bson.Unmarshal(specBytes, &createdSpec); err != nil {
				return false
			}
			createdSpec.ID = 7
			createdSpec.State = "ready"
			createdSpec.CreatedAt = time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
			out, _ := bson.Marshal(createdSpec)
			_ = mockWriteResp(conn, StatusOK, "OK", out)
			return true
		case cmdRollupList:
			col, err := mockReadString(conn)
			if err != nil || col != "orders" {
				return false
			}
			out, _ := bson.Marshal(bson.M{"rollups": []RollupSpec{createdSpec}})
			_ = mockWriteResp(conn, StatusOK, "OK", out)
			return true
		case cmdRollupQuery:
			col, err := mockReadString(conn)
			if err != nil || col != "orders" {
				return false
			}
			name, err := mockReadString(conn)
			if err != nil || name != "sales_by_region" {
				return false
			}
			qBytes, err := mockReadBytes(conn)
			if err != nil {
				return false
			}
			if err := bson.Unmarshal(qBytes, &queryReq); err != nil {
				return false
			}
			out, _ := bson.Marshal(bson.M{"results": []bson.M{
				{"region": "us-east", "cnt": int64(42), "total": float64(1234.5)},
			}})
			_ = mockWriteResp(conn, StatusOK, "OK", out)
			return true
		case cmdRollupDelete:
			var err error
			deletedCol, err = mockReadString(conn)
			if err != nil {
				return false
			}
			deletedName, err = mockReadString(conn)
			if err != nil {
				return false
			}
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
		Password:      "pass",
		ServerCertPEM: srv.certPEM,
		PoolSize:      2,
	})
	defer db.Close()
	if err := db.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	lim := 10
	created, err := db.RollupCreate("orders", RollupSpec{
		Name:    "sales_by_region",
		GroupBy: []string{"region"},
		Metrics: []RollupMetricSpec{
			{Alias: "cnt", Func: "count", Field: "*"},
			{Alias: "total", Func: "sum", Field: "amount"},
		},
		PartialFilter: map[string]any{"status": "paid"},
	})
	if err != nil {
		t.Fatalf("RollupCreate: %v", err)
	}
	if created.ID != 7 || created.State != "ready" || created.Name != "sales_by_region" {
		t.Fatalf("unexpected created rollup: %+v", created)
	}

	list, err := db.RollupList("orders")
	if err != nil {
		t.Fatalf("RollupList: %v", err)
	}
	if len(list) != 1 || list[0].Name != "sales_by_region" {
		t.Fatalf("unexpected list: %+v", list)
	}

	rows, err := db.RollupQuery("orders", "sales_by_region", RollupQueryRequest{
		Filter:         map[string]any{"region": "us-east"},
		Having:         map[string]any{"cnt": map[string]any{"$gte": 10}},
		OrderBy:        []OrderByClause{{Field: "total", Direction: "desc"}},
		Limit:          &lim,
		ReadPreference: string(ReadSecondaryPreferred),
		MinLSN:         99,
	})
	if err != nil {
		t.Fatalf("RollupQuery: %v", err)
	}
	if len(rows) != 1 || rows[0]["region"] != "us-east" || queryReq.MinLSN != 99 {
		t.Fatalf("unexpected rows=%v queryReq=%+v", rows, queryReq)
	}

	if _, err := db.RollupDeleteContext(context.Background(), "orders", "sales_by_region"); err != nil {
		t.Fatalf("RollupDelete: %v", err)
	}
	if deletedCol != "orders" || deletedName != "sales_by_region" {
		t.Fatalf("unexpected delete args: col=%q name=%q", deletedCol, deletedName)
	}
}
