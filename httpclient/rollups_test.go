package httpclient_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	client "github.com/adoboscan21/lunadb-client-go/v3"
	"github.com/adoboscan21/lunadb-client-go/v3/httpclient"
)

func TestRollupsHTTPRESTAndCausalHeaders(t *testing.T) {
	var mu sync.Mutex
	var lastMethod, lastPath, lastPref, lastMinLSN string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastMethod = r.Method
		lastPath = r.URL.Path
		lastPref = r.Header.Get("X-LunaDB-Read-Preference")
		lastMinLSN = r.Header.Get("X-LunaDB-Min-LSN")
		mu.Unlock()

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/collections/orders/rollups":
			var spec client.RollupSpec
			_ = json.NewDecoder(r.Body).Decode(&spec)
			spec.ID = 3
			spec.State = "ready"
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "rollup": spec})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/collections/orders/rollups":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"rollups": []map[string]any{
					{"id": 3, "name": "by_cat", "group_by": []string{"category"}, "state": "ready", "metrics": []map[string]any{{"alias": "cnt", "func": "count", "field": "*"}}},
				},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/collections/orders/rollups/by_cat/query":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":      true,
				"results": []map[string]any{{"category": "books", "cnt": 12}},
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/collections/orders/rollups/by_cat":
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cli, err := httpclient.NewClient(httpclient.Options{
		BaseURL:  srv.URL,
		Username: "app",
		Password: "secret",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	cli.ObserveLSN(77)

	created, err := cli.RollupCreate(context.Background(), "orders", client.RollupSpec{
		Name:    "by_cat",
		GroupBy: []string{"category"},
		Metrics: []client.RollupMetricSpec{{Alias: "cnt", Func: "count", Field: "*"}},
	})
	if err != nil || created.ID != 3 || created.State != "ready" {
		t.Fatalf("RollupCreate: created=%+v err=%v", created, err)
	}

	list, err := cli.RollupList(context.Background(), "orders")
	if err != nil || len(list) != 1 || list[0].Name != "by_cat" {
		t.Fatalf("RollupList: list=%+v err=%v", list, err)
	}

	var rows []map[string]any
	roCtx := httpclient.WithReadOptions(context.Background(), httpclient.ReadOptions{
		ReadPreference: client.ReadSecondaryPreferred,
	})
	if err := cli.RollupQuery(roCtx, "orders", "by_cat", client.RollupQueryRequest{Offset: 0}, &rows); err != nil {
		t.Fatalf("RollupQuery: %v", err)
	}
	if len(rows) != 1 || rows[0]["category"] != "books" {
		t.Fatalf("unexpected rows: %+v", rows)
	}
	mu.Lock()
	if lastPref != "secondaryPreferred" || lastMinLSN != "77" {
		mu.Unlock()
		t.Fatalf("expected causal headers on rollup query, got pref=%q minLSN=%q", lastPref, lastMinLSN)
	}
	mu.Unlock()

	if err := cli.RollupDelete(context.Background(), "orders", "by_cat"); err != nil {
		t.Fatalf("RollupDelete: %v", err)
	}
	mu.Lock()
	if lastMethod != http.MethodDelete || lastPath != "/v1/collections/orders/rollups/by_cat" {
		mu.Unlock()
		t.Fatalf("unexpected delete call: %s %s", lastMethod, lastPath)
	}
	mu.Unlock()
}
