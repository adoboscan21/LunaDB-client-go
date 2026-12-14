package httpclient_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	client "github.com/adoboscan21/lunadb-client-go/v2"
	"github.com/adoboscan21/lunadb-client-go/v2/httpclient"
)

func TestPhaseH_CausalSessionLSN_And_ReadPreferenceHeaders(t *testing.T) {
	var mu sync.Mutex
	var lastPref, lastMinLSN string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastPref = r.Header.Get("X-LunaDB-Read-Preference")
		lastMinLSN = r.Header.Get("X-LunaDB-Min-LSN")
		mu.Unlock()

		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)

		switch {
		case r.URL.Path == "/v1/rpc" && body["op"] == "set":
			w.Header().Set("X-LunaDB-LSN", "142")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":         true,
				"key":        "k1",
				"commit_lsn": 142,
				"value":      map[string]any{"_id": "k1", "v": 1},
			})
		case r.URL.Path == "/v1/rpc" && body["op"] == "get":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":    true,
				"found": true,
				"value": map[string]any{"_id": "k1", "v": 1},
			})
		case r.URL.Path == "/v1/query":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":      true,
				"results": []any{map[string]any{"_id": "k1", "v": 1}},
			})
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

	// 1. Write updates SessionLSN() automatically from X-LunaDB-LSN / commit_lsn!
	if err := cli.CollectionItemSet(context.Background(), "items", "k1", map[string]any{"v": 1}, nil); err != nil {
		t.Fatalf("CollectionItemSet: %v", err)
	}
	if cli.SessionLSN() != 142 {
		t.Fatalf("expected SessionLSN()=142 after write, got %d", cli.SessionLSN())
	}

	// 2. Default ReadPrimary omits X-LunaDB-Read-Preference (100% v2.1 backward compatible)!
	var got map[string]any
	if found, err := cli.CollectionItemGet(context.Background(), "items", "k1", &got); err != nil || !found {
		t.Fatalf("CollectionItemGet default failed: found=%v err=%v", found, err)
	}
	mu.Lock()
	if lastPref != "" || lastMinLSN != "" {
		mu.Unlock()
		t.Fatalf("expected default ReadPrimary to omit read-pref headers, got pref=%q min=%q", lastPref, lastMinLSN)
	}
	mu.Unlock()

	// 3. Per-request WithReadOptions(ReadSecondaryPreferred) attaches X-LunaDB-Read-Preference + causal SessionLSN!
	roCtx := httpclient.WithReadOptions(context.Background(), httpclient.ReadOptions{
		ReadPreference: client.ReadSecondaryPreferred,
	})
	var rows []map[string]any
	if err := cli.CollectionQuery(roCtx, "items", map[string]any{}, &rows); err != nil {
		t.Fatalf("CollectionQuery secondaryPreferred: %v", err)
	}
	mu.Lock()
	if lastPref != "secondaryPreferred" || lastMinLSN != "142" {
		mu.Unlock()
		t.Fatalf("expected secondaryPreferred + X-LunaDB-Min-LSN=142, got pref=%q min=%q", lastPref, lastMinLSN)
	}
	mu.Unlock()

	// 4. Client-level SetReadPreference(ReadSecondaryPreferred) + ObserveLSN monotonic CAS!
	cli.ObserveLSN(100) // lower than 142 -> ignored
	if cli.SessionLSN() != 142 {
		t.Fatalf("expected monotonic SessionLSN()=142, got %d", cli.SessionLSN())
	}
	cli.ObserveLSN(250)
	cli.SetReadPreference(client.ReadSecondaryPreferred)
	if _, err := cli.CollectionItemGet(context.Background(), "items", "k1", &got); err != nil {
		t.Fatalf("CollectionItemGet client-level secondaryPreferred: %v", err)
	}
	mu.Lock()
	if lastPref != "secondaryPreferred" || lastMinLSN != "250" {
		mu.Unlock()
		t.Fatalf("expected secondaryPreferred + X-LunaDB-Min-LSN=250, got pref=%q min=%q", lastPref, lastMinLSN)
	}
	mu.Unlock()
}
