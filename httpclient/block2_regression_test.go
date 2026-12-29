package httpclient

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	client "github.com/adoboscan21/lunadb-client-go/v3"
)

func TestBlock2_IsHTTPReadOperationStrict(t *testing.T) {
	cases := []struct {
		name   string
		method string
		path   string
		body   any
		want   bool
	}{
		{"get_health", http.MethodGet, "/v1/health", nil, true},
		{"get_rollups", http.MethodGet, "/v1/collections/orders/rollups", nil, true},
		{"post_query", http.MethodPost, "/v1/query", map[string]any{}, true},
		{"post_mget_exact", http.MethodPost, "/v1/collections/users/mget", map[string]any{"keys": []string{"a"}}, true},
		{"post_documents_mget_denied", http.MethodPost, "/v1/collections/users/documents/mget", map[string]any{}, false},
		{"post_empty_col_mget_denied", http.MethodPost, "/v1/collections//mget", map[string]any{}, false},
		{"post_trailing_slash_mget_denied", http.MethodPost, "/v1/collections/users/mget/", map[string]any{}, false},
		{"post_extra_seg_mget_denied", http.MethodPost, "/v1/collections/a/b/mget", map[string]any{}, false},
		{"post_rollup_query_exact", http.MethodPost, "/v1/collections/orders/rollups/by_day/query", map[string]any{}, true},
		{"post_rollup_query_empty_name_denied", http.MethodPost, "/v1/collections/orders/rollups//query", map[string]any{}, false},
		{"post_rollup_query_extra_seg_denied", http.MethodPost, "/v1/collections/orders/rollups/a/b/query", map[string]any{}, false},
		{"post_rollup_query_docs_prefix_denied", http.MethodPost, "/v1/collections/orders/documents/rollups/by_day/query", map[string]any{}, false},
		{"post_rollup_create_denied", http.MethodPost, "/v1/collections/orders/rollups", map[string]any{}, false},
		{"post_auth_denied", http.MethodPost, "/v1/auth/token", map[string]any{}, false},
		{"post_rpc_get", http.MethodPost, "/v1/rpc", map[string]any{"op": "get"}, true},
		{"post_rpc_mget", http.MethodPost, "/v1/rpc", map[string]any{"op": "mget"}, true},
		{"post_rpc_query", http.MethodPost, "/v1/rpc", map[string]any{"op": "query"}, true},
		{"post_rpc_collection_list", http.MethodPost, "/v1/rpc", map[string]any{"op": "collection_list"}, true},
		{"post_rpc_index_list", http.MethodPost, "/v1/rpc", map[string]any{"op": "index_list"}, true},
		{"post_rpc_schema_get", http.MethodPost, "/v1/rpc", map[string]any{"op": "schema_get"}, true},
		{"post_rpc_set_denied", http.MethodPost, "/v1/rpc", map[string]any{"op": "set"}, false},
		{"post_rpc_delete_denied", http.MethodPost, "/v1/rpc", map[string]any{"op": "delete"}, false},
		{"post_rpc_mutate_denied", http.MethodPost, "/v1/rpc", map[string]any{"op": "mutate"}, false},
		{"post_rpc_nil_denied", http.MethodPost, "/v1/rpc", nil, false},
		{"patch_query_denied", http.MethodPatch, "/v1/query", map[string]any{}, false},
		{"patch_mget_denied", http.MethodPatch, "/v1/collections/users/mget", map[string]any{}, false},
		{"patch_rollup_query_denied", http.MethodPatch, "/v1/collections/orders/rollups/by_day/query", map[string]any{}, false},
		{"patch_rpc_get_denied", http.MethodPatch, "/v1/rpc", map[string]any{"op": "get"}, false},
		{"put_mget_denied", http.MethodPut, "/v1/collections/users/mget", map[string]any{}, false},
		{"delete_mget_denied", http.MethodDelete, "/v1/collections/users/mget", nil, false},
		{"delete_rollup_query_denied", http.MethodDelete, "/v1/collections/orders/rollups/by_day/query", nil, false},
		{"delete_rpc_get_denied", http.MethodDelete, "/v1/rpc", map[string]any{"op": "get"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isHTTPReadOperation(tc.method, tc.path, tc.body); got != tc.want {
				t.Fatalf("isHTTPReadOperation(%q, %q, %#v) = %v, want %v", tc.method, tc.path, tc.body, got, tc.want)
			}
		})
	}

	// Verify POST/PATCH /v1/collections/users/documents/mget are NOT retried on generic 503
	// and do NOT receive X-LunaDB-Read-Preference headers.
	var docMGetAttempts atomic.Int32
	var sawPrefHdr atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		docMGetAttempts.Add(1)
		sawPrefHdr.Store(r.Header.Get("X-LunaDB-Read-Preference"))
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":        false,
			"code":      "ERR_OVERLOADED",
			"error":     "overloaded",
			"retryable": true,
		})
	}))
	defer srv.Close()

	hc, err := NewClient(Options{
		BaseURL:        srv.URL,
		Token:          "tok",
		MaxWakeRetries: 2,
		ReadPreference: client.ReadSecondaryPreferred,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hc.Close()

	if err := hc.requestJSON(context.Background(), http.MethodPost, "/v1/collections/users/documents/mget", map[string]any{"v": 1}, true, nil); err == nil {
		t.Fatalf("expected error on POST /v1/collections/users/documents/mget 503")
	}
	if docMGetAttempts.Load() != 1 {
		t.Fatalf("expected POST /documents/mget NOT to retry generic 503, got %d attempts", docMGetAttempts.Load())
	}
	if got, _ := sawPrefHdr.Load().(string); got != "" {
		t.Fatalf("expected no X-LunaDB-Read-Preference on POST /documents/mget, got %q", got)
	}

	docMGetAttempts.Store(0)
	if _, err := hc.CollectionItemMutate(context.Background(), "users", "mget", map[string]any{"$set": map[string]any{"a": 1}}, nil, nil); err == nil {
		t.Fatalf("expected error on PATCH /documents/mget 503")
	}
	if docMGetAttempts.Load() != 1 {
		t.Fatalf("expected PATCH /documents/mget NOT to retry generic 503, got %d attempts", docMGetAttempts.Load())
	}
	if got, _ := sawPrefHdr.Load().(string); got != "" {
		t.Fatalf("expected no X-LunaDB-Read-Preference on PATCH /documents/mget, got %q", got)
	}
}

func TestBlock2_TransportResponseHeaderTimeoutZeroAndLongCtxDeadline(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(220 * time.Millisecond):
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok"})
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()

	hc, err := NewClient(Options{
		BaseURL:        srv.URL,
		Token:          "tok",
		DefaultTimeout: 80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hc.Close()

	tr, ok := hc.httpClient.Transport.(*http.Transport)
	if !ok || tr == nil {
		t.Fatalf("expected *http.Transport, got %T", hc.httpClient.Transport)
	}
	if tr.ResponseHeaderTimeout != 0 {
		t.Fatalf("expected ResponseHeaderTimeout=0, got %v", tr.ResponseHeaderTimeout)
	}
	if tr.TLSHandshakeTimeout != 10*time.Second || tr.IdleConnTimeout != 60*time.Second || tr.MaxIdleConnsPerHost != 64 || tr.DialContext == nil || tr.Proxy == nil {
		t.Fatalf("unexpected transport defaults: tls=%v idle=%v maxIdlePerHost=%d dial=%v proxy=%v",
			tr.TLSHandshakeTimeout, tr.IdleConnTimeout, tr.MaxIdleConnsPerHost, tr.DialContext != nil, tr.Proxy != nil)
	}

	// Explicit ctx deadline longer than DefaultTimeout must succeed.
	longCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if res, err := hc.Health(longCtx); err != nil || res.Status != "ok" {
		t.Fatalf("expected request with longer ctx deadline to succeed, res=%+v err=%v", res, err)
	}

	// Without ctx deadline, DefaultTimeout still bounds the request.
	if _, err := hc.Health(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded without ctx deadline, got %v", err)
	}
}

func TestBlock2_InjectCausalReadBodyMapsNoMutationAndPrimaryOverride(t *testing.T) {
	// Direct map[string]any query: injects min_lsn without mutating caller map.
	direct := map[string]any{
		"filter":          map[string]any{"active": true},
		"read_preference": "secondaryPreferred",
	}
	updated, pref, minLSN := injectCausalReadBody(direct, 55)
	if pref != client.ReadSecondaryPreferred || minLSN != 55 {
		t.Fatalf("direct map: got pref=%q minLSN=%d", pref, minLSN)
	}
	updMap, ok := updated.(map[string]any)
	if !ok || updMap["min_lsn"] != uint64(55) {
		t.Fatalf("direct map updated=%#v", updated)
	}
	if _, leaked := direct["min_lsn"]; leaked {
		t.Fatalf("direct caller map was mutated: %#v", direct)
	}

	// Direct map with explicit min_lsn (various numeric types) preserves it.
	for name, rawMin := range map[string]any{
		"uint64":      uint64(120),
		"int":         int(120),
		"int64":       int64(120),
		"float64":     float64(120),
		"json.Number": json.Number("120"),
	} {
		m := map[string]any{"read_preference": client.ReadSecondaryPreferred, "min_lsn": rawMin}
		_, gotPref, gotMin := injectCausalReadBody(m, 55)
		if gotPref != client.ReadSecondaryPreferred || gotMin != 120 {
			t.Fatalf("%s: expected (secondaryPreferred, 120), got (%q, %d)", name, gotPref, gotMin)
		}
	}

	// Wrapped {"query": map[string]any}: injects min_lsn without mutating outer or inner map.
	inner := map[string]any{"read_preference": "secondaryPreferred"}
	outer := map[string]any{"collection": "orders", "query": inner}
	updatedOuter, prefOuter, minOuter := injectCausalReadBody(outer, 77)
	if prefOuter != client.ReadSecondaryPreferred || minOuter != 77 {
		t.Fatalf("wrapped map: got pref=%q minLSN=%d", prefOuter, minOuter)
	}
	outerMap := updatedOuter.(map[string]any)
	innerUpdated := outerMap["query"].(map[string]any)
	if innerUpdated["min_lsn"] != uint64(77) {
		t.Fatalf("wrapped inner missing min_lsn=77: %#v", innerUpdated)
	}
	if _, leaked := inner["min_lsn"]; leaked {
		t.Fatalf("caller inner map was mutated: %#v", inner)
	}

	// End-to-end verification of map causal injection + explicit ReadPrimary override winning over body.
	type capturedReq struct {
		path   string
		pref   string
		minLSN string
		body   map[string]any
	}
	var mu sync.Mutex
	var last capturedReq
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b map[string]any
		_ = json.NewDecoder(r.Body).Decode(&b)
		mu.Lock()
		last = capturedReq{
			path:   r.URL.Path,
			pref:   r.Header.Get("X-LunaDB-Read-Preference"),
			minLSN: r.Header.Get("X-LunaDB-Min-LSN"),
			body:   b,
		}
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "found": true, "value": map[string]any{}, "results": []any{}})
	}))
	defer srv.Close()

	hc, err := NewClient(Options{
		BaseURL:        srv.URL,
		Token:          "tok",
		ReadPreference: client.ReadSecondaryPreferred,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hc.Close()
	hc.ObserveLSN(77)

	// 1. Raw map query with secondaryPreferred injects SessionLSN=77 without mutating caller map.
	callerMap := map[string]any{"read_preference": "secondaryPreferred"}
	if err := hc.CollectionQuery(context.Background(), "orders", callerMap, nil); err != nil {
		t.Fatalf("CollectionQuery raw map: %v", err)
	}
	if _, leaked := callerMap["min_lsn"]; leaked {
		t.Fatalf("CollectionQuery mutated caller raw map: %#v", callerMap)
	}
	mu.Lock()
	qBody := last.body["query"].(map[string]any)
	if last.pref != "secondaryPreferred" || last.minLSN != "77" || qBody["min_lsn"] != float64(77) {
		mu.Unlock()
		t.Fatalf("unexpected raw map secondaryPreferred req: %+v", last)
	}
	mu.Unlock()

	// 2. Explicit WithReadOptions(ReadPrimary) overrides body read_preference in struct, *struct, raw map, RollupQuery, RPC, and GET RPC.
	primaryCtx := WithReadOptions(context.Background(), ReadOptions{ReadPreference: client.ReadPrimary})

	if err := hc.CollectionQuery(primaryCtx, "orders", client.Query{ReadPreference: client.ReadSecondaryPreferred}, nil); err != nil {
		t.Fatalf("CollectionQuery struct primary override: %v", err)
	}
	mu.Lock()
	qBody = last.body["query"].(map[string]any)
	if last.pref != "primary" || last.minLSN != "" || qBody["read_preference"] != "primary" || qBody["min_lsn"] != nil {
		mu.Unlock()
		t.Fatalf("expected struct primary override, got %+v", last)
	}
	mu.Unlock()

	qPtr := &client.Query{ReadPreference: client.ReadSecondaryPreferred}
	if err := hc.CollectionQuery(primaryCtx, "orders", qPtr, nil); err != nil {
		t.Fatalf("CollectionQuery *Query primary override: %v", err)
	}
	if qPtr.ReadPreference != client.ReadSecondaryPreferred || qPtr.MinLSN != 0 {
		t.Fatalf("caller *Query was mutated: %+v", qPtr)
	}
	mu.Lock()
	qBody = last.body["query"].(map[string]any)
	if last.pref != "primary" || qBody["read_preference"] != "primary" {
		mu.Unlock()
		t.Fatalf("expected *Query primary override, got %+v", last)
	}
	mu.Unlock()

	if err := hc.CollectionQuery(primaryCtx, "orders", callerMap, nil); err != nil {
		t.Fatalf("CollectionQuery raw map primary override: %v", err)
	}
	if callerMap["read_preference"] != "secondaryPreferred" {
		t.Fatalf("callerMap was mutated: %#v", callerMap)
	}
	mu.Lock()
	qBody = last.body["query"].(map[string]any)
	if last.pref != "primary" || last.minLSN != "" || qBody["read_preference"] != "primary" || qBody["min_lsn"] != nil {
		mu.Unlock()
		t.Fatalf("expected raw map primary override, got %+v", last)
	}
	mu.Unlock()

	if err := hc.RollupQuery(primaryCtx, "orders", "by_cat", client.RollupQueryRequest{ReadPreference: client.ReadSecondaryPreferred}, nil); err != nil {
		t.Fatalf("RollupQuery primary override: %v", err)
	}
	mu.Lock()
	if last.pref != "primary" || last.minLSN != "" || last.body["read_preference"] != "primary" || last.body["min_lsn"] != nil {
		mu.Unlock()
		t.Fatalf("expected RollupQuery primary override, got %+v", last)
	}
	mu.Unlock()

	rpcInner := map[string]any{"read_preference": "secondaryPreferred"}
	if err := hc.RPC(primaryCtx, map[string]any{"op": "query", "collection": "orders", "query": rpcInner}, nil); err != nil {
		t.Fatalf("RPC query primary override: %v", err)
	}
	if rpcInner["read_preference"] != "secondaryPreferred" {
		t.Fatalf("rpcInner was mutated: %#v", rpcInner)
	}
	mu.Lock()
	qBody = last.body["query"].(map[string]any)
	if last.pref != "primary" || last.minLSN != "" || qBody["read_preference"] != "primary" {
		mu.Unlock()
		t.Fatalf("expected RPC query primary override, got %+v", last)
	}
	mu.Unlock()

	var doc map[string]any
	if _, err := hc.CollectionItemGet(primaryCtx, "orders", "k1", &doc); err != nil {
		t.Fatalf("CollectionItemGet primary override: %v", err)
	}
	mu.Lock()
	if last.pref != "primary" || last.minLSN != "" {
		mu.Unlock()
		t.Fatalf("expected CollectionItemGet explicit primary header, got %+v", last)
	}
	mu.Unlock()

	// Concurrent reuse of the same callerMap across ReadPrimary and ReadSecondaryPreferred under -race.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		usePrimary := i%2 == 0
		go func() {
			defer wg.Done()
			ctx := context.Background()
			if usePrimary {
				ctx = primaryCtx
			}
			for j := 0; j < 5; j++ {
				if err := hc.CollectionQuery(ctx, "orders", callerMap, nil); err != nil {
					t.Errorf("concurrent CollectionQuery: %v", err)
				}
			}
		}()
	}
	wg.Wait()
}
