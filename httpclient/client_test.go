package httpclient

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	client "github.com/adoboscan21/lunadb-client-go/v3"
)

func testCertPEM(srv *httptest.Server) []byte {
	return pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: srv.Certificate().Raw,
	})
}

func TestHTTPClientParityWakeRetryAndAutoReauth(t *testing.T) {
	var wakeAttempts atomic.Int32
	var tokenIssues atomic.Int32
	var seenEndpoint atomic.Value

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ep := r.Header.Get("X-LunaDB-Endpoint"); ep != "" {
			seenEndpoint.Store(ep)
		}
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/v1/health":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":     "ok",
				"version":    "3.2.0",
				"role":       "primary",
				"cluster_id": "cls-1",
				"term":       3,
			})
		case "/v1/auth/token":
			n := tokenIssues.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":         true,
				"token":      "tok-fresh-" + string(rune('0'+n)),
				"username":   "appuser",
				"expires_at": time.Now().Add(5 * time.Minute).UTC().Format(time.RFC3339),
			})
		case "/v1/query":
			auth := r.Header.Get("Authorization")
			if auth == "Bearer expired-token" {
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":        false,
					"code":      client.ErrCodeAuthInvalid,
					"error":     "session token expired",
					"retryable": false,
				})
				return
			}
			if !strings.HasPrefix(auth, "Bearer tok-fresh-") && !strings.HasPrefix(auth, "Basic ") {
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":    false,
					"code":  client.ErrCodeAuthInvalid,
					"error": "missing auth",
				})
				return
			}
			if wakeAttempts.Add(1) == 1 {
				w.WriteHeader(http.StatusAccepted)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":        false,
					"code":      client.ErrCodeEndpointWaking,
					"error":     "endpoint is waking up",
					"retryable": true,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":          true,
				"results":     []map[string]any{{"_id": "u1", "name": "Ada"}},
				"next_cursor": "cur-2",
			})
		case "/v1/collections/items/mget":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":        true,
				"documents": map[string]any{"k1": map[string]any{"_id": "k1", "v": 42}},
				"missing":   []string{"k2"},
			})
		case "/v1/rpc":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			switch body["op"] {
			case "collection_list":
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "collections": []string{"users"}})
			case "get":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":    true,
					"found": true,
					"value": map[string]any{"_id": body["key"], "score": 42},
				})
			case "analyze":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":                  true,
					"collection":          body["collection"],
					"analyzed_indexes":    2,
					"estimated_doc_count": 150,
				})
			default:
				w.WriteHeader(http.StatusForbidden)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":        false,
					"code":      client.ErrCodeQuotaExceeded,
					"error":     "disk quota exceeded",
					"retryable": false,
				})
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hc, err := NewClient(Options{
		BaseURL:        srv.URL,
		Endpoint:       "ep-tenant-alpha",
		Username:       "appuser",
		Password:       "TestOnlyPass#2026",
		Token:          "expired-token",
		MaxWakeRetries: 2,
		ServerCertPEM:  testCertPEM(srv),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if strings.Contains(Options{Password: "secret", Token: "tok"}.String(), "secret") {
		t.Fatalf("Options.String leaked password")
	}

	ctx := context.Background()
	health, err := hc.Health(ctx)
	if err != nil || health.Status != "ok" || health.Term != 3 {
		t.Fatalf("Health unexpected: %+v err=%v", health, err)
	}

	// Expired token triggers 1 automatic Authenticate() + retries through 202 ERR_ENDPOINT_WAKING.
	var rows []map[string]any
	page, err := hc.CollectionQueryPage(ctx, "users", map[string]any{"limit": 10}, &rows)
	if err != nil {
		t.Fatalf("CollectionQueryPage: %v", err)
	}
	if len(rows) != 1 || rows[0]["name"] != "Ada" || page.NextCursor != "cur-2" {
		t.Fatalf("unexpected query page: rows=%+v cursor=%q", rows, page.NextCursor)
	}
	if tokenIssues.Load() != 1 {
		t.Fatalf("expected 1 automatic token refresh, got %d", tokenIssues.Load())
	}
	if gotEP, _ := seenEndpoint.Load().(string); gotEP != "ep-tenant-alpha" {
		t.Fatalf("expected X-LunaDB-Endpoint header ep-tenant-alpha, got %q", gotEP)
	}

	// Concurrent RPC calls under -race
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cols, lErr := hc.CollectionList(ctx)
			if lErr != nil || len(cols) != 1 || cols[0] != "users" {
				t.Errorf("CollectionList: cols=%v err=%v", cols, lErr)
			}
			var doc map[string]any
			found, gErr := hc.CollectionItemGet(ctx, "users", "u1", &doc)
			if gErr != nil || !found {
				t.Errorf("CollectionItemGet: found=%v err=%v", found, gErr)
			}
			an, aErr := hc.CollectionAnalyze(ctx, "users")
			if aErr != nil || an.AnalyzedIndexes != 2 || an.EstimatedDocCount != 150 {
				t.Errorf("CollectionAnalyze: %+v err=%v", an, aErr)
			}
		}()
	}
	wg.Wait()

	// Structured error unwrapping parity
	err = hc.RPC(ctx, map[string]any{"op": "set"}, nil)
	if !errors.Is(err, client.ErrQuotaExceeded) {
		t.Fatalf("expected errors.Is(err, ErrQuotaExceeded), got %v", err)
	}
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || !httpErr.IsQuotaExceeded() {
		t.Fatalf("expected *HTTPError.IsQuotaExceeded(), got %v", err)
	}

	mgetRes, mErr := hc.CollectionItemGetMany(ctx, "items", []string{"k1", "k2"})
	if mErr != nil || len(mgetRes.Missing) != 1 || mgetRes.Missing[0] != "k2" {
		t.Fatalf("CollectionItemGetMany failed: res=%+v err=%v", mgetRes, mErr)
	}
	var mgDoc map[string]any
	if ok, dErr := mgetRes.DecodeInto("k1", &mgDoc); dErr != nil || !ok {
		t.Fatalf("mget DecodeInto failed: ok=%v err=%v", ok, dErr)
	}
}

func TestHTTPClientCollectionItemMutate(t *testing.T) {
	var seenMethod, seenPath string
	var seenBody map[string]any

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenMethod = r.Method
		seenPath = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&seenBody)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-LunaDB-LSN", "1048")

		if strings.HasSuffix(r.URL.Path, "/immutable") {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok":        false,
				"code":      client.ErrCodeImmutableField,
				"error":     "cannot mutate immutable field _id",
				"retryable": false,
			})
			return
		}

		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":         true,
			"matched":    true,
			"modified":   true,
			"upserted":   false,
			"exists":     true,
			"key":        "post-edge-1",
			"commit_lsn": 1048,
			"value": map[string]any{
				"_id":   "post-edge-1",
				"likes": 19,
			},
		})
	}))
	defer srv.Close()

	hc, err := NewClient(Options{
		BaseURL:       srv.URL,
		Token:         "tok-valid",
		ServerCertPEM: testCertPEM(srv),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	var doc struct {
		ID    string `json:"_id"`
		Likes int64  `json:"likes"`
	}
	res, err := hc.CollectionItemMutate(
		context.Background(),
		"posts",
		"post-edge-1",
		client.Update().Inc("likes", 1).Set("meta.hot", true),
		&client.MutateOptions{
			Condition:      map[string]any{"archived": false},
			Upsert:         true,
			ReturnDocument: "after",
		},
		&doc,
	)
	if err != nil {
		t.Fatalf("CollectionItemMutate HTTP failed: %v", err)
	}
	if seenMethod != http.MethodPatch || seenPath != "/v1/collections/posts/documents/post-edge-1" {
		t.Fatalf("unexpected HTTP route: %s %s", seenMethod, seenPath)
	}
	if seenBody["upsert"] != true || seenBody["return_document"] != "after" || seenBody["update"] == nil {
		t.Fatalf("unexpected PATCH body: %+v", seenBody)
	}
	if !res.Matched || !res.Modified || res.CommitLSN != 1048 || doc.Likes != 19 {
		t.Fatalf("unexpected HTTP MutateResponse: res=%+v doc=%+v", res, doc)
	}

	_, err = hc.CollectionItemMutate(context.Background(), "posts", "immutable", map[string]any{"$set": map[string]any{"_id": "x"}}, nil, nil)
	if !errors.Is(err, client.ErrImmutableField) {
		t.Fatalf("expected errors.Is(err, ErrImmutableField), got %v", err)
	}
}

func TestHTTPClientWatchNDJSON(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/watch" || r.Method != http.MethodPost {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("X-LunaDB-Resume-Token", "v1:cls123456789:0000000000000001:0000000000000001:ffff")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)

		_, _ = w.Write([]byte(`{"type":"ready","resume_token":"v1:cls123456789:0000000000000001:0000000000000001:ffff","term":1,"lsn":1}` + "\n"))
		if fl != nil {
			fl.Flush()
		}
		_, _ = w.Write([]byte(`{"id":"v1:cls123456789:0000000000000001:0000000000000002:0000","operation_type":"insert","cluster_id":"cls","term":1,"lsn":2,"timestamp":"2026-12-14T00:00:00.000Z","collection":"posts","document_key":"p-9","full_document":{"_id":"p-9","likes":1}}` + "\n"))
		if fl != nil {
			fl.Flush()
		}
		_, _ = w.Write([]byte(`{"type":"heartbeat","resume_token":"v1:cls123456789:0000000000000001:0000000000000003:ffff","term":1,"lsn":3}` + "\n"))
		if fl != nil {
			fl.Flush()
		}
		_, _ = w.Write([]byte(`{"type":"end","code":"WATCH_AWAIT_COMPLETED"}` + "\n"))
		if fl != nil {
			fl.Flush()
		}
	}))
	defer srv.Close()

	hc, err := NewClient(Options{
		BaseURL:       srv.URL,
		Token:         "tok-watch",
		ServerCertPEM: testCertPEM(srv),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := hc.Watch(ctx, client.WatchOptions{Collections: []string{"posts"}})
	if err != nil {
		t.Fatalf("hc.Watch: %v", err)
	}
	defer stream.Close()

	if !stream.Next(ctx) {
		t.Fatalf("expected Next() == true, err=%v", stream.Err())
	}
	ev := stream.Event()
	if ev.OperationType != "insert" || ev.DocumentKey != "p-9" || ev.LSN != 2 {
		t.Fatalf("unexpected NDJSON event: %+v", ev)
	}
	if stream.Next(ctx) {
		t.Fatalf("expected EOF false after single event + heartbeat")
	}
	if stream.Err() != nil {
		t.Fatalf("expected nil Err() on clean EOF, got %v", stream.Err())
	}
	if stream.ResumeToken() != "v1:cls123456789:0000000000000001:0000000000000003:ffff" {
		t.Fatalf("expected heartbeat to advance ResumeToken, got %s", stream.ResumeToken())
	}
}

func TestHTTPClientCollectionSchemaGet(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["op"] != "schema_get" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if body["collection"] == "missing" {
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "code": "ERR_NOT_FOUND", "error": "schema not found"})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok": true,
			"schema": map[string]any{
				"mode":     "strict",
				"required": []string{"email"},
				"properties": map[string]any{
					"email": map[string]any{"type": "string"},
				},
			},
		})
	}))
	defer srv.Close()

	hc, err := NewClient(Options{
		BaseURL:       srv.URL,
		Token:         "tok-schema",
		ServerCertPEM: testCertPEM(srv),
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	got, err := hc.CollectionSchemaGet(context.Background(), "users")
	if err != nil || got == nil || got.Mode != "strict" || len(got.Required) != 1 {
		t.Fatalf("unexpected CollectionSchemaGet result: got=%+v err=%v", got, err)
	}
	missing, err := hc.CollectionSchemaGet(context.Background(), "missing")
	if err != nil || missing != nil {
		t.Fatalf("expected (nil, nil) for missing schema, got=%+v err=%v", missing, err)
	}
}

