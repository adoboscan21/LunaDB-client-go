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

	client "github.com/adoboscan21/lunadb-client-go/v2"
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
				"version":    "2.1.0",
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

