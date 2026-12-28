package httpclient_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	client "github.com/adoboscan21/lunadb-client-go/v3"
	"github.com/adoboscan21/lunadb-client-go/v3/httpclient"
)

func TestWave2_P018_HTTPWatch202RetriesAndNoPhantomEvent(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/watch" {
			http.NotFound(w, r)
			return
		}
		n := attempts.Add(1)
		if n == 1 {
			// Empty 202 body must fallback to ERR_ENDPOINT_WAKING and retry.
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"unexpected":true}` + "\n"))
	}))
	defer srv.Close()

	hc, err := httpclient.NewClient(httpclient.Options{
		BaseURL:        srv.URL,
		Token:          "tok-w2",
		MaxWakeRetries: 2,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hc.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	stream, err := hc.Watch(ctx, client.WatchOptions{Collections: []string{"items"}})
	if err != nil {
		t.Fatalf("Watch failed after 202 retry: %v", err)
	}
	defer stream.Close()

	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected 2 watch attempts (202 retry -> 200), got %d", got)
	}
	if stream.Next(ctx) {
		t.Fatalf("expected Next() == false on empty/phantom ChangeEvent JSON line, got %+v", stream.Event())
	}
	if stream.Err() == nil {
		t.Fatalf("expected decode error for phantom zero ChangeEvent")
	}

	// Verify 202 exhaust returns ErrEndpointWaking when retries are disabled.
	hcNoRetry, err := httpclient.NewClient(httpclient.Options{
		BaseURL:            srv.URL,
		Token:              "tok-w2",
		DisableWakeRetries: true,
	})
	if err != nil {
		t.Fatalf("NewClient no-retry: %v", err)
	}
	defer hcNoRetry.Close()

	attempts.Store(0)
	_, err = hcNoRetry.Watch(ctx)
	if !errors.Is(err, client.ErrEndpointWaking) {
		t.Fatalf("expected ErrEndpointWaking on 202 without retries, got %v", err)
	}
	var hErr *httpclient.HTTPError
	if !errors.As(err, &hErr) || !hErr.Retryable {
		t.Fatalf("expected Retryable=true HTTPError on 202, got %+v", err)
	}
}

func TestWave2_P164_EdgeWatchCancelSetsErrAndL4DeadlineCleared(t *testing.T) {
	// Edge watch cancel/timeout half (L4 deadline-cleared half is verified directly in root
	// TestWave2_P164_L4DeadlineCleared using package-internal testDialHook + net.Pipe).
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		_, _ = w.Write([]byte(`{"type":"ready","resume_token":"v1:edge:1"}` + "\n"))
		if fl != nil {
			fl.Flush()
		}
		<-r.Context().Done()
	}))
	defer srv.Close()

	hc, err := httpclient.NewClient(httpclient.Options{
		BaseURL: srv.URL,
		Token:   "tok-cancel",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hc.Close()

	stream, err := hc.Watch(context.Background())
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer stream.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if stream.Next(ctx) {
		t.Fatalf("expected Next() == false on timeout")
	}
	if !errors.Is(stream.Err(), context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded from EdgeChangeStream.Err(), got %v", stream.Err())
	}

	// Explicit cancel path.
	stream2, err := hc.Watch(context.Background())
	if err != nil {
		t.Fatalf("Watch 2: %v", err)
	}
	defer stream2.Close()

	ctx2, cancel2 := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel2()
	}()
	if stream2.Next(ctx2) {
		t.Fatalf("expected Next() == false on cancel")
	}
	if !errors.Is(stream2.Err(), context.Canceled) {
		t.Fatalf("expected context.Canceled from EdgeChangeStream.Err(), got %v", stream2.Err())
	}
}

func TestWave2_P166_ErrSyncQuorumUnavailableUnwrap(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":        false,
			"code":      client.ErrCodeSyncQuorumUnavailable,
			"error":     "sync quorum unavailable",
			"retryable": true,
		})
	}))
	defer srv.Close()

	hc, err := httpclient.NewClient(httpclient.Options{
		BaseURL:            srv.URL,
		Token:              "tok-q",
		DisableWakeRetries: true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hc.Close()

	err = hc.CollectionItemSet(context.Background(), "items", "k1", map[string]any{"v": 1}, nil)
	if !errors.Is(err, client.ErrSyncQuorumUnavailable) {
		t.Fatalf("expected errors.Is(err, ErrSyncQuorumUnavailable), got %v", err)
	}
	var hErr *httpclient.HTTPError
	if !errors.As(err, &hErr) || !hErr.IsSyncQuorumUnavailable() {
		t.Fatalf("expected *HTTPError.IsSyncQuorumUnavailable(), got %v", err)
	}
}

func TestWave2_P168_HTTPWriteDoesNotRetryGeneric503(t *testing.T) {
	var setAttempts atomic.Int32
	var listAttempts atomic.Int32
	var wakingAttempts atomic.Int32
	var acceptedAttempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch body["op"] {
		case "set":
			switch body["key"] {
			case "generic-503":
				setAttempts.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":        false,
					"code":      "ERR_OVERLOADED",
					"error":     "transient overload",
					"retryable": true,
				})
			case "waking-503":
				if wakingAttempts.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"ok":        false,
						"code":      client.ErrCodeEndpointWaking,
						"error":     "waking",
						"retryable": true,
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
			case "accepted-202":
				if acceptedAttempts.Add(1) == 1 {
					w.WriteHeader(http.StatusAccepted)
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
			}
		case "collection_list":
			if listAttempts.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"ok":        false,
					"code":      "ERR_OVERLOADED",
					"error":     "transient overload",
					"retryable": true,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "collections": []string{"c1"}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	hc, err := httpclient.NewClient(httpclient.Options{
		BaseURL:        srv.URL,
		Token:          "tok-p168",
		MaxWakeRetries: 2,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hc.Close()

	if err := hc.CollectionItemSet(context.Background(), "items", "generic-503", map[string]any{"v": 1}, nil); err == nil {
		t.Fatalf("expected error on generic 503 write")
	}
	if setAttempts.Load() != 1 {
		t.Fatalf("expected write NOT to retry generic 503, attempts=%d", setAttempts.Load())
	}

	if err := hc.CollectionItemSet(context.Background(), "items", "waking-503", map[string]any{"v": 1}, nil); err != nil {
		t.Fatalf("expected write to retry ERR_ENDPOINT_WAKING, err=%v", err)
	}
	if wakingAttempts.Load() != 2 {
		t.Fatalf("expected 2 waking write attempts, got %d", wakingAttempts.Load())
	}

	if err := hc.CollectionItemSet(context.Background(), "items", "accepted-202", map[string]any{"v": 1}, nil); err != nil {
		t.Fatalf("expected write to retry 202, err=%v", err)
	}
	if acceptedAttempts.Load() != 2 {
		t.Fatalf("expected 2 accepted write attempts, got %d", acceptedAttempts.Load())
	}

	cols, err := hc.CollectionList(context.Background())
	if err != nil || len(cols) != 1 {
		t.Fatalf("expected read op collection_list to retry retryable 503, cols=%v err=%v", cols, err)
	}
	if listAttempts.Load() != 2 {
		t.Fatalf("expected 2 collection_list attempts, got %d", listAttempts.Load())
	}
}

func TestWave2_P2_HTTPWatchBareEOFReauthHandshakeAndCausalBody(t *testing.T) {
	// 1. Bare EOF without WATCH_AWAIT_COMPLETED -> io.ErrUnexpectedEOF.
	bareSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"type":"ready","resume_token":"v1:bare:1"}` + "\n"))
	}))
	defer bareSrv.Close()

	hcBare, err := httpclient.NewClient(httpclient.Options{BaseURL: bareSrv.URL, Token: "tok"})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hcBare.Close()
	st, err := hcBare.Watch(context.Background())
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	defer st.Close()
	if st.Next(context.Background()) {
		t.Fatalf("expected false on bare EOF")
	}
	if !errors.Is(st.Err(), io.ErrUnexpectedEOF) {
		t.Fatalf("expected io.ErrUnexpectedEOF on bare EOF, got %v", st.Err())
	}

	// 2. Watch 401 re-auth returns authErr on refresh failure.
	authFailSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/auth/token" {
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "code": client.ErrCodeTenantSuspended, "error": "suspended"})
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "code": client.ErrCodeAuthInvalid, "error": "expired"})
	}))
	defer authFailSrv.Close()

	hcAuth, err := httpclient.NewClient(httpclient.Options{
		BaseURL:  authFailSrv.URL,
		Username: "app",
		Password: "secret",
		Token:    "expired-tok",
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hcAuth.Close()
	_, err = hcAuth.Watch(context.Background())
	if !errors.Is(err, client.ErrTenantSuspended) {
		t.Fatalf("expected Watch 401 refresh failure to return authErr (ErrTenantSuspended), got %v", err)
	}

	// 3. Causal MinLSN auto-injection into Query and RollupQueryRequest body.
	var mu sync.Mutex
	var gotQueryMinLSN uint64
	var gotRollupMinLSN uint64
	causalSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.URL.Path {
		case "/v1/query":
			var p struct {
				Query client.Query `json:"query"`
			}
			_ = json.NewDecoder(r.Body).Decode(&p)
			gotQueryMinLSN = p.Query.MinLSN
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "results": []any{}})
		case "/v1/collections/orders/rollups/by_cat/query":
			var p client.RollupQueryRequest
			_ = json.NewDecoder(r.Body).Decode(&p)
			gotRollupMinLSN = p.MinLSN
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "results": []any{}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer causalSrv.Close()

	hcCausal, err := httpclient.NewClient(httpclient.Options{BaseURL: causalSrv.URL, Token: "tok"})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hcCausal.Close()
	hcCausal.ObserveLSN(91)

	if err := hcCausal.CollectionQuery(context.Background(), "orders", client.Query{ReadPreference: client.ReadSecondaryPreferred}, nil); err != nil {
		t.Fatalf("CollectionQuery: %v", err)
	}
	if err := hcCausal.RollupQuery(context.Background(), "orders", "by_cat", client.RollupQueryRequest{ReadPreference: client.ReadSecondaryPreferred}, nil); err != nil {
		t.Fatalf("RollupQuery: %v", err)
	}
	mu.Lock()
	if gotQueryMinLSN != 91 || gotRollupMinLSN != 91 {
		mu.Unlock()
		t.Fatalf("expected SessionLSN=91 auto-injected in query=%d and rollup=%d bodies", gotQueryMinLSN, gotRollupMinLSN)
	}
	mu.Unlock()

	// 4. Handshake timeout aborts slow /v1/watch establishment cleanly.
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(2 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer slowSrv.Close()

	hcSlow, err := httpclient.NewClient(httpclient.Options{
		BaseURL:        slowSrv.URL,
		Token:          "tok",
		DefaultTimeout: 80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer hcSlow.Close()
	_, err = hcSlow.Watch(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected Watch handshake timeout (context.DeadlineExceeded), got %v", err)
	}
}
