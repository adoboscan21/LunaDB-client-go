package httpclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	client "github.com/adoboscan21/lunadb-client-go/v3"
)

const (
	defaultTokenTTLSeconds  uint32 = 300
	defaultRequestTimeout          = 15 * time.Second
	defaultMaxWakeRetries          = 2
	defaultMaxResponseBytes int64  = 64 * 1024 * 1024 // 64 MiB safety bound
)

// Options configures the LunaDB HTTP/2 Edge client.
type Options struct {
	// BaseURL of the LunaDB HTTP/2 Edge gateway (e.g. "https://ep-abc123.us-east-1.lunadb.cloud").
	BaseURL string
	// Endpoint sets the optional X-LunaDB-Endpoint routing header when non-empty.
	Endpoint string
	// Username for Basic Auth or Fast-Auth token exchange (/v1/auth/token).
	Username string
	// Password for Basic Auth or Fast-Auth token exchange (/v1/auth/token).
	Password string
	// Token is an optional pre-issued HMAC-SHA256 Bearer session token.
	Token string
	// TokenTTLSeconds sets the default TTL requested by Authenticate (default 300).
	TokenTTLSeconds uint32
	// DefaultTimeout sets the per-operation timeout budget when ctx has no earlier deadline (default 15s).
	DefaultTimeout time.Duration
	// MaxWakeRetries sets bounded retries on retryable 202/503 Scale-to-Zero responses (default 2).
	MaxWakeRetries int
	// DisableWakeRetries disables automatic retries on retryable 202/503 responses even when MaxWakeRetries == 0.
	DisableWakeRetries bool
	// MaxResponseBytes bounds the maximum HTTP response body size read into memory (default 64 MiB).
	MaxResponseBytes int64
	// ServerCertPEM optionally pins custom PEM root CA certificate(s) when HTTPClient is nil.
	ServerCertPEM []byte
	// ServerName optionally overrides TLS SNI when HTTPClient is nil.
	ServerName string
	// TLSConfig optionally supplies a custom TLS configuration (MinVersion TLS 1.2 is enforced).
	TLSConfig *tls.Config
	// HTTPClient optionally overrides the underlying *http.Client.
	HTTPClient *http.Client
	// ReadPreference sets the default read routing policy (default client.ReadPrimary; client.ReadSecondaryPreferred enables causal replica reads).
	ReadPreference client.ReadPreference
}

// ReadOptions overrides causal read preference and minimum LSN watermark for an individual read request via WithReadOptions(ctx, ...).
type ReadOptions struct {
	ReadPreference client.ReadPreference
	MinLSN         uint64
}

type readOptionsCtxKey struct{}

// WithReadOptions attaches per-call causal ReadOptions (ReadPreference / MinLSN) to ctx.
func WithReadOptions(ctx context.Context, opts ReadOptions) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, readOptionsCtxKey{}, opts)
}

func extractReadOptions(ctx context.Context) (ReadOptions, bool) {
	if ctx == nil {
		return ReadOptions{}, false
	}
	v, ok := ctx.Value(readOptionsCtxKey{}).(ReadOptions)
	return v, ok
}

// String returns a redacted summary of Options without exposing Password or Token.
func (o Options) String() string {
	return fmt.Sprintf("httpclient.Options{BaseURL:%q, Endpoint:%q, Username:%q, Password:<redacted>, TokenPresent:%v}",
		o.BaseURL, o.Endpoint, o.Username, o.Token != "")
}

// HealthResult describes the JSON payload returned by GET /v1/health.
type HealthResult struct {
	Status    string `json:"status"`
	Version   string `json:"version"`
	Role      string `json:"role,omitempty"`
	Mode      string `json:"mode,omitempty"`
	ClusterID string `json:"cluster_id,omitempty"`
	Term      uint64 `json:"term,omitempty"`
}

// QueryPageResult wraps the pagination metadata returned by POST /v1/query.
type QueryPageResult struct {
	RawResults json.RawMessage
	NextCursor string
}

// HTTPError represents a structured non-2xx or ok:false response from the LunaDB Edge HTTP/2 gateway.
type HTTPError struct {
	HTTPStatus int
	Code       string
	Message    string
	Retryable  bool
	Details    map[string]any
}

func (e *HTTPError) Error() string {
	if e == nil {
		return "<nil>"
	}
	code := e.Code
	if code == "" {
		code = "ERR_HTTP"
	}
	return fmt.Sprintf("%s (HTTP %d): %s", code, e.HTTPStatus, e.Message)
}

// Unwrap maps structured Edge gateway error codes to root package sentinel errors for errors.Is().
func (e *HTTPError) Unwrap() error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case client.ErrCodeMVCCConflict:
		return client.ErrMVCCConflict
	case client.ErrCodeUniqueViolation:
		return client.ErrUniqueViolation
	case client.ErrCodeSchemaViolation:
		return client.ErrSchemaViolation
	case client.ErrCodeReadOnlyReplica:
		return client.ErrReadOnlyReplica
	case client.ErrCodeResourceExhausted:
		return client.ErrResourceExhausted
	case client.ErrCodeTimeout:
		return client.ErrTimeout
	case client.ErrCodeDiskFull:
		return client.ErrDiskFull
	case client.ErrCodeKeyExists:
		return client.ErrKeyExists
	case client.ErrCodeReadOnlyTx:
		return client.ErrReadOnlyTx
	case client.ErrCodeAuthInvalid, "ERR_AUTH_MISSING", "ERR_UNAUTHORIZED":
		return client.ErrAuthFailed
	case client.ErrCodeQuotaExceeded:
		return client.ErrQuotaExceeded
	case client.ErrCodeRateLimited:
		return client.ErrRateLimited
	case client.ErrCodeTenantSuspended:
		return client.ErrTenantSuspended
	case client.ErrCodeEndpointWaking:
		return client.ErrEndpointWaking
	case client.ErrCodeFencedPrimary:
		return client.ErrFencedPrimary
	case client.ErrCodeInvalidUpdateOp:
		return client.ErrInvalidUpdateOp
	case client.ErrCodeInvalidUpdatePath:
		return client.ErrInvalidUpdatePath
	case client.ErrCodeTypeMismatch:
		return client.ErrTypeMismatch
	case client.ErrCodeNumericOverflow:
		return client.ErrNumericOverflow
	case client.ErrCodeImmutableField:
		return client.ErrImmutableField
	case client.ErrCodeResumeTokenExpired:
		return client.ErrResumeTokenExpired
	case client.ErrCodeReplicaLagExceeded:
		return client.ErrReplicaLagExceeded
	case client.ErrCodeSyncQuorumUnavailable:
		return client.ErrSyncQuorumUnavailable
	case client.ErrCodeNotFound:
		return client.ErrNotFound
	case "ERR_PAYLOAD_TOO_LARGE":
		return client.ErrPayloadTooLarge
	}
	return nil
}

func (e *HTTPError) IsQuotaExceeded() bool         { return e != nil && e.Code == client.ErrCodeQuotaExceeded }
func (e *HTTPError) IsRateLimited() bool           { return e != nil && e.Code == client.ErrCodeRateLimited }
func (e *HTTPError) IsTenantSuspended() bool       { return e != nil && e.Code == client.ErrCodeTenantSuspended }
func (e *HTTPError) IsEndpointWaking() bool        { return e != nil && e.Code == client.ErrCodeEndpointWaking }
func (e *HTTPError) IsFencedPrimary() bool         { return e != nil && e.Code == client.ErrCodeFencedPrimary }
func (e *HTTPError) IsMVCCConflict() bool          { return e != nil && e.Code == client.ErrCodeMVCCConflict }
func (e *HTTPError) IsUniqueViolation() bool       { return e != nil && e.Code == client.ErrCodeUniqueViolation }
func (e *HTTPError) IsReplicaLagExceeded() bool    { return e != nil && e.Code == client.ErrCodeReplicaLagExceeded }
func (e *HTTPError) IsSyncQuorumUnavailable() bool { return e != nil && e.Code == client.ErrCodeSyncQuorumUnavailable }

// Client is a concurrency-safe HTTP/2 Edge client for LunaDB v2.1+.
type Client struct {
	baseURL          string
	endpoint         string
	username         string
	password         string
	tokenTTLSeconds  uint32
	defaultTimeout   time.Duration
	maxWakeRetries   int
	maxResponseBytes int64
	httpClient       *http.Client
	ownsHTTPClient   bool

	mu               sync.RWMutex
	bearerToken      string
	readPreference   client.ReadPreference
	lastSeenWriteLSN atomic.Uint64
}

// NewClient validates opts and constructs a new HTTP/2 Edge Client.
func NewClient(opts Options) (*Client, error) {
	rawBase := strings.TrimSpace(opts.BaseURL)
	if rawBase == "" {
		return nil, errors.New("lunadb httpclient: BaseURL is required")
	}
	parsedURL, err := url.Parse(rawBase)
	if err != nil || (parsedURL.Scheme != "https" && parsedURL.Scheme != "http") || parsedURL.Host == "" {
		return nil, fmt.Errorf("lunadb httpclient: invalid BaseURL %q", rawBase)
	}

	ttl := opts.TokenTTLSeconds
	if ttl == 0 {
		ttl = defaultTokenTTLSeconds
	}
	timeout := opts.DefaultTimeout
	if timeout <= 0 {
		timeout = defaultRequestTimeout
	}
	maxWake := opts.MaxWakeRetries
	if opts.DisableWakeRetries || maxWake < 0 {
		maxWake = 0
	} else if maxWake == 0 {
		maxWake = defaultMaxWakeRetries
	}
	maxResp := opts.MaxResponseBytes
	if maxResp <= 0 {
		maxResp = defaultMaxResponseBytes
	}

	hc := opts.HTTPClient
	ownsHTTPClient := hc == nil
	if hc == nil {
		var tlsCfg *tls.Config
		if opts.TLSConfig != nil {
			tlsCfg = opts.TLSConfig.Clone()
		} else {
			tlsCfg = &tls.Config{}
		}
		if tlsCfg.MinVersion < tls.VersionTLS12 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}
		if opts.ServerName != "" {
			tlsCfg.ServerName = opts.ServerName
		}
		if len(opts.ServerCertPEM) > 0 {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(opts.ServerCertPEM) {
				return nil, errors.New("lunadb httpclient: failed to parse ServerCertPEM")
			}
			tlsCfg.RootCAs = pool
		}
		var tr *http.Transport
		if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
			tr = dt.Clone()
		} else {
			tr = &http.Transport{
				Proxy: http.ProxyFromEnvironment,
			}
		}
		tr.TLSClientConfig = tlsCfg
		tr.ForceAttemptHTTP2 = true
		tr.DialContext = (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext
		tr.TLSHandshakeTimeout = 10 * time.Second
		tr.ResponseHeaderTimeout = 0
		tr.MaxIdleConns = 64
		tr.MaxIdleConnsPerHost = 64
		tr.IdleConnTimeout = 60 * time.Second
		hc = &http.Client{
			Transport: tr,
		}
	}

	return &Client{
		baseURL:          strings.TrimRight(rawBase, "/"),
		endpoint:         strings.TrimSpace(opts.Endpoint),
		username:         opts.Username,
		password:         opts.Password,
		tokenTTLSeconds:  ttl,
		defaultTimeout:   timeout,
		maxWakeRetries:   maxWake,
		maxResponseBytes: maxResp,
		httpClient:       hc,
		ownsHTTPClient:   ownsHTTPClient,
		bearerToken:      strings.TrimSpace(opts.Token),
		readPreference:   opts.ReadPreference,
	}, nil
}

// Close releases idle keep-alive connections owned by this Client.
// When Options.HTTPClient was supplied by the caller, Close is a no-op.
func (c *Client) Close() error {
	if c == nil || !c.ownsHTTPClient || c.httpClient == nil {
		return nil
	}
	c.httpClient.CloseIdleConnections()
	return nil
}

// SessionLSN returns the highest durable write CommitLSN observed by this Client instance (from X-LunaDB-LSN or commit_lsn).
func (c *Client) SessionLSN() uint64 {
	if c == nil {
		return 0
	}
	return c.lastSeenWriteLSN.Load()
}

// ObserveLSN monotonically advances the Client's causal SessionLSN watermark when lsn > SessionLSN().
func (c *Client) ObserveLSN(lsn uint64) {
	if c == nil || lsn == 0 {
		return
	}
	for {
		cur := c.lastSeenWriteLSN.Load()
		if lsn <= cur {
			return
		}
		if c.lastSeenWriteLSN.CompareAndSwap(cur, lsn) {
			return
		}
	}
}

// ReadPreference returns the Client's default ReadPreference (client.ReadPrimary when unset).
func (c *Client) ReadPreference() client.ReadPreference {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.readPreference == "" {
		return client.ReadPrimary
	}
	return c.readPreference
}

// SetReadPreference dynamically updates the Client's default ReadPreference.
func (c *Client) SetReadPreference(pref client.ReadPreference) {
	c.mu.Lock()
	c.readPreference = pref
	c.mu.Unlock()
}

func isHTTPReadOperation(method, path string, body any) bool {
	switch method {
	case http.MethodGet:
		return true
	case http.MethodPost:
		if path == "/v1/query" {
			return true
		}
		if strings.HasPrefix(path, "/") {
			parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
			if len(parts) == 4 && parts[0] == "v1" && parts[1] == "collections" && parts[2] != "" && parts[3] == "mget" {
				return true
			}
			if len(parts) == 6 && parts[0] == "v1" && parts[1] == "collections" && parts[2] != "" && parts[3] == "rollups" && parts[4] != "" && parts[5] == "query" {
				return true
			}
		}
		if path == "/v1/rpc" {
			if m, ok := body.(map[string]any); ok {
				op, _ := m["op"].(string)
				return op == "get" || op == "mget" || op == "query" || op == "collection_list" || op == "index_list" || op == "schema_get"
			}
		}
		return false
	default:
		return false
	}
}

func parseReadPrefValue(raw any) client.ReadPreference {
	switch p := raw.(type) {
	case client.ReadPreference:
		return p
	case string:
		return client.ReadPreference(p)
	default:
		return ""
	}
}

func parseMinLSNValue(raw any) uint64 {
	switch n := raw.(type) {
	case uint64:
		return n
	case uint32:
		return uint64(n)
	case uint:
		return uint64(n)
	case int64:
		if n > 0 {
			return uint64(n)
		}
	case int32:
		if n > 0 {
			return uint64(n)
		}
	case int:
		if n > 0 {
			return uint64(n)
		}
	case float64:
		if n > 0 && float64(uint64(n)) == n {
			return uint64(n)
		}
	case json.Number:
		if u, err := strconv.ParseUint(n.String(), 10, 64); err == nil && u > 0 {
			return u
		}
	}
	return 0
}

func overrideReadPreferencePrimary(body any) (any, bool) {
	switch v := body.(type) {
	case client.RollupQueryRequest:
		if v.ReadPreference != "" && v.ReadPreference != client.ReadPrimary {
			v.ReadPreference = client.ReadPrimary
			return v, true
		}
	case *client.RollupQueryRequest:
		if v != nil && v.ReadPreference != "" && v.ReadPreference != client.ReadPrimary {
			cp := *v
			cp.ReadPreference = client.ReadPrimary
			return &cp, true
		}
	case client.Query:
		if v.ReadPreference != "" && v.ReadPreference != client.ReadPrimary {
			v.ReadPreference = client.ReadPrimary
			return v, true
		}
	case *client.Query:
		if v != nil && v.ReadPreference != "" && v.ReadPreference != client.ReadPrimary {
			cp := *v
			cp.ReadPreference = client.ReadPrimary
			return &cp, true
		}
	case map[string]any:
		changed := false
		var cp map[string]any
		clone := func() map[string]any {
			if cp == nil {
				cp = make(map[string]any, len(v))
				for k, val := range v {
					cp[k] = val
				}
			}
			return cp
		}
		if rawPref, exists := v["read_preference"]; exists {
			if p := parseReadPrefValue(rawPref); p != "" && p != client.ReadPrimary {
				clone()["read_preference"] = string(client.ReadPrimary)
				changed = true
			}
		}
		if inner, exists := v["query"]; exists {
			if nextInner, innerChanged := overrideReadPreferencePrimary(inner); innerChanged {
				clone()["query"] = nextInner
				changed = true
			}
		}
		if changed {
			return cp, true
		}
	}
	return body, false
}

func injectCausalReadBody(body any, sessionLSN uint64) (updated any, pref client.ReadPreference, minLSN uint64) {
	switch v := body.(type) {
	case client.RollupQueryRequest:
		pref = v.ReadPreference
		minLSN = v.MinLSN
		if pref == client.ReadSecondaryPreferred && minLSN == 0 && sessionLSN > 0 {
			v.MinLSN = sessionLSN
			minLSN = sessionLSN
		}
		return v, pref, minLSN
	case *client.RollupQueryRequest:
		if v == nil {
			return body, "", 0
		}
		cp := *v
		pref = cp.ReadPreference
		minLSN = cp.MinLSN
		if pref == client.ReadSecondaryPreferred && minLSN == 0 && sessionLSN > 0 {
			cp.MinLSN = sessionLSN
			minLSN = sessionLSN
			return &cp, pref, minLSN
		}
		return v, pref, minLSN
	case client.Query:
		pref = v.ReadPreference
		minLSN = v.MinLSN
		if pref == client.ReadSecondaryPreferred && minLSN == 0 && sessionLSN > 0 {
			v.MinLSN = sessionLSN
			minLSN = sessionLSN
		}
		return v, pref, minLSN
	case *client.Query:
		if v == nil {
			return body, "", 0
		}
		cp := *v
		pref = cp.ReadPreference
		minLSN = cp.MinLSN
		if pref == client.ReadSecondaryPreferred && minLSN == 0 && sessionLSN > 0 {
			cp.MinLSN = sessionLSN
			minLSN = sessionLSN
			return &cp, pref, minLSN
		}
		return v, pref, minLSN
	case map[string]any:
		if inner, ok := v["query"]; ok {
			nextInner, innerPref, innerMin := injectCausalReadBody(inner, sessionLSN)
			if innerPref != "" || innerMin > 0 {
				cp := make(map[string]any, len(v))
				for k, val := range v {
					cp[k] = val
				}
				cp["query"] = nextInner
				return cp, innerPref, innerMin
			}
		}
		if rawPref, ok := v["read_preference"]; ok {
			pref = parseReadPrefValue(rawPref)
		}
		if rawMin, ok := v["min_lsn"]; ok {
			minLSN = parseMinLSNValue(rawMin)
		}
		if pref == client.ReadSecondaryPreferred && minLSN == 0 && sessionLSN > 0 {
			cp := make(map[string]any, len(v)+1)
			for k, val := range v {
				cp[k] = val
			}
			cp["min_lsn"] = sessionLSN
			return cp, pref, sessionLSN
		}
		if pref != "" || minLSN > 0 {
			return v, pref, minLSN
		}
	}
	return body, "", 0
}

// Token returns the currently cached Bearer session token, if any.
func (c *Client) Token() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.bearerToken
}

// SetToken updates or clears the Bearer session token used for authenticated requests.
func (c *Client) SetToken(token string) {
	c.mu.Lock()
	c.bearerToken = strings.TrimSpace(token)
	c.mu.Unlock()
}

func (c *Client) buildAuthHeader() (header string, usedBearer bool, usedToken string, err error) {
	tok := c.Token()
	if tok != "" {
		return "Bearer " + tok, true, tok, nil
	}
	if c.username != "" && c.password != "" {
		enc := base64.StdEncoding.EncodeToString([]byte(c.username + ":" + c.password))
		return "Basic " + enc, false, "", nil
	}
	return "", false, "", &HTTPError{
		HTTPStatus: http.StatusUnauthorized,
		Code:       "ERR_AUTH_MISSING",
		Message:    "no token or username/password configured",
	}
}

func shouldRetryWakeError(httpStatus int, httpErr *HTTPError, isRead bool) bool {
	if httpErr == nil {
		return false
	}
	if httpErr.Code == client.ErrCodeEndpointWaking || httpStatus == http.StatusAccepted {
		return true
	}
	if isRead && httpStatus == http.StatusServiceUnavailable && httpErr.Retryable {
		return true
	}
	return false
}

func sleepWakeBackoff(ctx context.Context, attempt int) error {
	shift := attempt
	if shift > 4 {
		shift = 4
	}
	base := 150 * time.Millisecond * time.Duration(1<<shift)
	jitter := time.Duration(rand.Int64N(int64(50 * time.Millisecond)))
	wait := base + jitter
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem <= 20*time.Millisecond {
			return context.DeadlineExceeded
		}
		if wait > rem-10*time.Millisecond {
			wait = rem - 10*time.Millisecond
		}
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) requestJSON(ctx context.Context, method, path string, body any, requireAuth bool, out any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline && c.defaultTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.defaultTimeout)
		defer cancel()
	}

	isRead := isHTTPReadOperation(method, path, body)
	isCausalRead := isRead && method == http.MethodPost
	ro, hasRO := extractReadOptions(ctx)
	explicitPrimary := hasRO && ro.ReadPreference == client.ReadPrimary
	var bodyPref client.ReadPreference
	var bodyMinLSN uint64
	if isCausalRead && body != nil {
		if explicitPrimary {
			body, _ = overrideReadPreferencePrimary(body)
		}
		body, bodyPref, bodyMinLSN = injectCausalReadBody(body, c.SessionLSN())
	}

	var serializedBody []byte
	if body != nil {
		var err error
		serializedBody, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("lunadb httpclient: marshal request body: %w", err)
		}
	}

	reauthed := false
	for attempt := 0; attempt <= c.maxWakeRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		var bodyReader io.Reader
		if serializedBody != nil {
			bodyReader = bytes.NewReader(serializedBody)
		}
		req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
		if err != nil {
			return err
		}
		req.Header.Set("Accept", "application/json")
		if serializedBody != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if c.endpoint != "" {
			req.Header.Set("X-LunaDB-Endpoint", c.endpoint)
		}
		if isCausalRead {
			pref := c.ReadPreference()
			if bodyPref != "" {
				pref = bodyPref
			}
			minLSN := bodyMinLSN
			if hasRO {
				if ro.ReadPreference != "" {
					pref = ro.ReadPreference
				}
				if ro.MinLSN > 0 {
					minLSN = ro.MinLSN
				}
			}
			if pref == client.ReadSecondaryPreferred {
				req.Header.Set("X-LunaDB-Read-Preference", string(client.ReadSecondaryPreferred))
				if minLSN == 0 {
					minLSN = c.SessionLSN()
				}
				if minLSN > 0 {
					req.Header.Set("X-LunaDB-Min-LSN", strconv.FormatUint(minLSN, 10))
				}
			} else {
				if explicitPrimary {
					req.Header.Set("X-LunaDB-Read-Preference", string(client.ReadPrimary))
				}
				if minLSN > 0 {
					req.Header.Set("X-LunaDB-Min-LSN", strconv.FormatUint(minLSN, 10))
				}
			}
		}

		var usedBearer bool
		var usedToken string
		if requireAuth {
			var authHdr string
			authHdr, usedBearer, usedToken, err = c.buildAuthHeader()
			if err != nil {
				return err
			}
			req.Header.Set("Authorization", authHdr)
		}

		resp, doErr := c.httpClient.Do(req)
		if doErr != nil {
			return doErr
		}

		rawResp, readErr := io.ReadAll(io.LimitReader(resp.Body, c.maxResponseBytes+1))
		_ = resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		if int64(len(rawResp)) > c.maxResponseBytes {
			return fmt.Errorf("%w: HTTP response exceeded %d bytes", client.ErrPayloadTooLarge, c.maxResponseBytes)
		}

		if lsnHdr := strings.TrimSpace(resp.Header.Get("X-LunaDB-LSN")); lsnHdr != "" {
			if parsed, pErr := strconv.ParseUint(lsnHdr, 10, 64); pErr == nil && parsed > 0 {
				c.ObserveLSN(parsed)
			}
		}

		var env struct {
			OK        *bool          `json:"ok"`
			Code      string         `json:"code"`
			Error     string         `json:"error"`
			Retryable bool           `json:"retryable"`
			Details   map[string]any `json:"details"`
			CommitLSN uint64         `json:"commit_lsn"`
		}
		if len(bytes.TrimSpace(rawResp)) > 0 {
			_ = json.Unmarshal(rawResp, &env)
		}
		if env.CommitLSN > 0 {
			c.ObserveLSN(env.CommitLSN)
		}

		isErr := resp.StatusCode < 200 || resp.StatusCode >= 300 || resp.StatusCode == http.StatusAccepted || (env.OK != nil && !*env.OK)
		if isErr {
			code := env.Code
			if code == "" {
				if resp.StatusCode == http.StatusAccepted {
					code = client.ErrCodeEndpointWaking
				} else {
					code = "ERR_HTTP"
				}
			}
			msg := env.Error
			if msg == "" {
				msg = resp.Status
			}
			retryable := env.Retryable || resp.StatusCode == http.StatusAccepted
			httpErr := &HTTPError{
				HTTPStatus: resp.StatusCode,
				Code:       code,
				Message:    msg,
				Retryable:  retryable,
				Details:    env.Details,
			}

			if requireAuth && usedBearer && !reauthed &&
				resp.StatusCode == http.StatusUnauthorized &&
				httpErr.Code == client.ErrCodeAuthInvalid &&
				c.username != "" && c.password != "" {
				reauthed = true
				c.mu.Lock()
				if c.bearerToken == usedToken {
					c.bearerToken = ""
				}
				c.mu.Unlock()
				if _, authErr := c.Authenticate(ctx, c.tokenTTLSeconds); authErr != nil {
					return authErr
				}
				attempt--
				continue
			}

			if shouldRetryWakeError(resp.StatusCode, httpErr, isRead) && attempt < c.maxWakeRetries {
				if sleepErr := sleepWakeBackoff(ctx, attempt); sleepErr == nil {
					continue
				}
			}
			return httpErr
		}

		if out != nil && len(bytes.TrimSpace(rawResp)) > 0 {
			dec := json.NewDecoder(bytes.NewReader(rawResp))
			dec.UseNumber()
			if err := dec.Decode(out); err != nil {
				return fmt.Errorf("lunadb httpclient: decode response: %w", err)
			}
		}
		return nil
	}

	return &HTTPError{
		HTTPStatus: http.StatusServiceUnavailable,
		Code:       client.ErrCodeEndpointWaking,
		Message:    "endpoint is still waking up",
		Retryable:  true,
	}
}

// Health calls GET /v1/health.
func (c *Client) Health(ctx context.Context) (*HealthResult, error) {
	var res HealthResult
	if err := c.requestJSON(ctx, http.MethodGet, "/v1/health", nil, false, &res); err != nil {
		return nil, err
	}
	return &res, nil
}

// Authenticate exchanges Username/Password for an HMAC-SHA256 Bearer session token via POST /v1/auth/token
// and caches it on the Client for subsequent requests.
func (c *Client) Authenticate(ctx context.Context, ttlSeconds uint32) (*client.TokenResult, error) {
	if c.username == "" || c.password == "" {
		return nil, &HTTPError{
			HTTPStatus: http.StatusBadRequest,
			Code:       "ERR_AUTH_MISSING",
			Message:    "username and password are required for Authenticate",
		}
	}
	if ttlSeconds == 0 {
		ttlSeconds = c.tokenTTLSeconds
	}
	var wire struct {
		Token     string `json:"token"`
		Username  string `json:"username"`
		ExpiresAt string `json:"expires_at"`
	}
	err := c.requestJSON(ctx, http.MethodPost, "/v1/auth/token", map[string]any{
		"username":    c.username,
		"password":    c.password,
		"ttl_seconds": ttlSeconds,
	}, false, &wire)
	if err != nil {
		return nil, err
	}
	c.SetToken(wire.Token)
	var exp time.Time
	if wire.ExpiresAt != "" {
		exp, _ = time.Parse(time.RFC3339, wire.ExpiresAt)
	}
	return &client.TokenResult{
		Token:     wire.Token,
		Username:  wire.Username,
		ExpiresAt: exp,
	}, nil
}

// RPC sends a generic JSON operation to POST /v1/rpc and decodes the response into out (when non-nil).
func (c *Client) RPC(ctx context.Context, payload map[string]any, out any) error {
	if len(payload) == 0 {
		return errors.New("lunadb httpclient: rpc payload is required")
	}
	return c.requestJSON(ctx, http.MethodPost, "/v1/rpc", payload, true, out)
}

// CollectionList lists collections visible to the authenticated user.
func (c *Client) CollectionList(ctx context.Context) ([]string, error) {
	var res struct {
		Collections []string `json:"collections"`
	}
	if err := c.RPC(ctx, map[string]any{"op": "collection_list"}, &res); err != nil {
		return nil, err
	}
	if res.Collections == nil {
		return []string{}, nil
	}
	return res.Collections, nil
}

// CollectionCreate creates a new collection.
func (c *Client) CollectionCreate(ctx context.Context, collection string) error {
	return c.RPC(ctx, map[string]any{
		"op":         "collection_create",
		"collection": collection,
	}, nil)
}

// CollectionDelete drops an existing collection.
func (c *Client) CollectionDelete(ctx context.Context, collection string) error {
	return c.RPC(ctx, map[string]any{
		"op":         "collection_delete",
		"collection": collection,
	}, nil)
}

// CollectionItemGet retrieves a single document by key, returning (found, nil) and decoding into out when found && out != nil.
func (c *Client) CollectionItemGet(ctx context.Context, collection, key string, out any) (bool, error) {
	var res struct {
		Found bool            `json:"found"`
		Value json.RawMessage `json:"value"`
	}
	err := c.RPC(ctx, map[string]any{
		"op":         "get",
		"collection": collection,
		"key":        key,
	}, &res)
	if err != nil {
		return false, err
	}
	if !res.Found {
		return false, nil
	}
	if out != nil && len(res.Value) > 0 && string(res.Value) != "null" {
		dec := json.NewDecoder(bytes.NewReader(res.Value))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return false, fmt.Errorf("lunadb httpclient: decode item value: %w", err)
		}
	}
	return true, nil
}

// HTTPMGetResult wraps the JSON response of POST /v1/collections/{col}/mget.
type HTTPMGetResult struct {
	Documents map[string]json.RawMessage `json:"documents"`
	Missing   []string                   `json:"missing"`
}

// DecodeInto decodes the JSON document for key into dst, returning (false, nil) if key was missing.
func (r *HTTPMGetResult) DecodeInto(key string, dst any) (bool, error) {
	if r == nil || len(r.Documents) == 0 {
		return false, nil
	}
	raw, ok := r.Documents[key]
	if !ok || len(raw) == 0 || string(raw) == "null" {
		return false, nil
	}
	if dst == nil {
		return true, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return false, fmt.Errorf("lunadb httpclient: decode mget document %q: %w", key, err)
	}
	return true, nil
}

// CollectionItemGetMany batch-fetches documents via POST /v1/collections/{collection}/mget respecting causal read headers.
func (c *Client) CollectionItemGetMany(ctx context.Context, collection string, keys []string) (*HTTPMGetResult, error) {
	if strings.TrimSpace(collection) == "" {
		return nil, errors.New("lunadb httpclient: collection is required")
	}
	if uint32(len(keys)) > client.MaxMGetKeys {
		return nil, fmt.Errorf("lunadb httpclient: keys count %d exceeds maximum %d", len(keys), client.MaxMGetKeys)
	}
	body := map[string]any{"keys": keys}
	if keys == nil {
		body["keys"] = []string{}
	}
	var res HTTPMGetResult
	path := "/v1/collections/" + url.PathEscape(collection) + "/mget"
	if err := c.requestJSON(ctx, http.MethodPost, path, body, true, &res); err != nil {
		return nil, err
	}
	if res.Documents == nil {
		res.Documents = map[string]json.RawMessage{}
	}
	if res.Missing == nil {
		res.Missing = []string{}
	}
	return &res, nil
}

// CollectionItemSet inserts or overwrites a document and optionally decodes the stored value into out.
func (c *Client) CollectionItemSet(ctx context.Context, collection, key string, doc any, out any) error {
	var res struct {
		Value json.RawMessage `json:"value"`
	}
	err := c.RPC(ctx, map[string]any{
		"op":         "set",
		"collection": collection,
		"key":        key,
		"doc":        doc,
	}, &res)
	if err != nil {
		return err
	}
	if out != nil && len(res.Value) > 0 && string(res.Value) != "null" {
		dec := json.NewDecoder(bytes.NewReader(res.Value))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return fmt.Errorf("lunadb httpclient: decode set value: %w", err)
		}
	}
	return nil
}

// CollectionItemUpdate applies a partial patch to key via atomic mutate ($set for plain patches)
// and optionally decodes the updated document into out.
func (c *Client) CollectionItemUpdate(ctx context.Context, collection, key string, patch any, out any) error {
	upd, err := normalizePatchToMutateUpdate(patch)
	if err != nil {
		return err
	}
	res, err := c.CollectionItemMutate(ctx, collection, key, upd, &client.MutateOptions{ReturnDocument: "after"}, out)
	if err != nil {
		return err
	}
	if !res.Matched {
		return &HTTPError{
			HTTPStatus: http.StatusNotFound,
			Code:       client.ErrCodeNotFound,
			Message:    "document not found",
		}
	}
	return nil
}

func normalizePatchToMutateUpdate(patch any) (any, error) {
	if patch == nil {
		return nil, errors.New("lunadb httpclient: patch payload is required")
	}
	raw, err := json.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("lunadb httpclient: marshal patch: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("lunadb httpclient: patch must serialize as an object: %w", err)
	}
	for k := range m {
		if strings.HasPrefix(k, "$") {
			return m, nil
		}
	}
	clean := make(map[string]any, len(m))
	for k, v := range m {
		if k == "_id" || k == "created_at" || k == "updated_at" {
			continue
		}
		clean[k] = v
	}
	return map[string]any{"$set": clean}, nil
}

// MutateResult describes the response from PATCH /v1/collections/{collection}/documents/{key} or op: "mutate".
type MutateResult struct {
	Matched   bool            `json:"matched"`
	Modified  bool            `json:"modified"`
	Upserted  bool            `json:"upserted"`
	Exists    bool            `json:"exists"`
	Key       string          `json:"key"`
	CommitLSN uint64          `json:"commit_lsn,omitempty"`
	RawValue  json.RawMessage `json:"value,omitempty"`
}

// CollectionItemMutate executes an atomic conditional in-place update or upsert via PATCH /v1/collections/{col}/documents/{key}.
// When out != nil and a document is returned, it is decoded into out.
func (c *Client) CollectionItemMutate(
	ctx context.Context,
	collection, key string,
	update any,
	opts *client.MutateOptions,
	out any,
) (*MutateResult, error) {
	if strings.TrimSpace(collection) == "" {
		return nil, errors.New("lunadb httpclient: collection is required")
	}
	if update == nil {
		return nil, errors.New("lunadb httpclient: update payload is required")
	}
	body := map[string]any{
		"update": update,
	}
	if opts != nil {
		if len(opts.Condition) > 0 {
			body["condition"] = opts.Condition
		}
		if opts.Upsert {
			body["upsert"] = true
		}
		if opts.ReturnDocument != "" {
			body["return_document"] = opts.ReturnDocument
		}
	}
	path := "/v1/collections/" + url.PathEscape(collection) + "/documents"
	if key != "" {
		path += "/" + url.PathEscape(key)
	}
	var res MutateResult
	if err := c.requestJSON(ctx, http.MethodPatch, path, body, true, &res); err != nil {
		return nil, err
	}
	if out != nil && len(res.RawValue) > 0 && string(res.RawValue) != "null" {
		dec := json.NewDecoder(bytes.NewReader(res.RawValue))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return nil, fmt.Errorf("lunadb httpclient: decode mutate value: %w", err)
		}
	}
	return &res, nil
}

// CollectionItemDelete deletes key from collection.
func (c *Client) CollectionItemDelete(ctx context.Context, collection, key string) error {
	return c.RPC(ctx, map[string]any{
		"op":         "delete",
		"collection": collection,
		"key":        key,
	}, nil)
}

// CollectionQueryPage executes a query via POST /v1/query, decoding results into out (when non-nil)
// and returning pagination metadata (NextCursor).
func (c *Client) CollectionQueryPage(ctx context.Context, collection string, query any, out any) (*QueryPageResult, error) {
	if query == nil {
		query = map[string]any{}
	}
	var res struct {
		Results    json.RawMessage `json:"results"`
		NextCursor string          `json:"next_cursor"`
	}
	err := c.requestJSON(ctx, http.MethodPost, "/v1/query", map[string]any{
		"collection": collection,
		"query":      query,
	}, true, &res)
	if err != nil {
		return nil, err
	}
	if out != nil && len(res.Results) > 0 {
		dec := json.NewDecoder(bytes.NewReader(res.Results))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return nil, fmt.Errorf("lunadb httpclient: decode query results: %w", err)
		}
	}
	return &QueryPageResult{
		RawResults: res.Results,
		NextCursor: res.NextCursor,
	}, nil
}

// CollectionQuery executes a query via POST /v1/query and decodes results directly into out.
func (c *Client) CollectionQuery(ctx context.Context, collection string, query any, out any) error {
	_, err := c.CollectionQueryPage(ctx, collection, query, out)
	return err
}

// RollupCreate creates a native incremental rollup via POST /v1/collections/{col}/rollups.
func (c *Client) RollupCreate(ctx context.Context, collection string, spec client.RollupSpec) (*client.RollupSpec, error) {
	if strings.TrimSpace(collection) == "" {
		return nil, errors.New("lunadb httpclient: collection is required")
	}
	var res struct {
		Rollup client.RollupSpec `json:"rollup"`
	}
	path := "/v1/collections/" + url.PathEscape(collection) + "/rollups"
	if err := c.requestJSON(ctx, http.MethodPost, path, spec, true, &res); err != nil {
		return nil, err
	}
	return &res.Rollup, nil
}

// RollupList lists all rollups on collection via GET /v1/collections/{col}/rollups.
func (c *Client) RollupList(ctx context.Context, collection string) ([]client.RollupSpec, error) {
	if strings.TrimSpace(collection) == "" {
		return nil, errors.New("lunadb httpclient: collection is required")
	}
	var res struct {
		Rollups []client.RollupSpec `json:"rollups"`
	}
	path := "/v1/collections/" + url.PathEscape(collection) + "/rollups"
	if err := c.requestJSON(ctx, http.MethodGet, path, nil, true, &res); err != nil {
		return nil, err
	}
	if res.Rollups == nil {
		return []client.RollupSpec{}, nil
	}
	return res.Rollups, nil
}

// RollupDelete deletes a rollup via DELETE /v1/collections/{col}/rollups/{name}.
func (c *Client) RollupDelete(ctx context.Context, collection, rollupName string) error {
	if strings.TrimSpace(collection) == "" {
		return errors.New("lunadb httpclient: collection is required")
	}
	if strings.TrimSpace(rollupName) == "" {
		return errors.New("lunadb httpclient: rollup name is required")
	}
	path := "/v1/collections/" + url.PathEscape(collection) + "/rollups/" + url.PathEscape(rollupName)
	return c.requestJSON(ctx, http.MethodDelete, path, nil, true, nil)
}

// RollupQuery queries a materialized rollup via POST /v1/collections/{col}/rollups/{name}/query
// and decodes results into out (when non-nil). Causal ReadOptions / SessionLSN headers are propagated automatically.
func (c *Client) RollupQuery(ctx context.Context, collection, rollupName string, req client.RollupQueryRequest, out any) error {
	if strings.TrimSpace(collection) == "" {
		return errors.New("lunadb httpclient: collection is required")
	}
	if strings.TrimSpace(rollupName) == "" {
		return errors.New("lunadb httpclient: rollup name is required")
	}
	var res struct {
		Results json.RawMessage `json:"results"`
	}
	path := "/v1/collections/" + url.PathEscape(collection) + "/rollups/" + url.PathEscape(rollupName) + "/query"
	if err := c.requestJSON(ctx, http.MethodPost, path, req, true, &res); err != nil {
		return err
	}
	if out != nil && len(res.Results) > 0 {
		dec := json.NewDecoder(bytes.NewReader(res.Results))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return fmt.Errorf("lunadb httpclient: decode rollup query results: %w", err)
		}
	}
	return nil
}

// CollectionIndexCreateEx creates an extended v2 index via POST /v1/rpc (op: index_create_ex).
func (c *Client) CollectionIndexCreateEx(ctx context.Context, collection string, spec client.IndexSpec) (*client.IndexSpec, error) {
	var res struct {
		Index client.IndexSpec `json:"index"`
	}
	err := c.RPC(ctx, map[string]any{
		"op":         "index_create_ex",
		"collection": collection,
		"index_spec": spec,
	}, &res)
	if err != nil {
		return nil, err
	}
	return &res.Index, nil
}

// CollectionSchemaSet sets or clears (when schema == nil) BSON schema validation on collection.
func (c *Client) CollectionSchemaSet(ctx context.Context, collection string, schema *client.CollectionSchema) error {
	return c.RPC(ctx, map[string]any{
		"op":         "schema_set",
		"collection": collection,
		"schema":     schema,
	}, nil)
}

// CollectionSchemaGet retrieves the BSON schema configured on collection, returning (nil, nil) if none exists.
func (c *Client) CollectionSchemaGet(ctx context.Context, collection string) (*client.CollectionSchema, error) {
	var res struct {
		Schema *client.CollectionSchema `json:"schema"`
	}
	err := c.RPC(ctx, map[string]any{
		"op":         "schema_get",
		"collection": collection,
	}, &res)
	if err != nil {
		var hErr *HTTPError
		if errors.As(err, &hErr) && (hErr.HTTPStatus == http.StatusNotFound || hErr.Code == "ERR_NOT_FOUND") {
			return nil, nil
		}
		return nil, err
	}
	return res.Schema, nil
}

// CollectionAnalyze computes optimizer statistics for collection and returns a normalized AnalyzeResult.
func (c *Client) CollectionAnalyze(ctx context.Context, collection string) (*client.AnalyzeResult, error) {
	var raw map[string]any
	err := c.RPC(ctx, map[string]any{
		"op":         "analyze",
		"collection": collection,
	}, &raw)
	if err != nil {
		return nil, err
	}
	out := &client.AnalyzeResult{
		Collection: collection,
	}
	if s, ok := raw["collection"].(string); ok && s != "" {
		out.Collection = s
	}
	if v, ok := toInt64(raw["analyzed_indexes"]); ok {
		out.AnalyzedIndexes = int(v)
	}
	if v, ok := toInt64(raw["estimated_doc_count"]); ok {
		out.EstimatedDocCount = v
	}
	return out, nil
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return i, true
		}
		if f, err := n.Float64(); err == nil {
			return int64(f), true
		}
	case int64:
		return n, true
	case int:
		return int64(n), true
	case float64:
		return int64(n), true
	}
	return 0, false
}
