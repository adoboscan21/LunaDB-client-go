package client

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

const (
	defaultPoolSize          = 5
	defaultDialTimeout       = 10 * time.Second
	defaultReadTimeout       = 30 * time.Second
	defaultWriteTimeout      = 30 * time.Second
	defaultAcquireTimeout    = 10 * time.Second
	defaultMaxIdleTime       = 60 * time.Second
	defaultWakeRetryAttempts = 3
	connReadBufSize          = 16 * 1024
)

type connWrapper struct {
	conn              net.Conn
	reader            *bufio.Reader
	authenticatedUser string
	lastUsedNano      atomic.Int64
	closed            atomic.Bool
	closeOnce         sync.Once
	closeErr          error
}

func (cw *connWrapper) closeConn() error {
	if cw == nil {
		return nil
	}
	cw.closeOnce.Do(func() {
		cw.closed.Store(true)
		if cw.conn != nil {
			cw.closeErr = cw.conn.Close()
		}
	})
	return cw.closeErr
}

type poolWaiter struct {
	// ch is buffered with size 1. Receiving non-nil hands off an idle healthy connection
	// (already registered in inUse); receiving nil hands off a reserved slot to dial fresh.
	ch chan *connWrapper
}

// Client manages a thread-safe TLS connection pool to a LunaDB server.
type Client struct {
	host           string
	port           int
	database       string
	username       string
	password       string
	token          string
	serverCertPath string
	serverCertPEM  []byte
	serverName     string
	insecure       bool
	baseTLSConfig  *tls.Config

	poolSize       int
	minPoolSize    int
	lazyConnect    bool
	maxIdleTime    time.Duration
	wakeRetries    int
	dialTimeout    time.Duration
	readTimeout    time.Duration
	writeTimeout   time.Duration
	acquireTimeout time.Duration

	mu            sync.Mutex
	tlsConfig     *tls.Config
	connected     bool
	isClosed      bool
	closedCh      chan struct{}
	baseCtx       context.Context
	baseCancel    context.CancelFunc
	idle          []*connWrapper
	inUse         map[*connWrapper]struct{}
	activeSlots   int
	waiters       []*poolWaiter
	authenticated    atomic.Bool
	serverInfo       *ServerInfo
	readPreference   ReadPreference
	lastSeenWriteLSN atomic.Uint64

	// testDialHook allows unit tests to inject custom transports (e.g. net.Pipe) cleanly.
	testDialHook func(ctx context.Context) (net.Conn, error)
}

// NewClient creates a new Client configured with ClientOptions.
// Call Connect (or ConnectContext) before executing commands.
func NewClient(opts ClientOptions) *Client {
	poolSize := opts.PoolSize
	if poolSize <= 0 {
		poolSize = defaultPoolSize
	}
	minPoolSize := 1
	if opts.LazyConnect {
		minPoolSize = 0
	} else if opts.MinPoolSize > 0 {
		minPoolSize = opts.MinPoolSize
		if minPoolSize > poolSize {
			minPoolSize = poolSize
		}
	}

	maxIdleTime := opts.MaxIdleTime
	if maxIdleTime == 0 {
		maxIdleTime = defaultMaxIdleTime
	} else if maxIdleTime < 0 {
		maxIdleTime = 0
	}

	wakeRetries := opts.WakeRetryAttempts
	if wakeRetries == 0 {
		wakeRetries = defaultWakeRetryAttempts
	} else if wakeRetries < 0 {
		wakeRetries = 0
	}

	dialTimeout := opts.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}
	readTimeout := opts.ReadTimeout
	if readTimeout <= 0 {
		readTimeout = defaultReadTimeout
	}
	writeTimeout := opts.WriteTimeout
	if writeTimeout <= 0 {
		writeTimeout = defaultWriteTimeout
	}
	acquireTimeout := opts.AcquireTimeout
	if acquireTimeout <= 0 {
		acquireTimeout = defaultAcquireTimeout
	}

	var certPEMCopy []byte
	if len(opts.ServerCertPEM) > 0 {
		certPEMCopy = append([]byte(nil), opts.ServerCertPEM...)
	}
	var baseTLS *tls.Config
	if opts.TLSConfig != nil {
		baseTLS = opts.TLSConfig.Clone()
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())

	return &Client{
		host:           opts.Host,
		port:           opts.Port,
		database:       opts.Database,
		username:       opts.Username,
		password:       opts.Password,
		token:          opts.Token,
		serverCertPath: opts.ServerCertPath,
		serverCertPEM:  certPEMCopy,
		serverName:     opts.ServerName,
		insecure:       opts.InsecureSkipVerify,
		baseTLSConfig:  baseTLS,
		poolSize:       poolSize,
		minPoolSize:    minPoolSize,
		lazyConnect:    opts.LazyConnect,
		maxIdleTime:    maxIdleTime,
		readPreference: opts.ReadPreference,
		wakeRetries:    wakeRetries,
		dialTimeout:    dialTimeout,
		readTimeout:    readTimeout,
		writeTimeout:   writeTimeout,
		acquireTimeout: acquireTimeout,
		closedCh:       make(chan struct{}),
		baseCtx:        baseCtx,
		baseCancel:     baseCancel,
		inUse:          make(map[*connWrapper]struct{}),
	}
}

// Database returns the target database/namespace configured on the Client (empty string if default).
func (c *Client) Database() string {
	return c.database
}

// String returns a redacted description of the Client without exposing credentials.
func (c *Client) String() string {
	return fmt.Sprintf("Client{Host:%q, Port:%d, Database:%q, Username:%q, PoolSize:%d, Authenticated:%v}",
		c.host, c.port, c.database, c.username, c.poolSize, c.IsAuthenticated())
}

// IsAuthenticated reports whether the client has an active authenticated session.
func (c *Client) IsAuthenticated() bool {
	return c.authenticated.Load()
}

func (c *Client) markUnauthenticated() {
	c.authenticated.Store(false)
}

func (c *Client) validateCredentials() error {
	c.mu.Lock()
	user := c.username
	pass := c.password
	tok := c.token
	c.mu.Unlock()

	if tok != "" {
		if uint64(len(tok)) > uint64(MaxTokenFieldLen) {
			return fmt.Errorf("%w: token exceeds %d bytes", ErrInvalidCredentials, MaxTokenFieldLen)
		}
		return nil
	}
	if user == "" || pass == "" {
		return fmt.Errorf("%w: username and password (or token) are required", ErrInvalidCredentials)
	}
	if uint64(len(user)) > uint64(MaxAuthFieldLen) {
		return fmt.Errorf("%w: username exceeds %d bytes", ErrInvalidCredentials, MaxAuthFieldLen)
	}
	if len([]byte(pass)) > MaxBcryptPasswordBytes {
		return fmt.Errorf("%w: password exceeds %d bytes", ErrInvalidCredentials, MaxBcryptPasswordBytes)
	}
	return nil
}

func (c *Client) buildTLSConfig() (*tls.Config, error) {
	var cfg *tls.Config
	if c.baseTLSConfig != nil {
		cfg = c.baseTLSConfig.Clone()
	} else {
		cfg = &tls.Config{}
	}

	if cfg.MinVersion < tls.VersionTLS12 {
		cfg.MinVersion = tls.VersionTLS12
	}
	if c.insecure {
		cfg.InsecureSkipVerify = true
	}

	serverName := c.serverName
	if serverName == "" {
		serverName = c.host
	}
	if cfg.ServerName == "" && serverName != "" {
		cfg.ServerName = serverName
	}

	var pemBytes []byte
	if len(c.serverCertPEM) > 0 {
		pemBytes = c.serverCertPEM
	} else if c.serverCertPath != "" {
		var err error
		pemBytes, err = os.ReadFile(c.serverCertPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read server certificate %q: %w", c.serverCertPath, err)
		}
	}

	if len(pemBytes) > 0 {
		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("failed to parse PEM certificate")
		}
		cfg.RootCAs = caCertPool
	}

	return cfg, nil
}

// Connect initializes and authenticates the TLS connection pool using context.Background().
func (c *Client) Connect() error {
	return c.ConnectContext(context.Background())
}

// ConnectContext initializes and authenticates the TLS connection pool respecting ctx.
// Calling ConnectContext on an already-connected Client is a safe no-op.
func (c *Client) ConnectContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.validateCredentials(); err != nil {
		return err
	}

	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		return ErrClientClosed
	}
	if c.connected {
		c.mu.Unlock()
		return nil
	}
	c.mu.Unlock()

	tlsCfg, err := c.buildTLSConfig()
	if err != nil {
		return err
	}

	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		return ErrClientClosed
	}
	if c.connected {
		c.mu.Unlock()
		return nil
	}
	c.tlsConfig = tlsCfg
	if c.lazyConnect || c.minPoolSize == 0 {
		c.connected = true
		c.mu.Unlock()
		return nil
	}
	initialConns := c.minPoolSize
	c.mu.Unlock()

	dialed := make([]*connWrapper, initialConns)
	errs := make([]error, initialConns)

	var wg sync.WaitGroup
	for i := 0; i < initialConns; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			cw, dialErr := c.dialAndAuth(ctx)
			dialed[idx] = cw
			errs[idx] = dialErr
		}(i)
	}
	wg.Wait()

	var firstErr error
	for _, e := range errs {
		if e != nil && firstErr == nil {
			firstErr = e
		}
	}
	if firstErr != nil {
		for _, cw := range dialed {
			if cw != nil {
				_ = cw.closeConn()
			}
		}
		return fmt.Errorf("failed to initialize connection pool: %w", firstErr)
	}

	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		for _, cw := range dialed {
			if cw != nil {
				_ = cw.closeConn()
			}
		}
		return ErrClientClosed
	}
	if c.connected {
		// Another goroutine won a concurrent Connect race; close our extra connections cleanly.
		c.mu.Unlock()
		for _, cw := range dialed {
			if cw != nil {
				_ = cw.closeConn()
			}
		}
		return nil
	}
	nowNano := time.Now().UnixNano()
	for _, cw := range dialed {
		if cw != nil {
			cw.lastUsedNano.Store(nowNano)
		}
	}
	c.idle = append(c.idle, dialed...)
	c.activeSlots = len(c.idle)
	c.connected = true
	c.authenticated.Store(true)
	c.mu.Unlock()

	return nil
}

// Close shuts down the connection pool, closes all idle and active connections,
// unblocks any waiting callers with ErrClientClosed, and clears stored credentials.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		return nil
	}
	c.isClosed = true
	c.connected = false
	c.authenticated.Store(false)
	c.password = ""
	c.token = ""
	close(c.closedCh)
	baseCancel := c.baseCancel

	toClose := make([]net.Conn, 0, len(c.idle)+len(c.inUse))
	for _, cw := range c.idle {
		if cw != nil && cw.conn != nil {
			toClose = append(toClose, cw.conn)
			cw.closed.Store(true)
			cw.conn = nil
		}
	}
	c.activeSlots -= len(c.idle)
	c.idle = nil

	// Close underlying sockets of checked-out connections to unblock any active I/O;
	// their owners will remove themselves from c.inUse on releaseConn.
	for cw := range c.inUse {
		if cw != nil && cw.conn != nil {
			toClose = append(toClose, cw.conn)
			cw.closed.Store(true)
		}
	}
	c.waiters = nil
	c.mu.Unlock()

	if baseCancel != nil {
		baseCancel()
	}

	var firstErr error
	for _, conn := range toClose {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (c *Client) dialAndAuth(ctx context.Context) (*connWrapper, error) {
	maxRetries := c.wakeRetries
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		cw, err := c.dialAndAuthOnce(ctx)
		if err == nil {
			return cw, nil
		}
		lastErr = err
		if !errors.Is(err, ErrEndpointWaking) || attempt == maxRetries {
			return nil, err
		}
		if err := c.sleepWakeRetry(ctx, attempt); err != nil {
			return nil, err
		}
	}
	return nil, lastErr
}

func (c *Client) sleepWakeRetry(ctx context.Context, attempt int) error {
	base := 100 * time.Millisecond
	delay := base << min(attempt, 4)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	var baseDone <-chan struct{}
	if c.baseCtx != nil {
		baseDone = c.baseCtx.Done()
	}
	select {
	case <-timer.C:
		return nil
	case <-baseDone:
		return ErrClientClosed
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) dialAndAuthOnce(ctx context.Context) (*connWrapper, error) {
	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		return nil, ErrClientClosed
	}
	tlsCfg := c.tlsConfig
	user := c.username
	pass := c.password
	tok := c.token
	db := c.database
	dialHook := c.testDialHook
	c.mu.Unlock()

	var dialCtx context.Context
	var cancel context.CancelFunc
	if c.dialTimeout > 0 {
		dialCtx, cancel = context.WithTimeout(ctx, c.dialTimeout)
	} else {
		dialCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	var stopBase func() bool
	if c.baseCtx != nil {
		stopBase = context.AfterFunc(c.baseCtx, cancel)
		defer stopBase()
	}

	var rawConn net.Conn
	var err error
	if dialHook != nil {
		rawConn, err = dialHook(dialCtx)
	} else {
		if tlsCfg == nil {
			tlsCfg, err = c.buildTLSConfig()
			if err != nil {
				return nil, err
			}
		}
		addr := net.JoinHostPort(c.host, strconv.Itoa(c.port))
		dialer := &tls.Dialer{
			NetDialer: &net.Dialer{Timeout: c.dialTimeout},
			Config:    tlsCfg.Clone(),
		}
		rawConn, err = dialer.DialContext(dialCtx, "tcp", addr)
	}
	if err != nil {
		if c.baseCtx != nil && c.baseCtx.Err() != nil {
			return nil, ErrClientClosed
		}
		return nil, fmt.Errorf("failed to connect via TLS: %w", err)
	}

	// Explicitly disable Nagle's algorithm (TCP_NODELAY) on the underlying TCP connection.
	if tlsConn, ok := rawConn.(*tls.Conn); ok {
		if tcpConn, okTCP := tlsConn.NetConn().(*net.TCPConn); okTCP {
			_ = tcpConn.SetNoDelay(true)
		}
	} else if tcpConn, okTCP := rawConn.(*net.TCPConn); okTCP {
		_ = tcpConn.SetNoDelay(true)
	}

	cw := &connWrapper{
		conn:   rawConn,
		reader: bufio.NewReaderSize(rawConn, connReadBufSize),
	}

	if hErr := c.performHello(dialCtx, cw, db); hErr != nil {
		_ = cw.closeConn()
		if c.baseCtx != nil && c.baseCtx.Err() != nil {
			return nil, ErrClientClosed
		}
		return nil, hErr
	}

	if tok != "" {
		if err := c.performTokenAuthentication(dialCtx, cw, tok); err != nil {
			_ = cw.closeConn()
			if c.baseCtx != nil && c.baseCtx.Err() != nil {
				return nil, ErrClientClosed
			}
			return nil, err
		}
		cw.lastUsedNano.Store(time.Now().UnixNano())
		c.authenticated.Store(true)
		return cw, nil
	}

	if err := c.performAuthentication(dialCtx, cw, user, pass); err != nil {
		_ = cw.closeConn()
		if c.baseCtx != nil && c.baseCtx.Err() != nil {
			return nil, ErrClientClosed
		}
		return nil, err
	}
	cw.lastUsedNano.Store(time.Now().UnixNano())
	c.authenticated.Store(true)
	return cw, nil
}

func (c *Client) performHello(ctx context.Context, cw *connWrapper, database string) error {
	helloDoc := bson.M{
		"protocol_version": 3,
		"client_name":      "LunaDB-client-go",
		"client_version":   "3.3.0",
		"capabilities": []string{
			"structured_errors", "index_v2", "schema", "tx_options",
			"auth_token", "cursor", "analyze", "compact",
			"quota_errors", "timelines", "atomic_ops", "change_streams", "hybrid_search", "causal_reads",
			"mget", "rollups",
		},
	}
	if database != "" {
		helloDoc["database"] = database
	}
	helloBytes, err := bson.Marshal(helloDoc)
	if err != nil {
		return err
	}
	fb, err := acquireFrameBuilder(cmdHello, func(fb *frameBuilder) error {
		return fb.writeBytes(helloBytes)
	})
	if err != nil {
		return err
	}
	defer releaseFrameBuilder(fb)

	resp, err := c.roundTrip(ctx, cw, fb.buf.Bytes())
	if err != nil {
		return fmt.Errorf("hello exchange failed: %w", err)
	}
	if !resp.OK() {
		return fmt.Errorf("hello rejected: %w", resp.Err())
	}
	if len(resp.RawData) > 0 {
		var info ServerInfo
		if uErr := bson.Unmarshal(resp.RawData, &info); uErr == nil {
			c.mu.Lock()
			c.serverInfo = &info
			c.mu.Unlock()
		}
	}
	return nil
}

func (c *Client) performTokenAuthentication(ctx context.Context, cw *connWrapper, token string) error {
	fb, err := acquireFrameBuilder(cmdAuthToken, func(fb *frameBuilder) error {
		return fb.writeStringWithMax(token, MaxTokenFieldLen, "token")
	})
	if err != nil {
		return err
	}
	defer releaseFrameBuilder(fb)

	resp, err := c.roundTrip(ctx, cw, fb.buf.Bytes())
	if err != nil {
		return fmt.Errorf("token auth exchange failed: %w", err)
	}
	if resp.StatusCode == StatusOK {
		cw.authenticatedUser = "token"
		return nil
	}
	if resp.StatusCode == StatusUnauthorized || responseStructuredCode(resp) == ErrCodeAuthInvalid {
		return fmt.Errorf("%w: %w", ErrAuthFailed, resp.Err())
	}
	return resp.Err()
}

func (c *Client) performAuthentication(ctx context.Context, cw *connWrapper, username, password string) error {
	fb, err := acquireFrameBuilder(cmdAuthenticate, func(fb *frameBuilder) error {
		if err := fb.writeAuthString(username, "username"); err != nil {
			return err
		}
		return fb.writeAuthString(password, "password")
	})
	if err != nil {
		return err
	}
	defer releaseFrameBuilder(fb)

	resp, err := c.roundTrip(ctx, cw, fb.buf.Bytes())
	if err != nil {
		return fmt.Errorf("auth exchange failed: %w", err)
	}
	if resp.StatusCode == StatusOK {
		cw.authenticatedUser = username
		return nil
	}
	if resp.StatusCode == StatusUnauthorized || responseStructuredCode(resp) == ErrCodeAuthInvalid {
		return fmt.Errorf("%w: %w", ErrAuthFailed, resp.Err())
	}
	return resp.Err()
}

func (c *Client) acquireConnWithState(ctx context.Context) (*connWrapper, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}

	nowNano := time.Now().UnixNano()
	var expiredConns []net.Conn
	defer func() {
		for _, conn := range expiredConns {
			_ = conn.Close()
		}
	}()

	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		return nil, false, ErrClientClosed
	}
	if !c.connected {
		c.mu.Unlock()
		return nil, false, ErrClientNotConnected
	}

	// LIFO reuse keeps hot connections active while evicting sockets exceeding MaxIdleTime.
	for len(c.idle) > 0 {
		last := len(c.idle) - 1
		cw := c.idle[last]
		c.idle[last] = nil
		c.idle = c.idle[:last]
		if cw != nil && !cw.closed.Load() && cw.conn != nil {
			if c.maxIdleTime > 0 {
				lastUsed := cw.lastUsedNano.Load()
				if lastUsed > 0 && time.Duration(nowNano-lastUsed) > c.maxIdleTime {
					expiredConns = append(expiredConns, cw.conn)
					cw.closed.Store(true)
					cw.conn = nil
					c.activeSlots--
					continue
				}
			}
			c.inUse[cw] = struct{}{}
			c.mu.Unlock()
			return cw, true, nil
		}
		c.activeSlots--
	}

	if c.activeSlots < c.poolSize {
		c.activeSlots++
		c.mu.Unlock()
		cw, err := c.dialSlot(ctx)
		return cw, false, err
	}

	w := &poolWaiter{ch: make(chan *connWrapper, 1)}
	c.waiters = append(c.waiters, w)
	closedCh := c.closedCh
	c.mu.Unlock()

	waitCtx := ctx
	var cancel context.CancelFunc
	if c.acquireTimeout > 0 {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			waitCtx, cancel = context.WithTimeout(ctx, c.acquireTimeout)
			defer cancel()
		}
	}

	select {
	case cw := <-w.ch:
		if cw != nil {
			return cw, true, nil
		}
		// A free slot was transferred directly to us; dial a fresh connection.
		cwFresh, err := c.dialSlot(ctx)
		return cwFresh, false, err
	case <-closedCh:
		c.cancelWaiter(w)
		return nil, false, ErrClientClosed
	case <-waitCtx.Done():
		c.cancelWaiter(w)
		return nil, false, waitCtx.Err()
	}
}

func (c *Client) dialSlot(ctx context.Context) (*connWrapper, error) {
	cw, err := c.dialAndAuth(ctx)
	if err != nil {
		c.releaseVacantSlot()
		return nil, err
	}

	c.mu.Lock()
	if c.isClosed {
		c.activeSlots--
		c.mu.Unlock()
		_ = cw.closeConn()
		return nil, ErrClientClosed
	}
	c.inUse[cw] = struct{}{}
	c.mu.Unlock()
	return cw, nil
}

func (c *Client) cancelWaiter(w *poolWaiter) {
	c.mu.Lock()
	removed := false
	for i, candidate := range c.waiters {
		if candidate == w {
			copy(c.waiters[i:], c.waiters[i+1:])
			c.waiters[len(c.waiters)-1] = nil
			c.waiters = c.waiters[:len(c.waiters)-1]
			removed = true
			break
		}
	}
	c.mu.Unlock()
	if removed {
		return
	}

	// Sender already popped w from c.waiters and delivered into buffered w.ch.
	select {
	case cw := <-w.ch:
		if cw != nil {
			c.releaseConn(cw, true)
		} else {
			c.releaseVacantSlot()
		}
	default:
	}
}

func (c *Client) releaseVacantSlot() {
	c.mu.Lock()
	if !c.isClosed && len(c.waiters) > 0 {
		w := c.waiters[0]
		c.waiters[0] = nil
		c.waiters = c.waiters[1:]
		w.ch <- nil
		c.mu.Unlock()
		return
	}
	if c.activeSlots > 0 {
		c.activeSlots--
	}
	c.mu.Unlock()
}

// releaseConn returns a checked-out connection to the pool (if healthy) or destroys it
// and transfers its slot to the next waiter (if unhealthy). Strictly idempotent per borrow.
func (c *Client) releaseConn(cw *connWrapper, healthy bool) {
	if cw == nil {
		return
	}

	c.mu.Lock()
	if _, tracked := c.inUse[cw]; !tracked {
		c.mu.Unlock()
		return
	}
	delete(c.inUse, cw)

	if !healthy || cw.closed.Load() || cw.conn == nil || c.isClosed {
		rawConn := cw.conn
		cw.closed.Store(true)
		cw.conn = nil
		if !c.isClosed && len(c.waiters) > 0 {
			w := c.waiters[0]
			c.waiters[0] = nil
			c.waiters = c.waiters[1:]
			w.ch <- nil
		} else if c.activeSlots > 0 {
			c.activeSlots--
		}
		c.mu.Unlock()
		if rawConn != nil {
			_ = rawConn.Close()
		}
		return
	}

	cw.lastUsedNano.Store(time.Now().UnixNano())

	if len(c.waiters) > 0 {
		w := c.waiters[0]
		c.waiters[0] = nil
		c.waiters = c.waiters[1:]
		c.inUse[cw] = struct{}{}
		w.ch <- cw
		c.mu.Unlock()
		return
	}

	c.idle = append(c.idle, cw)
	c.mu.Unlock()
}

func effectiveDeadline(ctx context.Context, fallback time.Duration) (dl time.Time, fromCtx bool) {
	if fallback > 0 {
		dl = time.Now().Add(fallback)
	}
	if ctxDL, ok := ctx.Deadline(); ok {
		if dl.IsZero() || !ctxDL.After(dl) {
			return ctxDL, true
		}
	}
	return dl, false
}

// roundTrip writes a complete binary frame and reads the full server response while enforcing
// per-operation timeouts and context cancellation. It NEVER retries after writing bytes.
func (c *Client) roundTrip(ctx context.Context, cw *connWrapper, frame []byte) (resp *CommandResponse, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if cw == nil || cw.conn == nil || cw.closed.Load() {
		return nil, ErrClientClosed
	}

	conn := cw.conn
	var dlMu sync.Mutex
	var ctxCancelled bool
	var afterDone chan struct{}
	var stopCancel func() bool

	if ctx.Done() != nil {
		afterDone = make(chan struct{})
		stopCancel = context.AfterFunc(ctx, func() {
			defer close(afterDone)
			dlMu.Lock()
			ctxCancelled = true
			// Immediately interrupt any blocked Read/Write on ctx cancellation.
			_ = conn.SetDeadline(time.Unix(1, 0))
			dlMu.Unlock()
		})
	}
	defer func() {
		if stopCancel != nil && !stopCancel() {
			// AfterFunc already started (or was scheduled); wait for it to finish
			// before resetting deadlines or returning cw to the pool.
			<-afterDone
		}
		if err == nil {
			_ = conn.SetDeadline(time.Time{})
		}
	}()

	writeDL, writeFromCtx := effectiveDeadline(ctx, c.writeTimeout)
	dlMu.Lock()
	if ctxCancelled || ctx.Err() != nil {
		dlMu.Unlock()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, context.Canceled
	}
	if !writeDL.IsZero() {
		if dlErr := conn.SetWriteDeadline(writeDL); dlErr != nil {
			dlMu.Unlock()
			return nil, dlErr
		}
	}
	dlMu.Unlock()

	if writeErr := writeFull(conn, frame); writeErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if writeFromCtx && errors.Is(writeErr, os.ErrDeadlineExceeded) {
			return nil, context.DeadlineExceeded
		}
		return nil, writeErr
	}

	readDL, readFromCtx := effectiveDeadline(ctx, c.readTimeout)
	dlMu.Lock()
	if ctxCancelled || ctx.Err() != nil {
		dlMu.Unlock()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, context.Canceled
	}
	if !readDL.IsZero() {
		if dlErr := conn.SetReadDeadline(readDL); dlErr != nil {
			dlMu.Unlock()
			return nil, dlErr
		}
	}
	dlMu.Unlock()

	resp, readErr := readResponseFrame(cw.reader)
	if readErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if readFromCtx && errors.Is(readErr, os.ErrDeadlineExceeded) {
			return nil, context.DeadlineExceeded
		}
		return nil, readErr
	}
	return resp, nil
}

// executeBuiltFrame builds a frame using the pooled frameBuilder, sends it synchronously,
// and immediately returns the buffer to the pool once roundTrip finishes (zero frame-buffer allocs).
func (c *Client) executeBuiltFrame(ctx context.Context, cmd byte, fn func(fb *frameBuilder) error) (*CommandResponse, error) {
	fb, err := acquireFrameBuilder(cmd, fn)
	if err != nil {
		return nil, err
	}
	defer releaseFrameBuilder(fb)
	return c.executeFrame(ctx, fb.buf.Bytes())
}

func isWriteCommand(cmd byte) bool {
	switch cmd {
	case cmdCollectionCreate,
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
		cmdRollupDelete:
		return true
	default:
		return false
	}
}

func isIdempotentReadCommand(cmd byte) bool {
	switch cmd {
	case cmdCollectionList,
		cmdCollectionIndexList,
		cmdCollectionItemGet,
		cmdCollectionItemGetMany,
		cmdCollectionItemList,
		cmdCollectionQuery,
		cmdCollectionSchemaGet,
		cmdRollupList,
		cmdRollupQuery:
		return true
	default:
		return false
	}
}

func isRetryableDeadSocketErr(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	if errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded) ||
		errors.Is(err, ErrClientClosed) ||
		errors.Is(err, ErrProtocol) ||
		errors.Is(err, ErrPayloadTooLarge) {
		return false
	}
	return true
}

// executeFrame executes a single stateless command on a pooled connection.
// Logical server errors (StatusError, StatusNotFound, etc.) return (resp, nil) and keep the socket alive,
// unless the server closes the connection (StatusBadCommand or invalidated session).
// For strictly read-only idempotent commands that hit a dead reused idle socket, it transparently
// discards the dead socket and redials at most once; mutations are NEVER auto-retried after hitting wire.
// evictIdleUpTo closes and removes all idle connections whose lastUsedNano <= cutoffNano.
// When a reused idle socket fails with a transport drop (e.g. server restart, failover, or /admin/suspend),
// every older idle socket in the pool belongs to the same dead generation and is purged in O(N).
func (c *Client) evictIdleUpTo(cutoffNano int64) {
	if cutoffNano <= 0 {
		return
	}
	var toClose []net.Conn
	c.mu.Lock()
	if !c.isClosed && len(c.idle) > 0 {
		kept := c.idle[:0]
		for _, icw := range c.idle {
			if icw == nil || icw.closed.Load() || icw.conn == nil {
				c.activeSlots--
				continue
			}
			if icw.lastUsedNano.Load() <= cutoffNano {
				toClose = append(toClose, icw.conn)
				icw.closed.Store(true)
				icw.conn = nil
				c.activeSlots--
				continue
			}
			kept = append(kept, icw)
		}
		for i := len(kept); i < len(c.idle); i++ {
			c.idle[i] = nil
		}
		c.idle = kept
	}
	c.mu.Unlock()

	for _, conn := range toClose {
		_ = conn.Close()
	}
}

func (c *Client) executeFrame(ctx context.Context, frame []byte) (*CommandResponse, error) {
	var cmd byte
	if len(frame) > 0 {
		cmd = frame[0]
	}

	cw, reusedIdle, err := c.acquireConnWithState(ctx)
	if err != nil {
		return nil, err
	}

	resp, rtErr := c.roundTrip(ctx, cw, frame)
	if rtErr != nil {
		failedAt := cw.lastUsedNano.Load()
		// Any wire/framing/context error leaves stream state unknown: discard and close socket.
		c.releaseConn(cw, false)
		if reusedIdle && isRetryableDeadSocketErr(ctx, rtErr) {
			c.evictIdleUpTo(failedAt)
			if isIdempotentReadCommand(cmd) {
				cw2, _, err2 := c.acquireConnWithState(ctx)
				if err2 != nil {
					return nil, err2
				}
				resp2, rtErr2 := c.roundTrip(ctx, cw2, frame)
				if rtErr2 != nil {
					c.releaseConn(cw2, false)
					return nil, rtErr2
				}
				healthy2 := !serverWillCloseConnection(resp2)
				if !healthy2 && resp2.StatusCode == StatusUnauthorized {
					c.markUnauthenticated()
				}
				evictPool2 := responseRequiresPoolEviction(resp2)
				c.releaseConn(cw2, healthy2)
				if evictPool2 {
					c.evictIdleUpTo(time.Now().UnixNano())
				}
				return resp2, nil
			}
		}
		return nil, rtErr
	}

	healthy := !serverWillCloseConnection(resp)
	if !healthy && resp.StatusCode == StatusUnauthorized {
		c.markUnauthenticated()
	}
	evictPool := responseRequiresPoolEviction(resp)
	c.releaseConn(cw, healthy)
	if evictPool {
		c.evictIdleUpTo(time.Now().UnixNano())
	}
	if resp != nil && resp.OK() && isWriteCommand(cmd) {
		if lsn := resp.CommitLSN(); lsn > 0 {
			c.ObserveLSN(lsn)
		}
	}
	return resp, nil
}

// SessionLSN returns the highest durable write CommitLSN observed by this Client instance (0 if none).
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

// ReadPreference returns the Client's configured default ReadPreference (ReadPrimary when unset).
func (c *Client) ReadPreference() ReadPreference {
	if c == nil || c.readPreference == "" {
		return ReadPrimary
	}
	return c.readPreference
}
