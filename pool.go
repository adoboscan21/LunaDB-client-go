package client

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

const (
	defaultPoolSize       = 5
	defaultDialTimeout    = 10 * time.Second
	defaultReadTimeout    = 30 * time.Second
	defaultWriteTimeout   = 30 * time.Second
	defaultAcquireTimeout = 10 * time.Second
	connReadBufSize       = 16 * 1024
)

type connWrapper struct {
	conn              net.Conn
	reader            *bufio.Reader
	authenticatedUser string
	closed            atomic.Bool
}

func (cw *connWrapper) closeConn() error {
	if cw == nil {
		return nil
	}
	cw.closed.Store(true)
	if cw.conn != nil {
		err := cw.conn.Close()
		cw.conn = nil
		return err
	}
	return nil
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
	username       string
	password       string
	token          string
	disableHello   bool
	serverCertPath string
	serverCertPEM  []byte
	serverName     string
	insecure       bool
	baseTLSConfig  *tls.Config

	poolSize       int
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
	waiters          []*poolWaiter
	authenticated    atomic.Bool
	serverV1Fallback atomic.Bool
	serverInfo       *ServerInfo

	// testDialHook allows unit tests to inject custom transports (e.g. net.Pipe) cleanly.
	testDialHook func(ctx context.Context) (net.Conn, error)
	forceHello   bool
}

// NewClient creates a new Client configured with ClientOptions.
// Call Connect (or ConnectContext) before executing commands.
func NewClient(opts ClientOptions) *Client {
	poolSize := opts.PoolSize
	if poolSize <= 0 {
		poolSize = defaultPoolSize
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
		username:       opts.Username,
		password:       opts.Password,
		token:          opts.Token,
		disableHello:   opts.DisableHello,
		serverCertPath: opts.ServerCertPath,
		serverCertPEM:  certPEMCopy,
		serverName:     opts.ServerName,
		insecure:       opts.InsecureSkipVerify,
		baseTLSConfig:  baseTLS,
		poolSize:       poolSize,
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

// String returns a redacted description of the Client without exposing credentials.
func (c *Client) String() string {
	return fmt.Sprintf("Client{Host:%q, Port:%d, Username:%q, PoolSize:%d, Authenticated:%v}",
		c.host, c.port, c.username, c.poolSize, c.IsAuthenticated())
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
	c.mu.Unlock()

	dialed := make([]*connWrapper, c.poolSize)
	errs := make([]error, c.poolSize)

	var wg sync.WaitGroup
	for i := 0; i < c.poolSize; i++ {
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
	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		return nil, ErrClientClosed
	}
	tlsCfg := c.tlsConfig
	user := c.username
	pass := c.password
	tok := c.token
	dialHook := c.testDialHook
	doHello := (!c.disableHello && !c.serverV1Fallback.Load()) && (dialHook == nil || c.forceHello)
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

	if doHello {
		if v1Fallback, hErr := c.performHello(dialCtx, cw); hErr != nil {
			_ = cw.closeConn()
			if v1Fallback {
				c.serverV1Fallback.Store(true)
				return c.dialAndAuth(ctx)
			}
			if c.baseCtx != nil && c.baseCtx.Err() != nil {
				return nil, ErrClientClosed
			}
			return nil, hErr
		}
	}

	if tok != "" {
		if err := c.performTokenAuthentication(dialCtx, cw, tok); err != nil {
			_ = cw.closeConn()
			if c.baseCtx != nil && c.baseCtx.Err() != nil {
				return nil, ErrClientClosed
			}
			return nil, err
		}
		return cw, nil
	}

	if err := c.performAuthentication(dialCtx, cw, user, pass); err != nil {
		_ = cw.closeConn()
		if c.baseCtx != nil && c.baseCtx.Err() != nil {
			return nil, ErrClientClosed
		}
		return nil, err
	}
	return cw, nil
}

func (c *Client) performHello(ctx context.Context, cw *connWrapper) (v1Fallback bool, err error) {
	helloBytes, err := bson.Marshal(bson.M{
		"protocol_version": 2,
		"client_name":      "LunaDB-client-go",
		"client_version":   "2.0.0",
		"capabilities": []string{
			"structured_errors", "index_v2", "schema", "tx_options",
			"auth_token", "cursor", "analyze", "compact",
		},
	})
	if err != nil {
		return false, err
	}
	fb, err := acquireFrameBuilder(cmdHello, func(fb *frameBuilder) error {
		return fb.writeBytes(helloBytes)
	})
	if err != nil {
		return false, err
	}
	defer releaseFrameBuilder(fb)

	resp, err := c.roundTrip(ctx, cw, fb.buf.Bytes())
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return true, fmt.Errorf("hello closed by legacy server: %w", err)
		}
		return false, fmt.Errorf("hello exchange failed: %w", err)
	}
	if resp.StatusCode == StatusBadCommand {
		return true, fmt.Errorf("server does not support Protocol v2 HELLO")
	}
	if !resp.OK() {
		return false, fmt.Errorf("hello rejected: %w", resp.Err())
	}
	if len(resp.RawData) > 0 {
		var info ServerInfo
		if uErr := bson.Unmarshal(resp.RawData, &info); uErr == nil {
			c.mu.Lock()
			c.serverInfo = &info
			c.mu.Unlock()
		}
	}
	return false, nil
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
	return fmt.Errorf("%w: %w", ErrAuthFailed, resp.Err())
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
	return fmt.Errorf("%w: %w", ErrAuthFailed, resp.Err())
}

// acquireConn borrows a healthy connection from the pool, auto-healing degraded slots
// and respecting context cancellation and AcquireTimeout.
func (c *Client) acquireConn(ctx context.Context) (*connWrapper, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		return nil, ErrClientClosed
	}
	if !c.connected {
		c.mu.Unlock()
		return nil, ErrClientNotConnected
	}

	// LIFO reuse keeps hot connections active and surfaces stale sockets early.
	for len(c.idle) > 0 {
		last := len(c.idle) - 1
		cw := c.idle[last]
		c.idle[last] = nil
		c.idle = c.idle[:last]
		if cw != nil && !cw.closed.Load() && cw.conn != nil {
			c.inUse[cw] = struct{}{}
			c.mu.Unlock()
			return cw, nil
		}
		c.activeSlots--
	}

	if c.activeSlots < c.poolSize {
		c.activeSlots++
		c.mu.Unlock()
		return c.dialSlot(ctx)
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
			return cw, nil
		}
		// A free slot was transferred directly to us; dial a fresh connection.
		return c.dialSlot(ctx)
	case <-closedCh:
		c.cancelWaiter(w)
		return nil, ErrClientClosed
	case <-waitCtx.Done():
		c.cancelWaiter(w)
		return nil, waitCtx.Err()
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
			c.waiters = append(c.waiters[:i], c.waiters[i+1:]...)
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

// executeFrame executes a single stateless command on a pooled connection.
// Logical server errors (StatusError, StatusNotFound, etc.) return (resp, nil) and keep the socket alive,
// unless the server closes the connection (StatusBadCommand or invalidated session).
func (c *Client) executeFrame(ctx context.Context, frame []byte) (*CommandResponse, error) {
	cw, err := c.acquireConn(ctx)
	if err != nil {
		return nil, err
	}

	resp, rtErr := c.roundTrip(ctx, cw, frame)
	if rtErr != nil {
		// Any wire/framing/context error leaves stream state unknown: discard and close socket.
		c.releaseConn(cw, false)
		return nil, rtErr
	}

	healthy := !serverWillCloseConnection(resp)
	if !healthy && resp.StatusCode == StatusUnauthorized {
		c.markUnauthenticated()
	}
	c.releaseConn(cw, healthy)
	return resp, nil
}
