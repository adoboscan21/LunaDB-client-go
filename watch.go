package client

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

const maxWatchSubFrameBytes = 64 * 1024 * 1024

// ChangeStream reads continuous typed ChangeEvents over a dedicated TLS L4 socket (CmdWatch = 39)
// without consuming slots from Client's command connection pool.
type ChangeStream struct {
	cw          *connWrapper
	mu          sync.Mutex
	resumeToken string
	term        uint64
	lsn         uint64
	current     ChangeEvent
	err         error
	closed      bool
	stopBase    func() bool
}

// Watch opens a dedicated Change Stream subscription over L4 TLS (CmdWatch = 39).
// Always call Close() when finished to release the underlying TLS connection.
func (c *Client) Watch(ctx context.Context, opts ...WatchOptions) (*ChangeStream, error) {
	if ctx == nil {
		ctx = context.Background()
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
	c.mu.Unlock()

	var opt WatchOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	optsBytes, err := bson.Marshal(opt)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal WatchOptions: %w", err)
	}

	watchCtx := ctx
	var cancelWatch context.CancelFunc
	var stopHandshakeBase func() bool
	if c.baseCtx != nil {
		watchCtx, cancelWatch = context.WithCancel(ctx)
		stopHandshakeBase = context.AfterFunc(c.baseCtx, cancelWatch)
		defer func() {
			stopHandshakeBase()
			cancelWatch()
		}()
	}

	cw, err := c.dialAndAuth(watchCtx)
	if err != nil {
		if c.baseCtx != nil && c.baseCtx.Err() != nil {
			return nil, ErrClientClosed
		}
		return nil, err
	}

	fb, err := acquireFrameBuilder(cmdWatch, func(fb *frameBuilder) error {
		return fb.writeBytes(optsBytes)
	})
	if err != nil {
		_ = cw.closeConn()
		return nil, err
	}
	resp, rtErr := c.roundTrip(watchCtx, cw, fb.buf.Bytes())
	releaseFrameBuilder(fb)
	if rtErr != nil {
		_ = cw.closeConn()
		if c.baseCtx != nil && c.baseCtx.Err() != nil {
			return nil, ErrClientClosed
		}
		return nil, rtErr
	}
	if !resp.OK() {
		_ = cw.closeConn()
		return nil, resp.Err()
	}

	var ack struct {
		ResumeToken string `bson:"resume_token"`
		Term        uint64 `bson:"term"`
		LSN         uint64 `bson:"lsn"`
	}
	if len(resp.RawData) > 0 {
		_ = bson.Unmarshal(resp.RawData, &ack)
	}

	_ = cw.conn.SetDeadline(time.Time{})
	cs := &ChangeStream{
		cw:          cw,
		resumeToken: ack.ResumeToken,
		term:        ack.Term,
		lsn:         ack.LSN,
	}
	c.mu.Lock()
	if c.isClosed {
		c.mu.Unlock()
		_ = cw.closeConn()
		return nil, ErrClientClosed
	}
	if c.baseCtx != nil {
		cs.stopBase = context.AfterFunc(c.baseCtx, func() {
			cs.fail(ErrClientClosed)
		})
	}
	c.mu.Unlock()
	return cs, nil
}

// ResumeToken returns the latest deterministic resume_token observed on this stream (updated by both events and heartbeats).
func (cs *ChangeStream) ResumeToken() string {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.resumeToken
}

// Event returns the ChangeEvent most recently loaded by Next(ctx).
func (cs *ChangeStream) Event() ChangeEvent {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.current
}

// Err returns the terminal error (if any) that stopped Next(ctx).
func (cs *ChangeStream) Err() error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.err
}

// Next blocks until the next matching ChangeEvent arrives (transparently advancing ResumeToken across heartbeats),
// the server terminates the stream with WatchFrameEnd, or ctx is cancelled.
func (cs *ChangeStream) Next(ctx context.Context) (ok bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	cs.mu.Lock()
	if cs.closed || cs.err != nil || cs.cw == nil || cs.cw.conn == nil {
		cs.mu.Unlock()
		return false
	}
	cw := cs.cw
	rawConn := cw.conn
	cs.mu.Unlock()

	if err := ctx.Err(); err != nil {
		cs.fail(err)
		return false
	}

	var afterDone chan struct{}
	var stopCancel func() bool
	if ctx.Done() != nil {
		afterDone = make(chan struct{})
		stopCancel = context.AfterFunc(ctx, func() {
			defer close(afterDone)
			_ = rawConn.SetReadDeadline(time.Unix(1, 0))
		})
	}
	defer func() {
		if stopCancel != nil && !stopCancel() {
			<-afterDone
		}
		if ok {
			_ = rawConn.SetReadDeadline(time.Time{})
		}
	}()

	for {
		var hdr [5]byte
		if _, err := io.ReadFull(cw.reader, hdr[:]); err != nil {
			if ctx.Err() != nil {
				cs.fail(ctx.Err())
				return false
			}
			cs.fail(err)
			return false
		}
		kind := hdr[0]
		n := binary.LittleEndian.Uint32(hdr[1:5])
		if n > maxWatchSubFrameBytes {
			cs.fail(fmt.Errorf("%w: watch sub-frame size %d exceeds 64 MiB limit", ErrPayloadTooLarge, n))
			return false
		}
		var payload []byte
		if n > 0 {
			var err error
			payload, err = readBoundedSlice(cw.reader, n)
			if err != nil {
				if ctx.Err() != nil {
					cs.fail(ctx.Err())
					return false
				}
				cs.fail(err)
				return false
			}
		}

		switch kind {
		case watchFrameEvent:
			var ev ChangeEvent
			if err := bson.Unmarshal(payload, &ev); err != nil {
				cs.fail(fmt.Errorf("%w: invalid ChangeEvent BSON: %v", ErrProtocol, err))
				return false
			}
			cs.mu.Lock()
			cs.current = ev
			if ev.ID != "" {
				cs.resumeToken = ev.ID
			}
			cs.term = ev.Term
			cs.lsn = ev.LSN
			cs.mu.Unlock()
			return true

		case watchFrameHeartbeat:
			var hb struct {
				ResumeToken string `bson:"resume_token"`
				Term        uint64 `bson:"term"`
				LSN         uint64 `bson:"lsn"`
			}
			if len(payload) > 0 && bson.Unmarshal(payload, &hb) == nil {
				cs.mu.Lock()
				if hb.ResumeToken != "" {
					cs.resumeToken = hb.ResumeToken
				}
				if hb.Term > 0 {
					cs.term = hb.Term
				}
				cs.lsn = hb.LSN
				cs.mu.Unlock()
			}
			continue

		case watchFrameEnd:
			var wireErr struct {
				Code      string         `bson:"code"`
				Message   string         `bson:"message"`
				Retryable bool           `bson:"retryable"`
				Details   map[string]any `bson:"details"`
			}
			_ = bson.Unmarshal(payload, &wireErr)
			if wireErr.Details != nil {
				if rt, ok := wireErr.Details["resume_token"].(string); ok && rt != "" {
					cs.mu.Lock()
					cs.resumeToken = rt
					cs.mu.Unlock()
				}
			}
			if wireErr.Code == "WATCH_AWAIT_COMPLETED" {
				_ = cs.Close()
				return false
			}
			se := &ServerError{
				StatusCode: StatusError,
				Status:     "ERROR",
				Code:       wireErr.Code,
				Message:    wireErr.Message,
				Retryable:  wireErr.Retryable,
				Details:    wireErr.Details,
			}
			cs.fail(se)
			return false

		default:
			cs.fail(fmt.Errorf("%w: unknown watch sub-frame kind %d", ErrProtocol, kind))
			return false
		}
	}
}

func (cs *ChangeStream) fail(err error) {
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	cs.mu.Lock()
	if cs.closed && cs.cw == nil {
		cs.mu.Unlock()
		return
	}
	if cs.err == nil && !cs.closed {
		cs.err = err
	}
	cs.closed = true
	stopBase := cs.stopBase
	cs.stopBase = nil
	cw := cs.cw
	cs.cw = nil
	cs.mu.Unlock()

	if stopBase != nil {
		stopBase()
	}
	if cw != nil {
		_ = cw.closeConn()
	}
}

// Close terminates the Change Stream and closes its dedicated TLS socket.
func (cs *ChangeStream) Close() error {
	cs.mu.Lock()
	if cs.closed && cs.cw == nil {
		cs.mu.Unlock()
		return nil
	}
	cs.closed = true
	stopBase := cs.stopBase
	cs.stopBase = nil
	cw := cs.cw
	cs.cw = nil
	cs.mu.Unlock()

	if stopBase != nil {
		stopBase()
	}
	if cw != nil {
		return cw.closeConn()
	}
	return nil
}
