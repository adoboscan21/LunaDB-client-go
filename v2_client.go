package client

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

// ServerInfo returns a copy of the Protocol v2 ServerInfo negotiated via CmdHello (nil on v1 servers).
func (c *Client) ServerInfo() *ServerInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.serverInfo == nil {
		return nil
	}
	cp := *c.serverInfo
	cp.Capabilities = append([]string(nil), c.serverInfo.Capabilities...)
	return &cp
}

// CollectionIndexCreateEx creates an industrial v2 index (UNIQUE, composite ASC/DESC, covering, multikey, partial, TTL).
func (c *Client) CollectionIndexCreateEx(collectionName string, spec IndexSpec) (*CommandResponse, error) {
	return c.CollectionIndexCreateExContext(context.Background(), collectionName, spec)
}

func (c *Client) CollectionIndexCreateExContext(ctx context.Context, collectionName string, spec IndexSpec) (*CommandResponse, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	if len(spec.Fields) == 0 {
		return nil, fmt.Errorf("index spec requires at least one field")
	}
	specBytes, err := bson.Marshal(spec)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal IndexSpec: %w", err)
	}
	return c.executeBuiltFrame(ctx, cmdIndexCreateEx, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(specBytes)
	})
}

// CollectionSchemaSet sets or clears (when schema == nil) optional BSON schema validation on a collection.
func (c *Client) CollectionSchemaSet(collectionName string, schema *CollectionSchema) (*CommandResponse, error) {
	return c.CollectionSchemaSetContext(context.Background(), collectionName, schema)
}

func (c *Client) CollectionSchemaSetContext(ctx context.Context, collectionName string, schema *CollectionSchema) (*CommandResponse, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	var schemaBytes []byte
	if schema != nil {
		var err error
		schemaBytes, err = bson.Marshal(schema)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal CollectionSchema: %w", err)
		}
	}
	return c.executeBuiltFrame(ctx, cmdCollectionSchemaSet, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(schemaBytes)
	})
}

// CollectionSchemaGet retrieves the configured BSON schema for a collection (returns nil, nil if not configured).
func (c *Client) CollectionSchemaGet(collectionName string) (*CollectionSchema, error) {
	return c.CollectionSchemaGetContext(context.Background(), collectionName)
}

func (c *Client) CollectionSchemaGetContext(ctx context.Context, collectionName string) (*CollectionSchema, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	resp, err := c.executeBuiltFrame(ctx, cmdCollectionSchemaGet, func(fb *frameBuilder) error {
		return fb.writeString(collectionName)
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == StatusNotFound {
		return nil, nil
	}
	if !resp.OK() {
		return nil, resp.Err()
	}
	var schema CollectionSchema
	if err := resp.BSON(&schema); err != nil {
		return nil, err
	}
	return &schema, nil
}

// CollectionAnalyze computes and persists optimizer statistics (_stats) for a collection.
func (c *Client) CollectionAnalyze(collectionName string) (*AnalyzeResult, error) {
	return c.CollectionAnalyzeContext(context.Background(), collectionName)
}

func (c *Client) CollectionAnalyzeContext(ctx context.Context, collectionName string) (*AnalyzeResult, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	resp, err := c.executeBuiltFrame(ctx, cmdAnalyze, func(fb *frameBuilder) error {
		return fb.writeString(collectionName)
	})
	if err != nil {
		return nil, err
	}
	if !resp.OK() {
		return nil, resp.Err()
	}
	var out AnalyzeResult
	if err := resp.BSON(&out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Compact triggers Pebble LSM compaction on a specific collection or the full database when collectionName == "" (root only).
func (c *Client) Compact(collectionName string) (*CommandResponse, error) {
	return c.CompactContext(context.Background(), collectionName)
}

func (c *Client) CompactContext(ctx context.Context, collectionName string) (*CommandResponse, error) {
	return c.executeBuiltFrame(ctx, cmdCompact, func(fb *frameBuilder) error {
		return fb.writeString(collectionName)
	})
}

// IssueAuthToken requests a signed HMAC-SHA256 session token bound to the authenticated user and globalAuthGeneration.
func (c *Client) IssueAuthToken(ttlSeconds uint32) (*TokenResult, error) {
	return c.IssueAuthTokenContext(context.Background(), ttlSeconds)
}

func (c *Client) IssueAuthTokenContext(ctx context.Context, ttlSeconds uint32) (*TokenResult, error) {
	resp, err := c.executeBuiltFrame(ctx, cmdTokenIssue, func(fb *frameBuilder) error {
		return fb.writeUint32(ttlSeconds)
	})
	if err != nil {
		return nil, err
	}
	if !resp.OK() {
		return nil, resp.Err()
	}
	var res TokenResult
	if err := resp.BSON(&res); err != nil {
		return nil, err
	}
	return &res, nil
}

// BeginEx starts an MVCC Snapshot Isolation transaction with explicit TxOptions.
func (c *Client) BeginEx(opts TxOptions) (*Tx, error) {
	return c.BeginExContext(context.Background(), opts)
}

func (c *Client) BeginExContext(ctx context.Context, opts TxOptions) (*Tx, error) {
	optsBytes, err := bson.Marshal(opts)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal TxOptions: %w", err)
	}
	fb, err := acquireFrameBuilder(cmdBeginEx, func(fb *frameBuilder) error {
		return fb.writeBytes(optsBytes)
	})
	if err != nil {
		return nil, err
	}
	defer releaseFrameBuilder(fb)

	cw, reusedIdle, err := c.acquireConnWithState(ctx)
	if err != nil {
		return nil, err
	}
	resp, rtErr := c.roundTrip(ctx, cw, fb.buf.Bytes())
	if rtErr != nil {
		failedAt := cw.lastUsedNano.Load()
		c.releaseConn(cw, false)
		if reusedIdle && isRetryableDeadSocketErr(ctx, rtErr) {
			c.evictIdleUpTo(failedAt)
			cw2, _, err2 := c.acquireConnWithState(ctx)
			if err2 != nil {
				return nil, fmt.Errorf("failed to begin transaction: %w", err2)
			}
			cw = cw2
			resp, rtErr = c.roundTrip(ctx, cw, fb.buf.Bytes())
			if rtErr != nil {
				c.releaseConn(cw, false)
				return nil, fmt.Errorf("failed to begin transaction: %w", rtErr)
			}
		} else {
			return nil, fmt.Errorf("failed to begin transaction: %w", rtErr)
		}
	}
	if !resp.OK() {
		healthy := !serverWillCloseConnection(resp)
		if !healthy && resp.StatusCode == StatusUnauthorized {
			c.markUnauthenticated()
		}
		evictPool := responseRequiresPoolEviction(resp)
		c.releaseConn(cw, healthy)
		if evictPool {
			c.evictIdleUpTo(time.Now().UnixNano())
		}
		return nil, fmt.Errorf("failed to begin transaction: %w", resp.Err())
	}
	return &Tx{
		client: c,
		cw:     cw,
		id:     string(resp.RawData),
		closed: false,
	}, nil
}

// RunInTx executes fn inside an MVCC Snapshot Isolation transaction with automatic commit, rollback on error,
// and idempotent retry with exponential jittered backoff on ErrMVCCConflict.
func (c *Client) RunInTx(ctx context.Context, fn func(tx *Tx) error, opts ...RunInTxOptions) error {
	var cfg RunInTxOptions
	if len(opts) > 0 {
		cfg = opts[0]
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 5
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 10 * time.Millisecond
	}

	var lastErr error
	for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var tx *Tx
		var err error
		if cfg.ReadOnly || cfg.TimeoutMs > 0 || cfg.MaxWriteBytes > 0 {
			tx, err = c.BeginExContext(ctx, cfg.TxOptions)
		} else {
			tx, err = c.BeginContext(ctx)
		}
		if err != nil {
			return err
		}

		fnErr := fn(tx)
		if fnErr != nil {
			_, _ = tx.RollbackContext(ctx)
			if errors.Is(fnErr, ErrMVCCConflict) && attempt < cfg.MaxRetries {
				lastErr = fnErr
				if sleepErr := sleepBackoff(ctx, cfg.BaseBackoff, attempt); sleepErr != nil {
					return sleepErr
				}
				continue
			}
			return fnErr
		}

		commitResp, commitErr := tx.CommitContext(ctx)
		if commitErr == nil && commitResp != nil && !commitResp.OK() {
			commitErr = commitResp.Err()
		}
		if commitErr == nil {
			return nil
		}
		if errors.Is(commitErr, ErrMVCCConflict) && attempt < cfg.MaxRetries {
			lastErr = commitErr
			if sleepErr := sleepBackoff(ctx, cfg.BaseBackoff, attempt); sleepErr != nil {
				return sleepErr
			}
			continue
		}
		return commitErr
	}
	return lastErr
}

func sleepBackoff(ctx context.Context, base time.Duration, attempt int) error {
	delay := base << min(attempt, 6)
	jitter := time.Duration(rand.Int64N(int64(delay/2 + 1)))
	timer := time.NewTimer(delay + jitter)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
