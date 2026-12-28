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

func unwrapSetResponse(resp *CommandResponse) {
	if resp == nil || !resp.OK() || len(resp.RawData) == 0 {
		return
	}
	if lsn := resp.CommitLSN(); lsn > 0 {
		resp.commitLSN = lsn
	}
	var env struct {
		Document bson.Raw `bson:"document"`
	}
	if err := bson.Unmarshal(resp.RawData, &env); err == nil && len(env.Document) > 0 {
		cp := make([]byte, len(env.Document))
		copy(cp, env.Document)
		resp.RawData = cp
	}
}

func normalizePatchToMutateUpdate(patchValue any) (any, error) {
	if patchValue == nil {
		return nil, fmt.Errorf("patch value cannot be nil")
	}
	raw, err := bson.Marshal(patchValue)
	if err != nil {
		return nil, fmt.Errorf("bson marshal error: %w", err)
	}
	elems, err := bson.Raw(raw).Elements()
	if err != nil {
		return nil, fmt.Errorf("invalid bson patch payload: %w", err)
	}
	for _, el := range elems {
		k := el.Key()
		if len(k) > 0 && k[0] == '$' {
			return patchValue, nil
		}
	}
	filtered := make(bson.D, 0, len(elems))
	for _, el := range elems {
		k := el.Key()
		if k == "_id" || k == "created_at" || k == "updated_at" {
			continue
		}
		filtered = append(filtered, bson.E{Key: k, Value: el.Value()})
	}
	return bson.D{{Key: "$set", Value: filtered}}, nil
}

func unwrapUpdateMutateResponse(resp *CommandResponse) *CommandResponse {
	if resp == nil || !resp.OK() || len(resp.RawData) == 0 {
		return resp
	}
	var wire struct {
		Matched   bool     `bson:"matched"`
		CommitLSN int64    `bson:"commit_lsn"`
		Document  bson.Raw `bson:"document"`
	}
	if err := bson.Unmarshal(resp.RawData, &wire); err != nil {
		return resp
	}
	if wire.CommitLSN > 0 {
		resp.commitLSN = uint64(wire.CommitLSN)
	}
	if !wire.Matched {
		resp.StatusCode = StatusNotFound
		resp.Status = getStatusString(StatusNotFound)
		resp.Message = "NOT FOUND"
		resp.RawData = nil
		return resp
	}
	if len(wire.Document) > 0 {
		cp := make([]byte, len(wire.Document))
		copy(cp, wire.Document)
		resp.RawData = cp
	} else {
		resp.RawData = nil
	}
	return resp
}

func encodeMutateRequestBSON(update any, opts ...MutateOptions) ([]byte, error) {
	if update == nil {
		return nil, fmt.Errorf("mutate update payload cannot be nil")
	}
	var opt MutateOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	updBytes, err := bson.Marshal(update)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal mutate update: %w", err)
	}
	doc := bson.D{
		{Key: "update", Value: bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: updBytes}},
	}
	if len(opt.Condition) > 0 {
		doc = append(doc, bson.E{Key: "condition", Value: opt.Condition})
	}
	if opt.Upsert {
		doc = append(doc, bson.E{Key: "upsert", Value: true})
	}
	if opt.ReturnDocument != "" {
		doc = append(doc, bson.E{Key: "return_document", Value: opt.ReturnDocument})
	}
	return bson.Marshal(doc)
}

func decodeMutateWireResponse(resp *CommandResponse) (*MutateResult, error) {
	if resp == nil {
		return nil, ErrProtocol
	}
	if !resp.OK() {
		return nil, resp.Err()
	}
	var wire struct {
		Matched   bool     `bson:"matched"`
		Modified  bool     `bson:"modified"`
		Upserted  bool     `bson:"upserted"`
		Exists    bool     `bson:"exists"`
		Key       string   `bson:"key"`
		CommitLSN int64    `bson:"commit_lsn"`
		Document  bson.Raw `bson:"document"`
	}
	if len(resp.RawData) > 0 {
		if err := bson.Unmarshal(resp.RawData, &wire); err != nil {
			return nil, err
		}
	}
	lsn := resp.CommitLSN()
	if lsn == 0 && wire.CommitLSN > 0 {
		lsn = uint64(wire.CommitLSN)
	}
	var rawDoc []byte
	if len(wire.Document) > 0 {
		rawDoc = append([]byte(nil), wire.Document...)
	}
	return &MutateResult{
		Matched:     wire.Matched,
		Modified:    wire.Modified,
		Upserted:    wire.Upserted,
		Exists:      wire.Exists,
		Key:         wire.Key,
		CommitLSN:   lsn,
		RawDocument: rawDoc,
		Response:    resp,
	}, nil
}

// CollectionItemMutate executes an atomic single-RTT conditional in-place update or upsert (CmdCollectionItemMutate = 38).
func (c *Client) CollectionItemMutate(collectionName, key string, update any, opts ...MutateOptions) (*MutateResult, error) {
	return c.CollectionItemMutateContext(context.Background(), collectionName, key, update, opts...)
}

func (c *Client) CollectionItemMutateContext(ctx context.Context, collectionName, key string, update any, opts ...MutateOptions) (*MutateResult, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	reqBytes, err := encodeMutateRequestBSON(update, opts...)
	if err != nil {
		return nil, err
	}
	resp, err := c.executeBuiltFrame(ctx, cmdCollectionItemMutate, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		if err := fb.writeString(key); err != nil {
			return err
		}
		return fb.writeBytes(reqBytes)
	})
	if err != nil {
		return nil, err
	}
	return decodeMutateWireResponse(resp)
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
		tx, err = c.BeginExContext(ctx, cfg.TxOptions)
		if err != nil {
			return err
		}

		var fnErr error
		fnReturned := false
		func() {
			defer func() {
				if !fnReturned {
					rbCtx, rbCancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer rbCancel()
					_, _ = tx.RollbackContext(rbCtx)
				}
			}()
			fnErr = fn(tx)
			fnReturned = true
		}()
		if fnErr != nil {
			rbCtx := ctx
			var rbCancel context.CancelFunc
			if ctx.Err() != nil {
				rbCtx, rbCancel = context.WithTimeout(context.Background(), 2*time.Second)
			}
			_, _ = tx.RollbackContext(rbCtx)
			if rbCancel != nil {
				rbCancel()
			}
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

// RollupCreate creates a synchronous ACID incremental rollup (CmdRollupCreate = 41).
func (c *Client) RollupCreate(collectionName string, spec RollupSpec) (*RollupSpec, error) {
	return c.RollupCreateContext(context.Background(), collectionName, spec)
}

func (c *Client) RollupCreateContext(ctx context.Context, collectionName string, spec RollupSpec) (*RollupSpec, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	specBytes, err := bson.Marshal(spec)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal RollupSpec: %w", err)
	}
	resp, err := c.executeBuiltFrame(ctx, cmdRollupCreate, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(specBytes)
	})
	if err != nil {
		return nil, err
	}
	if !resp.OK() {
		return nil, resp.Err()
	}
	var created RollupSpec
	if len(resp.RawData) > 0 {
		if err := bson.Unmarshal(resp.RawData, &created); err != nil {
			return nil, fmt.Errorf("failed to unmarshal RollupSpec response: %w", err)
		}
	}
	return &created, nil
}

// RollupList lists all rollups defined on a collection (CmdRollupList = 42).
func (c *Client) RollupList(collectionName string) ([]RollupSpec, error) {
	return c.RollupListContext(context.Background(), collectionName)
}

func (c *Client) RollupListContext(ctx context.Context, collectionName string) ([]RollupSpec, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	resp, err := c.executeBuiltFrame(ctx, cmdRollupList, func(fb *frameBuilder) error {
		return fb.writeString(collectionName)
	})
	if err != nil {
		return nil, err
	}
	if !resp.OK() {
		return nil, resp.Err()
	}
	var env struct {
		Rollups []RollupSpec `bson:"rollups"`
	}
	if len(resp.RawData) > 0 {
		if err := bson.Unmarshal(resp.RawData, &env); err != nil {
			return nil, fmt.Errorf("failed to unmarshal rollup list: %w", err)
		}
	}
	if env.Rollups == nil {
		return []RollupSpec{}, nil
	}
	return env.Rollups, nil
}

// RollupDelete deletes a rollup and any owned MIN/MAX support indexes (CmdRollupDelete = 43).
func (c *Client) RollupDelete(collectionName, rollupName string) (*CommandResponse, error) {
	return c.RollupDeleteContext(context.Background(), collectionName, rollupName)
}

func (c *Client) RollupDeleteContext(ctx context.Context, collectionName, rollupName string) (*CommandResponse, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	if rollupName == "" {
		return nil, fmt.Errorf("rollup name cannot be empty")
	}
	return c.executeBuiltFrame(ctx, cmdRollupDelete, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeString(rollupName)
	})
}

// RollupQuery queries a materialized rollup (CmdRollupQuery = 44).
func (c *Client) RollupQuery(collectionName, rollupName string, req RollupQueryRequest) ([]map[string]any, error) {
	return c.RollupQueryContext(context.Background(), collectionName, rollupName, req)
}

func (c *Client) RollupQueryContext(ctx context.Context, collectionName, rollupName string, req RollupQueryRequest) ([]map[string]any, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	if rollupName == "" {
		return nil, fmt.Errorf("rollup name cannot be empty")
	}
	if req.ReadPreference == "" && c != nil && c.readPreference != "" && c.readPreference != ReadPrimary {
		req.ReadPreference = c.readPreference
	}
	if req.ReadPreference == ReadSecondaryPreferred && req.MinLSN == 0 && c != nil {
		if lsn := c.SessionLSN(); lsn > 0 {
			req.MinLSN = lsn
		}
	}
	qBytes, err := bson.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal RollupQueryRequest: %w", err)
	}
	resp, err := c.executeBuiltFrame(ctx, cmdRollupQuery, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		if err := fb.writeString(rollupName); err != nil {
			return err
		}
		return fb.writeBytes(qBytes)
	})
	if err != nil {
		return nil, err
	}
	if !resp.OK() {
		return nil, resp.Err()
	}
	var env struct {
		Results []map[string]any `bson:"results"`
	}
	if len(resp.RawData) > 0 {
		if err := bson.Unmarshal(resp.RawData, &env); err != nil {
			return nil, fmt.Errorf("failed to unmarshal rollup query results: %w", err)
		}
	}
	if env.Results == nil {
		return []map[string]any{}, nil
	}
	return env.Results, nil
}
