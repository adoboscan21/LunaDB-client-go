package client

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

// Tx represents an active multi-statement ACID transaction pinned to a single server connection.
// All methods on Tx are safe for concurrent use; operations are serialized on the pinned connection.
type Tx struct {
	mu     sync.Mutex
	client *Client
	cw     *connWrapper
	id     string
	closed bool
}

// ID returns the server-assigned transaction identifier.
func (t *Tx) ID() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.id
}

// Begin starts a new ACID transaction using context.Background().
func (c *Client) Begin() (*Tx, error) {
	return c.BeginContext(context.Background())
}

// BeginContext starts a new ACID transaction on a dedicated connection from the pool via cmdBeginEx (opcode 32).
func (c *Client) BeginContext(ctx context.Context) (*Tx, error) {
	return c.BeginExContext(ctx, TxOptions{})
}

func (t *Tx) executeBuiltFrame(ctx context.Context, cmd byte, fn func(fb *frameBuilder) error) (*CommandResponse, error) {
	fb, err := acquireFrameBuilder(cmd, fn)
	if err != nil {
		return nil, err
	}
	defer releaseFrameBuilder(fb)
	return t.executeFrame(ctx, fb.buf.Bytes())
}

// executeFrame sends a command inside the active transaction.
//
// Strict error symmetry with LunaDB server:
//   - Transport/framing error or server-closing status (StatusBadCommand / Session invalidated):
//     marks Tx closed, closes the socket (server rolls back on disconnect), and releases the slot once.
//   - Logical server error (StatusNotFound, StatusError, StatusBadRequest, RBAC StatusUnauthorized):
//     keeps Tx open and connection alive so the caller can explicitly invoke Rollback().
func (t *Tx) executeFrame(ctx context.Context, frame []byte) (*CommandResponse, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed || t.cw == nil {
		return nil, ErrTxClosed
	}

	resp, err := t.client.roundTrip(ctx, t.cw, frame)
	if err != nil {
		cw := t.cw
		t.cw = nil
		t.closed = true
		t.client.releaseConn(cw, false)
		return nil, err
	}

	if serverWillCloseConnection(resp) {
		if resp.StatusCode == StatusUnauthorized {
			t.client.markUnauthenticated()
		}
		evictPool := responseRequiresPoolEviction(resp)
		cw := t.cw
		t.cw = nil
		t.closed = true
		t.client.releaseConn(cw, false)
		if evictPool {
			t.client.evictIdleUpTo(time.Now().UnixNano())
		}
		return resp, nil
	}

	return resp, nil
}

// Commit commits the transaction via the server's 2PC coordinator WAL and returns the connection to the pool.
func (t *Tx) Commit() (*CommandResponse, error) {
	return t.CommitContext(context.Background())
}

// CommitContext commits the transaction respecting ctx and returns the connection to the pool.
func (t *Tx) CommitContext(ctx context.Context) (*CommandResponse, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed || t.cw == nil {
		return nil, ErrTxClosed
	}
	cw := t.cw
	t.cw = nil
	t.closed = true

	var commitFrame = [1]byte{cmdCommit}
	resp, rtErr := t.client.roundTrip(ctx, cw, commitFrame[:])
	if rtErr != nil {
		t.client.releaseConn(cw, false)
		return nil, rtErr
	}

	// Server clears CurrentTransactionID inside HandleCommit, EXCEPT when rejected earlier in the dispatcher
	// (such as ERR_RATE_LIMITED) where the transaction remains open on the socket. Destroy the socket in that case.
	rateLimitedBeforeCommit := resp != nil && !resp.OK() && errors.Is(resp.Err(), ErrRateLimited)
	healthy := !serverWillCloseConnection(resp) && !rateLimitedBeforeCommit
	if serverWillCloseConnection(resp) && resp != nil && resp.StatusCode == StatusUnauthorized {
		t.client.markUnauthenticated()
	}
	evictPool := responseRequiresPoolEviction(resp)
	t.client.releaseConn(cw, healthy)
	if resp != nil && resp.OK() {
		if lsn := resp.CommitLSN(); lsn > 0 {
			t.client.ObserveLSN(lsn)
		}
	}
	if evictPool {
		t.client.evictIdleUpTo(time.Now().UnixNano())
	}
	return resp, nil
}

// Rollback aborts the transaction and returns the connection to the pool.
// Calling Rollback on an already-closed transaction is a safe no-op returning (nil, nil).
func (t *Tx) Rollback() (*CommandResponse, error) {
	return t.RollbackContext(context.Background())
}

// RollbackContext aborts the transaction respecting ctx and returns the connection to the pool.
func (t *Tx) RollbackContext(ctx context.Context) (*CommandResponse, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed || t.cw == nil {
		return nil, nil
	}
	cw := t.cw
	t.cw = nil
	t.closed = true

	var rollbackFrame = [1]byte{cmdRollback}
	resp, rtErr := t.client.roundTrip(ctx, cw, rollbackFrame[:])
	if rtErr != nil {
		t.client.releaseConn(cw, false)
		return nil, rtErr
	}

	// Defense in depth: if ROLLBACK returns ANY non-OK server status (e.g. ERR_RATE_LIMITED), the server may still
	// hold an active transaction on this connection. Destroy it immediately instead of returning a poisoned socket to the pool.
	healthy := resp != nil && resp.OK() && !serverWillCloseConnection(resp)
	if serverWillCloseConnection(resp) && resp != nil && resp.StatusCode == StatusUnauthorized {
		t.client.markUnauthenticated()
	}
	evictPool := responseRequiresPoolEviction(resp)
	t.client.releaseConn(cw, healthy)
	if resp != nil && resp.OK() {
		if lsn := resp.CommitLSN(); lsn > 0 {
			t.client.ObserveLSN(lsn)
		}
	}
	if evictPool {
		t.client.evictIdleUpTo(time.Now().UnixNano())
	}
	return resp, nil
}

// CollectionItemGet retrieves an item within the transaction observing uncommitted writes (Read-Your-Own-Writes).
func (t *Tx) CollectionItemGet(collectionName, key string) (*GetResult, error) {
	return t.CollectionItemGetContext(context.Background(), collectionName, key)
}

// CollectionItemGetContext retrieves an item within the transaction (Read-Your-Own-Writes) respecting ctx.
func (t *Tx) CollectionItemGetContext(ctx context.Context, collectionName, key string) (*GetResult, error) {
	resp, err := t.executeBuiltFrame(ctx, cmdCollectionItemGet, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeString(key)
	})
	if err != nil {
		return nil, err
	}
	return &GetResult{CommandResponse: resp}, nil
}

// CollectionItemGetMany batch-fetches multiple items within the transaction (Read-Your-Own-Writes).
func (t *Tx) CollectionItemGetMany(collectionName string, keys []string) (*MGetResult, error) {
	return t.CollectionItemGetManyContext(context.Background(), collectionName, keys)
}

// CollectionItemGetManyContext batch-fetches multiple items within the transaction respecting ctx.
func (t *Tx) CollectionItemGetManyContext(ctx context.Context, collectionName string, keys []string) (*MGetResult, error) {
	resp, err := t.executeBuiltFrame(ctx, cmdCollectionItemGetMany, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeMGetKeysSlice(keys)
	})
	if err != nil {
		return nil, err
	}
	return decodeMGetResponse(resp)
}

// CollectionItemSet queues an insert inside the transaction.
func (t *Tx) CollectionItemSet(collectionName, key string, value any) (*CommandResponse, error) {
	return t.CollectionItemSetContext(context.Background(), collectionName, key, value)
}

// CollectionItemSetContext queues an insert inside the transaction respecting ctx.
func (t *Tx) CollectionItemSetContext(ctx context.Context, collectionName, key string, value any) (*CommandResponse, error) {
	valueBytes, err := bson.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("bson marshal error: %w", err)
	}
	resp, err := t.executeBuiltFrame(ctx, cmdCollectionItemSet, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		if err := fb.writeString(key); err != nil {
			return err
		}
		return fb.writeBytes(valueBytes)
	})
	if err != nil {
		return nil, err
	}
	unwrapSetResponse(resp)
	return resp, nil
}

// CollectionItemSetMany queues a batch insert inside the transaction.
func (t *Tx) CollectionItemSetMany(collectionName string, items []any) (*CommandResponse, error) {
	return t.CollectionItemSetManyContext(context.Background(), collectionName, items)
}

// CollectionItemSetManyContext queues a batch insert inside the transaction respecting ctx.
func (t *Tx) CollectionItemSetManyContext(ctx context.Context, collectionName string, items []any) (*CommandResponse, error) {
	itemsBytes, err := bson.Marshal(bson.M{"array": items})
	if err != nil {
		return nil, fmt.Errorf("bson marshal error: %w", err)
	}
	return t.executeBuiltFrame(ctx, cmdCollectionItemSetMany, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(itemsBytes)
	})
}

// CollectionItemUpdate queues a partial document patch inside the transaction.
func (t *Tx) CollectionItemUpdate(collectionName, key string, patchValue any) (*CommandResponse, error) {
	return t.CollectionItemUpdateContext(context.Background(), collectionName, key, patchValue)
}

// CollectionItemUpdateContext queues a partial document patch inside the transaction via cmdCollectionItemMutate (opcode 38).
func (t *Tx) CollectionItemUpdateContext(ctx context.Context, collectionName, key string, patchValue any) (*CommandResponse, error) {
	upd, err := normalizePatchToMutateUpdate(patchValue)
	if err != nil {
		return nil, err
	}
	reqBytes, err := encodeMutateRequestBSON(upd, MutateOptions{ReturnDocument: "after"})
	if err != nil {
		return nil, err
	}
	resp, err := t.executeBuiltFrame(ctx, cmdCollectionItemMutate, func(fb *frameBuilder) error {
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
	return unwrapUpdateMutateResponse(resp), nil
}

// CollectionItemUpdateMany queues multiple partial patches inside the transaction.
func (t *Tx) CollectionItemUpdateMany(collectionName string, items []any) (*CommandResponse, error) {
	return t.CollectionItemUpdateManyContext(context.Background(), collectionName, items)
}

// CollectionItemUpdateManyContext queues multiple partial patches inside the transaction respecting ctx.
func (t *Tx) CollectionItemUpdateManyContext(ctx context.Context, collectionName string, items []any) (*CommandResponse, error) {
	itemsBytes, err := bson.Marshal(bson.M{"array": items})
	if err != nil {
		return nil, fmt.Errorf("bson marshal error: %w", err)
	}
	return t.executeBuiltFrame(ctx, cmdCollectionItemUpdateMany, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(itemsBytes)
	})
}

// CollectionItemDelete queues an item deletion inside the transaction.
func (t *Tx) CollectionItemDelete(collectionName, key string) (*CommandResponse, error) {
	return t.CollectionItemDeleteContext(context.Background(), collectionName, key)
}

// CollectionItemDeleteContext queues an item deletion inside the transaction respecting ctx.
func (t *Tx) CollectionItemDeleteContext(ctx context.Context, collectionName, key string) (*CommandResponse, error) {
	return t.executeBuiltFrame(ctx, cmdCollectionItemDelete, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeString(key)
	})
}

// CollectionItemDeleteMany queues multiple item deletions inside the transaction.
func (t *Tx) CollectionItemDeleteMany(collectionName string, keys []string) (*CommandResponse, error) {
	return t.CollectionItemDeleteManyContext(context.Background(), collectionName, keys)
}

// CollectionItemDeleteManyContext queues multiple item deletions inside the transaction respecting ctx.
func (t *Tx) CollectionItemDeleteManyContext(ctx context.Context, collectionName string, keys []string) (*CommandResponse, error) {
	return t.executeBuiltFrame(ctx, cmdCollectionItemDeleteMany, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeKeysSlice(keys)
	})
}

// CollectionQuery executes a structured query inside the transaction (Read-Your-Own-Writes).
func (t *Tx) CollectionQuery(collectionName string, query Query) (*CommandResponse, error) {
	return t.CollectionQueryContext(context.Background(), collectionName, query)
}

// CollectionQueryContext executes a structured query inside the transaction respecting ctx.
func (t *Tx) CollectionQueryContext(ctx context.Context, collectionName string, query Query) (*CommandResponse, error) {
	queryBytes, err := bson.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("bson marshal query error: %w", err)
	}
	return t.executeBuiltFrame(ctx, cmdCollectionQuery, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(queryBytes)
	})
}

// CollectionUpdateWhere queues conditional updates matching query inside the transaction.
func (t *Tx) CollectionUpdateWhere(collectionName string, query Query, patch any) (*CommandResponse, error) {
	return t.CollectionUpdateWhereContext(context.Background(), collectionName, query, patch)
}

// CollectionUpdateWhereContext queues conditional updates inside the transaction respecting ctx.
func (t *Tx) CollectionUpdateWhereContext(ctx context.Context, collectionName string, query Query, patch any) (*CommandResponse, error) {
	queryBytes, err := bson.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("bson marshal query error: %w", err)
	}
	patchBytes, err := bson.Marshal(patch)
	if err != nil {
		return nil, fmt.Errorf("bson marshal patch error: %w", err)
	}
	return t.executeBuiltFrame(ctx, cmdCollectionUpdateWhere, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		if err := fb.writeBytes(queryBytes); err != nil {
			return err
		}
		return fb.writeBytes(patchBytes)
	})
}

// CollectionDeleteWhere queues conditional deletions matching query inside the transaction.
func (t *Tx) CollectionDeleteWhere(collectionName string, query Query) (*CommandResponse, error) {
	return t.CollectionDeleteWhereContext(context.Background(), collectionName, query)
}

// CollectionDeleteWhereContext queues conditional deletions inside the transaction respecting ctx.
func (t *Tx) CollectionDeleteWhereContext(ctx context.Context, collectionName string, query Query) (*CommandResponse, error) {
	queryBytes, err := bson.Marshal(query)
	if err != nil {
		return nil, fmt.Errorf("bson marshal query error: %w", err)
	}
	return t.executeBuiltFrame(ctx, cmdCollectionDeleteWhere, func(fb *frameBuilder) error {
		if err := fb.writeString(collectionName); err != nil {
			return err
		}
		return fb.writeBytes(queryBytes)
	})
}

// CollectionItemMutate executes an atomic conditional in-place update or upsert within the active transaction (Read-Your-Own-Writes).
func (t *Tx) CollectionItemMutate(collectionName, key string, update any, opts ...MutateOptions) (*MutateResult, error) {
	return t.CollectionItemMutateContext(context.Background(), collectionName, key, update, opts...)
}

// CollectionItemMutateContext executes an atomic conditional in-place update or upsert within the transaction respecting ctx.
func (t *Tx) CollectionItemMutateContext(ctx context.Context, collectionName, key string, update any, opts ...MutateOptions) (*MutateResult, error) {
	if collectionName == "" {
		return nil, fmt.Errorf("collection name cannot be empty")
	}
	reqBytes, err := encodeMutateRequestBSON(update, opts...)
	if err != nil {
		return nil, err
	}
	resp, err := t.executeBuiltFrame(ctx, cmdCollectionItemMutate, func(fb *frameBuilder) error {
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
