# LunaDB Go Client SDK

The official Go client library for **LunaDB** (`package client`, module `github.com/adoboscan21/lunadb-client-go`). It provides a thread-safe, context-aware, connection-pooled, TLS 1.2+-hardened SDK implementing **100% parity with all 27 LunaDB binary protocol commands**, single-shard 1PC / multi-shard 2PC ACID transactions with Read-Your-Own-Writes, 1-to-N `lookups`, `EXPLAIN`, and native BSON fidelity (`int64 > 2^53`, `primitive.DateTime`, `bson.M`, and typed Go structs).

---

## Table of Contents

1. [Installation & Requirements](#1-installation--requirements)
2. [Connection, TLS, Login & Connection Pool](#2-connection-tls-login--connection-pool)
3. [Complete Reference (All 27 Commands)](#3-complete-reference-all-27-commands)
   - [Collections & Secondary Indexes](#collections--secondary-indexes)
   - [Single & Bulk CRUD](#single--bulk-crud)
   - [Query Engine (Filters, Sorting, Aggregations, Lookups & `EXPLAIN`)](#query-engine-filters-sorting-aggregations-lookups--explain)
   - [BSON Types in Go](#bson-types-in-go)
   - [ACID Transactions (`Tx`)](#acid-transactions-tx)
   - [User Administration, Backup & Restore](#user-administration-backup--restore)
4. [`*Context` Variants, Cancellation & Error Handling](#4-context-variants-cancellation--error-handling)
5. [Testing](#5-testing)

---

## 1. Installation & Requirements

- **Go `1.24.4` or higher**
- **Dependency:** `go.mongodb.org/mongo-driver` (BSON serialization/deserialization)

```bash
go get github.com/adoboscan21/lunadb-client-go
```

Import the package (commonly aliased as `lunadb` or used directly as `client`):

```go
import lunadb "github.com/adoboscan21/lunadb-client-go"
```

---

## 2. Connection, TLS, Login & Connection Pool

### `ClientOptions` Reference

| Field | Type | Default | Description |
|---|---|---|---|
| `Host` | `string` | `""` | Server hostname, IPv4 address (`"127.0.0.1"`), or IPv6 literal (`"::1"` — formatted safely via `net.JoinHostPort`). |
| `Port` | `int` | `0` | Server TCP/TLS port (typically `5876`). |
| `Username` | `string` | `""` | Account username (`<= 1024` bytes). |
| `Password` | `string` | `""` | Account password (`<= 72` UTF-8 bytes, matching server `bcrypt` ceiling). Redacted automatically in `ClientOptions.String()` and `Client.String()`. |
| `ServerCertPath` | `string` | `""` | Path to a PEM-encoded CA or server certificate file used to verify the server. |
| `ServerCertPEM` | `[]byte` | `nil` | In-memory PEM-encoded CA/server certificate bytes (useful in containers or embedded configs). |
| `ServerName` | `string` | `""` | Explicit TLS SNI / hostname override for certificate verification. |
| `InsecureSkipVerify` | `bool` | `false` | Disables TLS certificate verification. **Keep `false` in production.** |
| `TLSConfig` | `*tls.Config` | `nil` | Custom base `*tls.Config` (cloned internally; `MinVersion` is always hardened to at least TLS 1.2). |
| `PoolSize` | `int` | `5` | Maximum number of pooled authenticated TLS connections. |
| `DialTimeout` | `time.Duration` | `10s` | Timeout for TCP dial, TLS handshake, and initial `AUTH` handshake per connection. |
| `ReadTimeout` | `time.Duration` | `30s` | Per-command socket read deadline (overridden when a `context.Context` has an earlier deadline). |
| `WriteTimeout` | `time.Duration` | `30s` | Per-command socket write deadline. |
| `AcquireTimeout` | `time.Duration` | `10s` | Maximum wait time to acquire a connection slot when all `PoolSize` slots are busy. |

### End-to-End Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	lunadb "github.com/adoboscan21/lunadb-client-go"
)

func main() {
	client := lunadb.NewClient(lunadb.ClientOptions{
		Host:           "localhost", // Supports IPv4, DNS names, and IPv6 literals like "::1"
		Port:           5876,
		Username:       "admin",
		Password:       "adminpass",
		ServerCertPath: "certificates/server.crt",
		PoolSize:       10,
		DialTimeout:    10 * time.Second,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   30 * time.Second,
		AcquireTimeout: 10 * time.Second,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Connect() is also available using context.Background()
	if err := client.ConnectContext(ctx); err != nil {
		log.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	fmt.Printf("Connected (authenticated=%v): %s\n", client.IsAuthenticated(), client)
}
```

### Pool Design & Idempotency Guarantee

- **Thread-safe:** A single `*Client` is safe to share concurrently across goroutines.
- **Low-latency wire transport:** Underlying TCP sockets explicitly enable `SetNoDelay(true)` (`TCP_NODELAY`) before TLS handshakes, and frame encoding reuses pooled `*bytes.Buffer` builders (`sync.Pool`).
- **Auto-healing without unsafe retries:** Idle pooled connections are reused LIFO. If acquiring an idle connection encounters a stale or dead socket, the pool transparently redials a fresh authenticated connection. **Once bytes of a command are written to a socket, the SDK never retries automatically**, preventing accidental duplicate execution of non-idempotent writes.
- **Clean shutdown:** Calling `client.Close()` cancels in-flight dial/handshake contexts immediately, closes idle sockets, and wakes waiting acquirers with `ErrClientClosed`.

---

## 3. Complete Reference (All 27 Commands)

> **Response Convention in Go:**
> - `CollectionList` and `CollectionIndexList` return `([]string, error)` and convert non-OK server statuses directly into `*ServerError`.
> - `CollectionItemGet` and `Tx.CollectionItemGet` return `(*GetResult, error)`. Check `res.Found()` and decode with `res.Value(&dst)`.
> - All other command methods return `(*CommandResponse, error)`. Network, timeout, context, and framing errors are returned in `err`. Logical server responses (`StatusNotFound`, `StatusError`, `StatusBadRequest`, `StatusUnauthorized`) are returned in `resp` where `!resp.OK()` and `resp.Err()` returns a typed `*ServerError`.

### Collections & Secondary Indexes

```go
// Create a collection (auto-creates the primary _id index)
resp, err := client.CollectionCreate("orders")
if err != nil {
	return err
}
if err := resp.Err(); err != nil {
	return err
}

// List accessible user collections
collections, err := client.CollectionList()
if err != nil {
	return err
}
fmt.Println("Collections:", collections)

// Create on-disk B-Tree secondary indexes (automatically backfilled across shards,
// including auxiliary case-folded _idx_ci_ index for LIKE 'prefix%' queries)
_, _ = client.CollectionIndexCreate("orders", "customer_id")
_, _ = client.CollectionIndexCreate("orders", "amount")
_, _ = client.CollectionIndexCreate("orders", "code")
_, _ = client.CollectionIndexCreate("orders", "meta.tier")

// List indexed fields on a collection
indexes, err := client.CollectionIndexList("orders")
if err != nil {
	return err
}
fmt.Println("Indexes:", indexes)

// Drop a secondary index or drop an entire collection
_, _ = client.CollectionIndexDelete("orders", "meta.tier")
_, _ = client.CollectionDelete("temp_collection")
```

---

### Single & Bulk CRUD

#### `CollectionItemSet` (`MustNotExist` + Auto-UUID)

`CollectionItemSet` inserts a document atomically and fails with `StatusError` if the explicit key already exists. Pass `""` as the key to let LunaDB generate a UUIDv4 automatically. The persisted document (including `_id`, `created_at`, and `updated_at`) is returned in `resp.RawData`.

```go
// Insert with explicit key
resp, err := client.CollectionItemSet("orders", "ord_100", map[string]any{
	"customer_id": "cust_1",
	"code":        "ORD-100",
	"amount":      249.95,
	"status":      "pending",
	"meta":        map[string]any{"tier": "gold", "region": "EU"},
})
if err != nil || !resp.OK() {
	log.Fatalf("set failed: err=%v server=%v", err, resp.Err())
}

// Insert with auto-generated UUID key
autoResp, err := client.CollectionItemSet("orders", "", map[string]any{
	"customer_id": "cust_1",
	"code":        "ORD-AUTO",
	"amount":      50.0,
	"status":      "paid",
})
if err == nil && autoResp.OK() {
	var created map[string]any
	_ = autoResp.BSON(&created)
	fmt.Println("Generated _id:", created["_id"])
}
```

#### `CollectionItemGet` (`GetResult.Found()` & `GetResult.Value`)

```go
res, err := client.CollectionItemGet("orders", "ord_100")
if err != nil {
	return err
}
if !res.Found() {
	fmt.Println("Document not found:", res.Message)
} else {
	var doc map[string]any
	if err := res.Value(&doc); err != nil {
		return err
	}
	fmt.Println("Retrieved order:", doc["code"], doc["amount"])
}
```

#### `CollectionItemUpdate` & `CollectionItemDelete`

```go
// Shallow partial update (preserves _id and created_at, refreshes updated_at)
updResp, err := client.CollectionItemUpdate("orders", "ord_100", map[string]any{
	"status": "paid",
})
if err == nil && updResp.OK() {
	var updated map[string]any
	_ = updResp.BSON(&updated)
	fmt.Println("Updated status:", updated["status"])
}

// Delete single document by key
delResp, err := client.CollectionItemDelete("orders", "ord_100")
if err != nil || !delResp.OK() {
	fmt.Println("Delete issue:", err, delResp.Err())
}
```

#### Bulk Operations (`SetMany`, `UpdateMany`, `DeleteMany`, `UpdateWhere`, `DeleteWhere`, `CollectionItemList`)

```go
// SetMany: high-throughput sharded batch insert
_, err = client.CollectionItemSetMany("orders", []any{
	map[string]any{"_id": "ord_1", "customer_id": "cust_1", "code": "ORD-001", "amount": 120.0, "status": "paid"},
	map[string]any{"_id": "ord_2", "customer_id": "cust_1", "code": "ORD-002", "amount": 350.0, "status": "pending"},
	map[string]any{"_id": "ord_3", "customer_id": "cust_2", "code": "ORD-003", "amount": 80.0, "status": "cancelled"},
})

// UpdateMany: use typed UpdateManyItem and inspect resp.FailedKeys()
updManyResp, err := client.CollectionItemUpdateMany("orders", []any{
	lunadb.UpdateManyItem{ID: "ord_2", Patch: map[string]any{"status": "paid"}},
	lunadb.UpdateManyItem{ID: "non_existent", Patch: map[string]any{"status": "paid"}},
})
if err == nil && updManyResp.OK() {
	failedKeys, _ := updManyResp.FailedKeys()
	fmt.Println("Failed keys:", failedKeys) // ["non_existent"]
}

// UpdateWhere: patch all matching documents in bounded 10k-key chunks
_, err = client.CollectionUpdateWhere("orders",
	lunadb.Query{
		Filter: map[string]any{"field": "status", "op": "=", "value": "pending"},
	},
	map[string]any{"status": "expired"},
)

// DeleteWhere: delete all matching documents in bounded 10k-key chunks
_, err = client.CollectionDeleteWhere("orders", lunadb.Query{
	Filter: map[string]any{"field": "status", "op": "=", "value": "cancelled"},
})

// DeleteMany: delete up to 100,000 keys in one call
_, err = client.CollectionItemDeleteMany("orders", []string{"ord_1", "ord_2"})

// CollectionItemList (root only): dump all documents in a collection
listResp, err := rootClient.CollectionItemList("orders")
if err == nil && listResp.OK() {
	var allDocs []map[string]any
	_ = listResp.UnmarshalResults(&allDocs)
	fmt.Println("Total documents dumped:", len(allDocs))
}
```

---

### Query Engine (Filters, Sorting, Aggregations, Lookups & `EXPLAIN`)

LunaDB's query syntax uses plain operator strings (no `$` prefix):
- **11 leaf operators:** `"="`, `"!="`, `">"`, `">="`, `"<"`, `"<="`, `"like"` (case-insensitive; `%` wildcard; `_` is matched literally), `"in"`, `"between"`, `"is null"`, `"is not null"`.
- **3 logical operators:** `"and"`, `"or"`, `"not"`.
- **Pagination defaults:** Document queries with `Limit: nil` default to (and cap at) `1000` rows; passing a pointer to `0` (`limit := 0; Limit: &limit`) explicitly returns `[]`.

#### Compound Filters, Dot-Notation, Sorting, Pagination & Projection

```go
limit := 25
resp, err := client.CollectionQuery("orders", lunadb.Query{
	Filter: map[string]any{
		"and": []any{
			map[string]any{"field": "code", "op": "like", "value": "ord-%"},
			map[string]any{"field": "amount", "op": "between", "value": []any{100.0, 1000.0}},
			map[string]any{"field": "meta.tier", "op": "in", "value": []any{"gold", "platinum"}},
			map[string]any{
				"or": []any{
					map[string]any{"field": "status", "op": "=", "value": "paid"},
					map[string]any{"field": "priority", "op": "is not null"},
				},
			},
			map[string]any{
				"not": map[string]any{"field": "notes", "op": "is null"},
			},
		},
	},
	OrderBy: []lunadb.OrderByClause{
		{Field: "amount", Direction: "desc"},
	},
	Limit:      &limit,
	Offset:     0,
	Projection: []string{"_id", "code", "amount", "meta.tier"}, // _id included only when listed
})
if err != nil || !resp.OK() {
	log.Fatalf("query failed: err=%v server=%v", err, resp.Err())
}

var rows []map[string]any
if err := resp.UnmarshalResults(&rows); err != nil {
	log.Fatal(err)
}
```

#### `COUNT(*)`, `DISTINCT`, `GROUP BY`, All 5 Aggregations & `HAVING`

```go
// COUNT(*) using resp.Count()
countResp, err := client.CollectionQuery("orders", lunadb.Query{
	Filter: map[string]any{"field": "status", "op": "=", "value": "paid"},
	Count:  true,
})
if err == nil && countResp.OK() {
	total, err := countResp.Count()
	fmt.Println("Paid orders:", total, err)
}

// DISTINCT (Index-Only scan when unfiltered on an indexed field)
distResp, err := client.CollectionQuery("orders", lunadb.Query{
	Distinct: "status",
	OrderBy:  []lunadb.OrderByClause{{Field: "status", Direction: "asc"}},
})
if err == nil && distResp.OK() {
	var statuses []string
	_ = distResp.UnmarshalResults(&statuses)
	fmt.Println("Statuses:", statuses)
}

// GROUP BY + typed Aggregation structs + HAVING
aggResp, err := client.CollectionQuery("orders", lunadb.Query{
	GroupBy: []string{"status"},
	Aggregations: map[string]any{
		"order_count": lunadb.Aggregation{Func: "count", Field: "*"},
		"total_sales": lunadb.Aggregation{Func: "sum", Field: "amount"},
		"avg_amount":  lunadb.Aggregation{Func: "avg", Field: "amount"},
		"min_amount":  lunadb.Aggregation{Func: "min", Field: "amount"},
		"max_amount":  lunadb.Aggregation{Func: "max", Field: "amount"},
	},
	Having:  map[string]any{"field": "total_sales", "op": ">=", "value": 500.0},
	OrderBy: []lunadb.OrderByClause{{Field: "total_sales", Direction: "desc"}},
})
if err == nil && aggResp.OK() {
	var stats []map[string]any
	_ = aggResp.UnmarshalResults(&stats)
	fmt.Println("Aggregated stats:", stats)
}
```

#### 1-to-N `Lookups` (Single & Chained Joins) & `EXPLAIN`

Every lookup populates `As` with an **array** (`[]` when unmatched). Chained lookups can join across fields produced by previous stages using dot-notation.

```go
// Chained 1-to-N lookup: orders -> customers -> regions
limit := 20
joinResp, err := client.CollectionQuery("orders", lunadb.Query{
	Filter: map[string]any{"field": "status", "op": "=", "value": "paid"},
	Lookups: []lunadb.LookupClause{
		{
			FromCollection: "customers",
			LocalField:     "customer_id",
			ForeignField:   "_id",
			As:             "customer_docs",
		},
		{
			FromCollection: "regions",
			LocalField:     "customer_docs.region_id",
			ForeignField:   "_id",
			As:             "region_docs",
		},
	},
	Limit: &limit,
})
if err == nil && joinResp.OK() {
	var joined []map[string]any
	_ = joinResp.UnmarshalResults(&joined)
	fmt.Printf("Joined %d orders\n", len(joined))
}

// EXPLAIN execution plan
explainResp, err := client.CollectionQuery("orders", lunadb.Query{
	Filter:  map[string]any{"field": "code", "op": "like", "value": "ORD-00%"},
	Explain: true,
})
if err == nil && explainResp.OK() {
	var plans []map[string]any
	_ = explainResp.UnmarshalResults(&plans)
	fmt.Printf("Plan: %+v\n", plans[0])
}
```

---

### BSON Types in Go

Use Go structs with `bson` tags, `bson.M`, or `map[string]any`. `int64` values beyond `2^53` and `primitive.DateTime` (UTC) round-trip natively without precision loss:

```go
import (
	"time"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type LedgerEvent struct {
	ID        string             `bson:"_id,omitempty"`
	Snowflake int64              `bson:"snowflake"`
	Amount    float64            `bson:"amount"`
	Active    bool               `bson:"active"`
	Recorded  primitive.DateTime `bson:"recorded"`
	Payload   primitive.Binary   `bson:"payload"`
	Tags      []string           `bson:"tags"`
	Note      *string            `bson:"note"` // nil serializes as BSON null
}

evt := LedgerEvent{
	Snowflake: 9007199254740993, // Exact int64 > 2^53
	Amount:    199.99,
	Active:    true,
	Recorded:  primitive.NewDateTimeFromTime(time.Now().UTC()),
	Payload:   primitive.Binary{Subtype: 0x00, Data: []byte{0xde, 0xad, 0xbe, 0xef}},
	Tags:      []string{"audit", "v2"},
}

_, _ = client.CollectionItemSet("ledger", "evt_1", evt)
res, _ := client.CollectionItemGet("ledger", "evt_1")
if res.Found() {
	var decoded LedgerEvent
	_ = res.Value(&decoded)
	fmt.Println("Exact snowflake:", decoded.Snowflake)
}
```

---

### ACID Transactions (`Tx`)

`Begin` / `BeginContext` pins one pooled TLS connection to a `*Tx` until `Commit` or `Rollback` completes. Every `*Tx` method is mutex-serialized and safe for concurrent calls on the same transaction handle.

Available `*Tx` methods (each also provides a `*Context(ctx, ...)` variant):
- `tx.ID() string`
- `tx.CollectionItemGet(col, key)` (**Read-Your-Own-Writes**)
- `tx.CollectionItemSet(col, key, val)`
- `tx.CollectionItemSetMany(col, items)`
- `tx.CollectionItemUpdate(col, key, patch)`
- `tx.CollectionItemUpdateMany(col, items)`
- `tx.CollectionItemDelete(col, key)`
- `tx.CollectionItemDeleteMany(col, keys)`
- `tx.CollectionUpdateWhere(col, query, patch)`
- `tx.CollectionDeleteWhere(col, query)`
- `tx.Commit()` / `tx.Rollback()` (`Rollback` on an already-closed `Tx` is a safe no-op returning `(nil, nil)`)

#### Error Symmetry Inside Transactions

- **Logical server errors** (`StatusError`, `StatusNotFound`, `StatusBadRequest`, RBAC `StatusUnauthorized`) keep the transaction **open** and the connection **alive**, letting `defer tx.Rollback()` abort cleanly.
- **Transport/framing/context errors, `StatusBadCommand`, or revoked sessions** immediately mark `Tx` closed, close the underlying socket (triggering automatic server-side rollback), and release the pool slot once.

```go
tx, err := client.BeginContext(ctx)
if err != nil {
	return err
}
defer tx.Rollback() // Safe no-op after Commit() or transport abort

fmt.Println("Started TX:", tx.ID())

resp, err := tx.CollectionItemSetContext(ctx, "accounts", "acc_1", map[string]any{"balance": 500})
if err != nil || !resp.OK() {
	return fmt.Errorf("tx set failed: err=%v server=%v", err, resp.Err())
}

// Read-Your-Own-Writes before Commit
preview, err := tx.CollectionItemGetContext(ctx, "accounts", "acc_1")
if err != nil || !preview.Found() {
	return fmt.Errorf("tx RYW get failed: %v", err)
}
var acc map[string]any
_ = preview.Value(&acc)
fmt.Println("Uncommitted balance:", acc["balance"])

updResp, err := tx.CollectionItemUpdateContext(ctx, "accounts", "acc_1", map[string]any{"balance": 650})
if err != nil || !updResp.OK() {
	return fmt.Errorf("tx update failed: err=%v server=%v", err, updResp.Err())
}

commitResp, err := tx.CommitContext(ctx)
if err != nil || !commitResp.OK() {
	return fmt.Errorf("tx commit failed: err=%v server=%v", err, commitResp.Err())
}
```

---

### User Administration, Backup & Restore

- `UserCreate`, `UserUpdate`, and `UserDelete` require `root` or an account with explicit `"_system": "write"` permission.
- `ChangeUserPassword`, `Backup`, `Restore`, and `CollectionItemList` are strictly **`root`-only** (requiring a `localhost` connection to the server).

```go
// Create an RBAC user (password <= 72 UTF-8 bytes)
_, err = rootClient.UserCreate("analyst", "ReadOnly!2026", map[string]string{
	"orders":    "read",
	"customers": "read",
})

// Replace a non-root user's permissions (live sessions refresh immediately)
_, err = rootClient.UserUpdate("analyst", map[string]string{
	"orders":    "write",
	"customers": "read",
})

// Rotate a user's password (root only; invalidates active sessions immediately)
_, err = rootClient.ChangeUserPassword("analyst", "RotatedPass!2026")

// Delete a non-root user (immediately revokes active sessions)
_, err = rootClient.UserDelete("analyst")

// Trigger an atomic cross-shard hot backup (root only)
bkpResp, err := rootClient.Backup()
if err == nil && bkpResp.OK() {
	fmt.Println(bkpResp.Message)
}

// Restore from a filename located inside the server's backups/ directory (root only)
rstResp, err := rootClient.Restore("lunadb_backup_20261210_120000_123456_1.db")
if err == nil && rstResp.OK() {
	fmt.Println(rstResp.Message)
}
```

---

## 4. `*Context` Variants, Cancellation & Error Handling

Every network-facing method on `*Client` and `*Tx` has a `*Context(ctx context.Context, ...)` counterpart. Cancelling `ctx` or exceeding its deadline interrupts active socket I/O immediately, closes and discards the in-flight socket (preventing unread response bytes from poisoning the pool), and returns `ctx.Err()` (`context.Canceled` or `context.DeadlineExceeded`).

```go
ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
defer cancel()

resp, err := client.CollectionQueryContext(ctx, "orders", lunadb.Query{Count: true})
if err != nil {
	if errors.Is(err, context.DeadlineExceeded) {
		log.Println("Query timed out")
	} else if errors.Is(err, lunadb.ErrClientClosed) {
		log.Println("Client already closed")
	}
	return err
}

if srvErr := resp.Err(); srvErr != nil {
	var se *lunadb.ServerError
	if errors.As(srvErr, &se) {
		log.Printf("Server rejected command [%d %s]: %s", se.StatusCode, se.Status, se.Message)
	}
	return srvErr
}
```

### Sentinel Errors, `*ServerError` & Status Constants

| Symbol | Type | Meaning |
|---|---|---|
| `ErrClientClosed` | `error` | Operation attempted on a closed `*Client`. |
| `ErrClientNotConnected` | `error` | Operation attempted before `Connect` / `ConnectContext` succeeded. |
| `ErrTxClosed` | `error` | Operation attempted on a committed, rolled-back, or transport-aborted `*Tx`. |
| `ErrAuthFailed` | `error` | Server rejected authentication during `Connect` or connection redial. |
| `ErrInvalidCredentials` | `error` | Client-side validation failed (e.g., password exceeds `MaxBcryptPasswordBytes` = `72` bytes). |
| `ErrPayloadTooLarge` | `error` | Request or response exceeds protocol safety bounds (`MaxStringLen` `32 MB`, `MaxBytesLen` `64 MB`, `MaxDeleteKeysCount` `100,000`, `MaxTotalPayloadLen` `160 MB`). |
| `ErrProtocol` | `error` | Malformed wire frame or unexpected EOF from server. |
| `ErrNoData` | `error` | Attempted to decode BSON from an empty response payload (`len(RawData) == 0`). |
| `*ServerError` | `struct` | Typed non-OK server response returned by `resp.Err()` (`StatusCode`, `Status`, `Message`), inspectable via `errors.As`. |
| `StatusOK` .. `StatusBadRequest` | `byte` (`1..6`) | Constants `StatusOK` (`1`), `StatusNotFound` (`2`), `StatusError` (`3`), `StatusBadCommand` (`4`), `StatusUnauthorized` (`5`), `StatusBadRequest` (`6`). |

---

## 5. Testing

Run the full test suite (unit tests plus real-server integration tests if the sibling `../LunaDB` repository is present; otherwise integration tests skip cleanly via `t.Skip`):

```bash
go test -v -count=1 ./...
```

Run with Go's race detector (requires CGO enabled):

```bash
go test -race -count=1 ./...
```

Point integration tests to a custom `LunaDB` source directory (compiled into an isolated temporary directory without touching `LunaDB/data/`):

```bash
LUNADB_SERVER_DIR=/path/to/LunaDB go test -v -count=1 ./...
```
