# LunaDB Official Go Client (`LunaDB-client-go` — `v3.0.0`)

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-green.svg)](LICENSE)

The official Go connector for **LunaDB v3.0.0** (`package client`, Go module path `github.com/adoboscan21/lunadb-client-go/v2` preserved for drop-in v2/v3 wire-protocol v2 compatibility). Provides both a thread-safe TLS 1.2+ binary protocol connection pool (`lunadb-client-go/v2`) and a stateless HTTP/2 Edge client (`lunadb-client-go/v2/httpclient`), `lunadb://` connection URI parsing (`ParseURI` / `NewClientFromURI`), Serverless lifecycle options (`LazyConnect`, `MinPoolSize`, `MaxIdleTime`, `WakeRetryAttempts`, safe dead-socket read recovery), mandatory **Protocol v2** capability negotiation (`CmdHello`), atomic in-place operators (`Update` builder & `CollectionItemMutate`), demand-driven **Change Streams (`Watch`)**, **BM25 Full-Text + HNSW Vector + RRF Hybrid Search**, causal read-after-write replica routing (`ReadSecondaryPreferred` + `SessionLSN()`), typed structured error sentinels (`errors.Is` / `errors.As`), **MVCC Snapshot Isolation** transactions (`RunInTx`), and zero-CGO portability across Linux and Windows.

---

## Table of Contents

1. [Installation & Requirements](#1-installation--requirements)
2. [Connection, TLS, Fast-Auth & Connection Pool](#2-connection-tls-fast-auth--connection-pool)
3. [Complete API Reference with Runnable Examples](#3-complete-api-reference-with-runnable-examples)
   - [Collections, Industrial Indexes v2, Schemas & Maintenance](#collections-industrial-indexes-v2-schemas--maintenance)
   - [Single & Bulk CRUD](#single--bulk-crud)
   - [Query Engine, Keyset Cursors, External Sort & EXPLAIN](#query-engine-keyset-cursors-external-sort--explain)
   - [BSON Type Fidelity (`int64 > 2^53`)](#bson-type-fidelity-int64--253)
   - [MVCC Snapshot Isolation Transactions & `RunInTx`](#mvcc-snapshot-isolation-transactions--runintx)
   - [Administration, RBAC, Fast-Auth Tokens & Backups](#administration-rbac-fast-auth-tokens--backups)
4. [`*Context` Variants, Cancellation & Error Handling](#4-context-variants-cancellation--error-handling)
5. [Testing](#5-testing)

---

## 1. Installation & Requirements

- **Go 1.24.4+** (`CGO_ENABLED=0` compatible on Linux, macOS, and Windows)

```bash
go get github.com/adoboscan21/lunadb-client-go/v2@latest
```

```go
import (
    lunadb "github.com/adoboscan21/lunadb-client-go/v2"
    "go.mongodb.org/mongo-driver/bson"
    "go.mongodb.org/mongo-driver/bson/primitive"
)
```

---

## 2. Connection, TLS, Fast-Auth & Connection Pool

### Connecting via `lunadb://` URI (`NewClientFromURI` / `ParseURI`)

Both `lunadb://` and `lunadbs://` strictly enforce TLS 1.2+ (`MinVersion: tls.VersionTLS12`), support IPv6 literals, and always redact credentials and tokens on parse errors:

```go
client, err := lunadb.NewClientFromURI(
    "lunadb://admin:CHANGE_ME@ep-abc123.us-east-1.lunadb.cloud:5876/default?poolSize=16&maxIdleTime=60s&lazy=true&dialTimeout=5s",
)
if err != nil {
    log.Fatal(err)
}
defer client.Close()
if err := client.Connect(); err != nil {
    log.Fatal(err)
}
```

### `ClientOptions` Reference

| Field | Type | Default | Description |
|---|---|---|---|
| `Host` | `string` | `""` | Server hostname, IPv4, or IPv6 address (formatted safely via `net.JoinHostPort`). |
| `Port` | `int` | `0` | Server port (e.g., `5876`). |
| `Database` | `string` | `""` | Optional target database/namespace announced during `CmdHello`. |
| `Username` | `string` | `""` | Username for `CmdAuthenticate` (max 1,024 B). |
| `Password` | `string` | `""` | Password for `CmdAuthenticate` (max 72 UTF-8 B for `bcrypt`). |
| `Token` | `string` | `""` | Optional Fast-Auth HMAC-SHA256 session token (uses `CmdAuthToken` instead of `Username`/`Password`). |
| `ServerCertPath` | `string` | `""` | Path to a PEM server/CA certificate file loaded into a strict TLS 1.2+ `RootCAs` pool (uses OS Root CAs when empty). |
| `ServerCertPEM` | `[]byte` | `nil` | In-memory PEM certificate bytes (takes precedence over `ServerCertPath`). |
| `ServerName` | `string` | `Host` | Explicit TLS SNI / hostname verification override. |
| `InsecureSkipVerify` | `bool` | `false` | Skips TLS certificate verification (development/testing only). |
| `TLSConfig` | `*tls.Config` | `nil` | Custom `*tls.Config` cloned with `MinVersion >= TLS 1.2`. |
| `PoolSize` | `int` | `5` | Maximum pooled authenticated TLS connections (all sockets configure `TCP_NODELAY`). |
| `MinPoolSize` | `int` | `1` *(or `0` if `LazyConnect`)* | Connections eagerly opened during `Connect()`. |
| `LazyConnect` | `bool` | `false` | Validates credentials & TLS on `Connect()` without opening sockets until the first operation (ideal for Serverless / Lambda / Cloud Run). |
| `MaxIdleTime` | `time.Duration` | `60s` | Evicts pooled idle connections unused longer than this duration (`< 0` disables). |
| `WakeRetryAttempts` | `int` | `3` | Bounded backoff retries when dial/handshake encounters `ERR_ENDPOINT_WAKING` (`< 0` disables). |
| `DialTimeout` | `time.Duration` | `10s` | Timeout covering TCP dial, TLS handshake, `HELLO`, and `AUTH`. |
| `ReadTimeout` | `time.Duration` | `30s` | Default per-command socket read timeout. |
| `WriteTimeout` | `time.Duration` | `30s` | Default per-command socket write timeout. |
| `AcquireTimeout` | `time.Duration` | `10s` | Maximum wait for an available pool slot when all connections are busy. |

### Connecting & Checking Server Capabilities

```go
package main

import (
    "context"
    "fmt"
    "log"
    "time"

    lunadb "github.com/adoboscan21/lunadb-client-go/v2"
)

func main() {
    client := lunadb.NewClient(lunadb.ClientOptions{
        Host:           "localhost",
        Port:           5876,
        Username:       "admin",
        Password:       "CHANGE_ME_STRONG_ADMIN_PASSWORD",
        ServerCertPath: "certificates/server.crt",
        PoolSize:       16,
        MaxIdleTime:    60 * time.Second,
        DialTimeout:    5 * time.Second,
        ReadTimeout:    30 * time.Second,
    })
    defer client.Close()

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    if err := client.ConnectContext(ctx); err != nil {
        log.Fatalf("connect failed: %v", err)
    }

    fmt.Println("Authenticated:", client.IsAuthenticated())
    if info := client.ServerInfo(); info != nil {
        fmt.Printf("Server v%s (proto v%d, role=%s, term=%d, cluster=%s, caps=%v)\n",
            info.ServerVersion, info.ProtocolVersion, info.Role, info.Term, info.ClusterID, info.Capabilities)
    }
}
```

> **Thread safety & dead-socket safety:** A `*Client` is safe for concurrent use across goroutines. Expired idle sockets (`MaxIdleTime`) are automatically evicted on acquisition. If a reused idle socket hits an abrupt transport disconnect on a **read-only idempotent command** (`Get`, `Query`, `CollectionList`, `IndexList`, `CollectionItemList`, `SchemaGet`), the pool purges the stale idle generation and redials at most once; **mutations are never retried after writing bytes to the wire**, guaranteeing zero duplicate writes.

---

## 3. Complete API Reference with Runnable Examples

### Collections, Industrial Indexes v2, Schemas & Maintenance

```go
// Collections
_, _ = client.CollectionCreate("orders")
cols, _ := client.CollectionList()
fmt.Println("Collections:", cols)

// Single-field ascending index (online 3-phase backfill)
_, _ = client.CollectionIndexCreate("orders", "customer_id")
indexes, _ := client.CollectionIndexList("orders")
fmt.Println("Indexes:", indexes)

// Industrial v2 indexes via CollectionIndexCreateEx:
// 1. Composite UNIQUE + Covering Index (org ASC, score DESC, INCLUDE email)
_, _ = client.CollectionIndexCreateEx("orders", lunadb.IndexSpec{
    Name: "idx_org_score_cov",
    Fields: []lunadb.IndexFieldSpec{
        {Field: "org", Direction: "asc"},
        {Field: "score", Direction: "desc"},
    },
    Unique:  true,
    Include: []string{"email"},
})

// 2. Multikey array index + Partial filter + TTL index
_, _ = client.CollectionIndexCreateEx("orders", lunadb.IndexSpec{
    Name:     "idx_tags",
    Fields:   []lunadb.IndexFieldSpec{{Field: "tags", Direction: "asc"}},
    Multikey: true,
})
_, _ = client.CollectionIndexCreateEx("orders", lunadb.IndexSpec{
    Name:          "idx_active_amount",
    Fields:        []lunadb.IndexFieldSpec{{Field: "amount", Direction: "asc"}},
    PartialFilter: map[string]any{"field": "active", "op": "=", "value": true},
})
_, _ = client.CollectionIndexCreateEx("sessions", lunadb.IndexSpec{
    Name:       "idx_session_ttl",
    Fields:     []lunadb.IndexFieldSpec{{Field: "expires_at", Direction: "asc"}},
    TTLSeconds: 86400,
})

// Optional strict BSON schema validation (pass nil to clear)
minPrice := 0.0
noExtra := false
_, _ = client.CollectionSchemaSet("orders", &lunadb.CollectionSchema{
    Mode:     "strict",
    Required: []string{"customer_id", "amount"},
    Properties: map[string]lunadb.PropertySchema{
        "customer_id": {Type: "string"},
        "status":      {Type: "string", Enum: []any{"open", "paid", "void"}},
        "amount":      {Type: "number", Min: &minPrice},
    },
    AdditionalProperties: &noExtra,
})
schema, _ := client.CollectionSchemaGet("orders")
fmt.Printf("Active schema: %+v\n", schema)

// Persist optimizer statistics (_stats) and run LSM compaction (root only)
stats, _ := client.CollectionAnalyze("orders")
fmt.Printf("Analyzed %d indexes (~%d docs)\n", stats.AnalyzedIndexes, stats.EstimatedDocCount)
_, _ = rootClient.Compact("orders") // or "" for full database

// Delete index or collection
_, _ = client.CollectionIndexDelete("orders", "idx_tags")
_, _ = client.CollectionDelete("temp_collection")
```

---

### Single & Bulk CRUD

```go
// Set (MustNotExist; pass "" as key to auto-generate a UUID v4 _id)
resp, err := client.CollectionItemSet("orders", "ord-100", map[string]any{
    "customer_id": "cust-1",
    "status":      "open",
    "amount":      149.99,
})
if err != nil || !resp.OK() {
    log.Fatal(err, resp.Err())
}

// Get (returns Found() == false on StatusNotFound without transport error)
res, err := client.CollectionItemGet("orders", "ord-100")
if err != nil {
    log.Fatal(err)
}
if res.Found() {
    var doc bson.M
    if err := res.Value(&doc); err != nil {
        log.Fatal(err)
    }
    fmt.Println("Loaded:", doc)
}

// Partial Update (preserves _id & created_at, refreshes updated_at)
_, _ = client.CollectionItemUpdate("orders", "ord-100", map[string]any{"status": "paid"})

// Bulk SetMany, UpdateMany (with FailedKeys), DeleteMany
_, _ = client.CollectionItemSetMany("orders", []any{
    map[string]any{"_id": "ord-101", "customer_id": "cust-1", "amount": 50.0},
    map[string]any{"_id": "ord-102", "customer_id": "cust-2", "amount": 75.0},
})

updResp, _ := client.CollectionItemUpdateMany("orders", []any{
    lunadb.UpdateManyItem{ID: "ord-101", Patch: map[string]any{"status": "paid"}},
    lunadb.UpdateManyItem{ID: "missing-id", Patch: map[string]any{"status": "paid"}},
})
failedKeys, _ := updResp.FailedKeys()
fmt.Println("Failed keys:", failedKeys)

_, _ = client.CollectionItemDeleteMany("orders", []string{"ord-101", "ord-102"})

// Conditional UpdateWhere & DeleteWhere
_, _ = client.CollectionUpdateWhere("orders", lunadb.Query{
    Filter: map[string]any{"field": "status", "op": "=", "value": "open"},
}, map[string]any{"status": "expired"})
_, _ = client.CollectionDeleteWhere("orders", lunadb.Query{
    Filter: map[string]any{"field": "status", "op": "=", "value": "expired"},
})

// Root-only full collection stream
listResp, _ := rootClient.CollectionItemList("orders")
var allDocs []bson.M
_ = listResp.UnmarshalResults(&allDocs)

// Delete single document
_, _ = client.CollectionItemDelete("orders", "ord-100")
```

---

### Query Engine, Keyset Cursors, External Sort & EXPLAIN

```go
limit := 20

// 1. Complex filter (and / or / not, dot notation, between, in, like, is not null)
//    + ORDER BY + Projection + Keyset Cursor + QueryBudget options
qResp, err := client.CollectionQuery("orders", lunadb.Query{
    Filter: map[string]any{
        "and": []any{
            map[string]any{"field": "status", "op": "=", "value": "paid"},
            map[string]any{"field": "amount", "op": "between", "value": []any{100, 5000}},
            map[string]any{"field": "meta.region", "op": "in", "value": []any{"us", "eu"}},
            map[string]any{"field": "code", "op": "like", "value": "ORD-%"},
            map[string]any{"field": "notes", "op": "is not null"},
            map[string]any{"not": map[string]any{"field": "flagged", "op": "=", "value": true}},
        },
    },
    OrderBy:      []lunadb.OrderByClause{{Field: "amount", Direction: "desc"}},
    Limit:        &limit,
    Projection:   []string{"_id", "customer_id", "amount", "meta.region"},
    MaxTimeMs:    5000,
    AllowDiskUse: true,
})
if err == nil && qResp.OK() {
    var page []bson.M
    _ = qResp.UnmarshalResults(&page)
    nextCursor := qResp.NextCursor() // Pass as AfterCursor for O(log N) next page
    fmt.Printf("Got %d docs, nextCursor=%q\n", len(page), nextCursor)
}

// 2. COUNT(*) & DISTINCT
cntResp, _ := client.CollectionQuery("orders", lunadb.Query{
    Filter: map[string]any{"field": "status", "op": "=", "value": "paid"},
    Count:  true,
})
totalPaid, _ := cntResp.Count()
fmt.Println("Paid orders:", totalPaid)

distResp, _ := client.CollectionQuery("orders", lunadb.Query{Distinct: "status"})
var statuses []string
_ = distResp.UnmarshalResults(&statuses)

// 3. GROUP BY + Aggregations (count, sum, avg, min, max) + HAVING
aggResp, _ := client.CollectionQuery("orders", lunadb.Query{
    GroupBy: []string{"status"},
    Aggregations: map[string]any{
        "orders_count": lunadb.Aggregation{Func: "count", Field: "*"},
        "total_amount": lunadb.Aggregation{Func: "sum", Field: "amount"},
        "avg_amount":   lunadb.Aggregation{Func: "avg", Field: "amount"},
        "min_amount":   lunadb.Aggregation{Func: "min", Field: "amount"},
        "max_amount":   lunadb.Aggregation{Func: "max", Field: "amount"},
    },
    Having: map[string]any{"field": "orders_count", "op": ">=", "value": 10},
})
var groups []bson.M
_ = aggResp.UnmarshalResults(&groups)

// 4. Single & Chained 1-to-N Lookups (always returns an array in target "as" field)
joinResp, _ := client.CollectionQuery("customers", lunadb.Query{
    Limit: &limit,
    Lookups: []lunadb.LookupClause{
        {FromCollection: "orders", LocalField: "_id", ForeignField: "customer_id", As: "orders"},
    },
})
var joined []bson.M
_ = joinResp.UnmarshalResults(&joined)

// 5. EXPLAIN query execution plan
expResp, _ := client.CollectionQuery("orders", lunadb.Query{
    Filter:  map[string]any{"field": "code", "op": "like", "value": "ORD-%"},
    Explain: true,
})
var plan bson.M
_ = expResp.BSON(&plan)
fmt.Println("EXPLAIN plan:", plan)
```

---

### BSON Type Fidelity (`int64 > 2^53`)

Go's native `int64`, `float64`, `bool`, `string`, `primitive.DateTime`, `primitive.Binary`, `nil`, slices, and structs serialize directly to BSON with exact 64-bit integer preservation:

```go
const hugeInt64 int64 = 9007199254740993 // 2^53 + 1 (exact!)
_, _ = client.CollectionItemSet("ledger", "k1", bson.M{
    "snowflake_id": hugeInt64,
    "created_utc":  primitive.NewDateTimeFromTime(time.Now().UTC()),
    "raw_bytes":    primitive.Binary{Subtype: 0x00, Data: []byte{0xDE, 0xAD, 0xBE, 0xEF}},
    "optional":     nil,
})
```

---

### MVCC Snapshot Isolation Transactions & `RunInTx`

#### Idiomatic Automatic Retry on `ErrMVCCConflict` (`RunInTx`)

`RunInTx` starts a transaction, commits on success, rolls back automatically on error, and retries with exponential jittered backoff whenever another concurrent writer wins with `ErrMVCCConflict`:

```go
err := client.RunInTx(ctx, func(tx *lunadb.Tx) error {
    res, err := tx.CollectionItemGet("accounts", "acc-1")
    if err != nil {
        return err
    }
    var acc struct {
        Balance int64 `bson:"balance"`
    }
    if err := res.Value(&acc); err != nil {
        return err
    }
    resp, err := tx.CollectionItemUpdate("accounts", "acc-1", map[string]any{
        "balance": acc.Balance + 100,
    })
    if err != nil {
        return err
    }
    return resp.Err() // returns nil on StatusOK
}, lunadb.RunInTxOptions{
    TxOptions:   lunadb.TxOptions{TimeoutMs: 10000, MaxWriteBytes: 8 << 20},
    MaxRetries:  6,
    BaseBackoff: 10 * time.Millisecond,
})
```

#### Explicit Manual Control (`Begin` / `BeginEx`)

```go
tx, err := client.BeginExContext(ctx, lunadb.TxOptions{
    ReadOnly:      false,
    TimeoutMs:     15000,
    MaxWriteBytes: 16 << 20,
})
if err != nil {
    log.Fatal(err)
}
defer tx.Rollback() // No-op if Commit() already succeeded

fmt.Println("Tx ID:", tx.ID())
_, _ = tx.CollectionItemSet("accounts", "acc-2", map[string]any{"balance": int64(500)})

// Read-Your-Own-Writes inside the transaction
got, _ := tx.CollectionItemGet("accounts", "acc-2")
fmt.Println("RYW found:", got.Found())

// Bulk & conditional writes inside the transaction
_, _ = tx.CollectionItemSetMany("accounts", []any{map[string]any{"_id": "acc-3", "balance": int64(250)}})
_, _ = tx.CollectionItemUpdateMany("accounts", []any{lunadb.UpdateManyItem{ID: "acc-3", Patch: map[string]any{"balance": int64(300)}}})
_, _ = tx.CollectionUpdateWhere("accounts", lunadb.Query{Filter: map[string]any{"field": "balance", "op": "<", "value": 0}}, map[string]any{"flagged": true})
_, _ = tx.CollectionDeleteWhere("accounts", lunadb.Query{Filter: map[string]any{"field": "deleted", "op": "=", "value": true}})

if cResp, err := tx.CommitContext(ctx); err != nil || !cResp.OK() {
    log.Fatalf("commit failed: err=%v serverErr=%v", err, cResp.Err())
}
```

> **Logical vs. Transport Error Semantics in `Tx`:** Logical server errors (e.g., `StatusNotFound`, `ErrSchemaViolation`, `ErrKeyExists`) keep the transaction open and socket alive until `tx.Rollback()`. Transport/framing errors, `StatusBadCommand`, or revoked sessions immediately close the socket and mark `tx` closed.

---

### Administration, RBAC, Fast-Auth Tokens & Backups

```go
// Fast-Auth: issue an HMAC-SHA256 session token and connect another client without bcrypt overhead
tok, err := client.IssueAuthToken(600) // 600s TTL
if err == nil {
    fastClient := lunadb.NewClient(lunadb.ClientOptions{
        Host:           "localhost",
        Port:           5876,
        Token:          tok.Token,
        ServerCertPath: "certificates/server.crt",
    })
    _ = fastClient.Connect()
    defer fastClient.Close()
}

// RBAC user management (requires root or _system:write)
_, _ = rootClient.UserCreate("analytics", "StrongPass#2026", map[string]string{
    "orders":    "read",
    "customers": "read",
})
_, _ = rootClient.UserUpdate("analytics", map[string]string{"orders": "write"})
_, _ = rootClient.ChangeUserPassword("analytics", "RotatedPass#2026") // root-only (localhost)
_, _ = rootClient.UserDelete("analytics")

// Non-blocking online .tar.zst backup & SHA-256 verified restore (root only)
bResp, _ := rootClient.Backup()
fmt.Println("Backup result:", bResp.Message)
_, _ = rootClient.Restore("backup_20261210_120000.tar.zst")
```

---

## 4. `*Context` Variants, Cancellation & Error Handling

Every method on `*Client` and `*Tx` has a `*Context(ctx, ...)` counterpart honoring deadlines and cancellation without leaking pool slots, sockets, or goroutines.

### Sentinel & Structured Server Errors

`resp.Err()` decodes Protocol v2 `StructuredError` metadata into `*lunadb.ServerError` (`StatusCode`, `Status`, `Message`, `Code`, `Retryable`, `Details`), whose `Unwrap()` matches typed sentinel errors via `errors.Is`:

| Sentinel Error | Structured Code / Origin | Meaning |
|---|---|---|
| `ErrClientClosed` | Client | Operation attempted on a closed `Client`. |
| `ErrClientNotConnected` | Client | Operation attempted before `Connect()` succeeded. |
| `ErrTxClosed` | Client | Operation attempted on an already committed or rolled-back `Tx`. |
| `ErrAuthFailed` | `ERR_AUTH_INVALID` / Auth | Authentication failed or session was invalidated. |
| `ErrInvalidCredentials` | Client validation | Credentials violate server wire/bcrypt limits (`<= 72 B` password). |
| `ErrPayloadTooLarge` | Client validation | Payload exceeds wire protocol anti-OOM limits. |
| `ErrProtocol` | Wire framing | Framing error or unexpected server protocol violation. |
| `ErrNoData` | Decoder | Attempted to decode an empty response payload. |
| `ErrMVCCConflict` | `ERR_MVCC_CONFLICT` | Concurrent MVCC write-write conflict (`Retryable: true`). |
| `ErrUniqueViolation` | `ERR_UNIQUE_VIOLATION` | Duplicate key in a `UNIQUE` simple or composite index. |
| `ErrSchemaViolation` | `ERR_SCHEMA_VIOLATION` | Document failed collection BSON schema validation. |
| `ErrReadOnlyReplica` | `ERR_READ_ONLY_REPLICA` | Write/DDL rejected by a read-only replica node. |
| `ErrResourceExhausted` | `ERR_RESOURCE_EXHAUSTED` | Query memory cap or transaction write-set cap exceeded. |
| `ErrTimeout` | `ERR_TIMEOUT` | Server-side query or transaction timeout exceeded. |
| `ErrDiskFull` | `ERR_DISK_FULL` | Server free disk space dropped below safety watermark. |
| `ErrKeyExists` | `ERR_KEY_EXISTS` | `Set` attempted to insert an already-existing `_id`. |
| `ErrReadOnlyTx` | `ERR_READ_ONLY_TX` | Write attempted inside a `ReadOnly: true` transaction. |
| `ErrQuotaExceeded` | `ERR_QUOTA_EXCEEDED` | Tenant disk quota or admin `read_only` quota enforced (`se.IsQuotaExceeded()`). |
| `ErrRateLimited` | `ERR_RATE_LIMITED` | Tenant operations-per-second rate limit exceeded (`Retryable: true`, `se.IsRateLimited()`). |
| `ErrTenantSuspended` | `ERR_TENANT_SUSPENDED` | Tenant instance is suspended (`se.IsTenantSuspended()`). |
| `ErrEndpointWaking` | `ERR_ENDPOINT_WAKING` | Scale-to-Zero endpoint is waking up (`Retryable: true`, `se.IsEndpointWaking()`). |
| `ErrFencedPrimary` | `ERR_FENCED_PRIMARY` | Primary HA lease expired or fenced (`Retryable: true`, `se.IsFencedPrimary()`). |

```go
resp, err := client.CollectionItemSet("users", "u1", doc)
if err != nil {
    // Transport, cancellation, or client validation error
    log.Fatal(err)
}
if sErr := resp.Err(); sErr != nil {
    if errors.Is(sErr, lunadb.ErrUniqueViolation) {
        fmt.Println("Duplicate email!")
    }
    var se *lunadb.ServerError
    if errors.As(sErr, &se) {
        fmt.Printf("Code=%s Retryable=%v Msg=%s\n", se.Code, se.Retryable, se.Message)
    }
}
```

---

## 5. Testing

```bash
# Unit tests (no running server required; integration tests skip cleanly if ../LunaDB is absent)
CGO_ENABLED=0 go build ./...
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build ./...
CGO_ENABLED=0 go vet ./...
go test -v -count=1 ./...

# With Go race detector (requires CGO / GCC)
go test -race -count=1 ./...
```

---

## 6. License

Licensed under the **Apache License, Version 2.0** (`Copyright 2025-2026 Adonay Boscán`). See [LICENSE](LICENSE) for the full license text.
