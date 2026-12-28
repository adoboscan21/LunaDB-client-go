package client

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

// CommandResponse represents a raw decoded response frame from the LunaDB server.
type CommandResponse struct {
	StatusCode byte
	Status     string
	Message    string
	RawData    []byte
	commitLSN  uint64
}

// OK reports whether the server returned StatusOK.
func (r *CommandResponse) OK() bool {
	return r != nil && r.StatusCode == StatusOK
}

// Err converts a non-OK response into a typed *ServerError (decoding v2 StructuredError BSON if present).
func (r *CommandResponse) Err() error {
	if r == nil {
		return ErrProtocol
	}
	if r.OK() {
		return nil
	}
	se := &ServerError{
		StatusCode: r.StatusCode,
		Status:     r.Status,
		Message:    r.Message,
	}
	if len(r.RawData) > 0 {
		var wireErr struct {
			Code      string         `bson:"code"`
			Message   string         `bson:"message"`
			Retryable bool           `bson:"retryable"`
			Details   map[string]any `bson:"details"`
		}
		if err := bson.Unmarshal(r.RawData, &wireErr); err == nil && wireErr.Code != "" {
			se.Code = wireErr.Code
			se.Retryable = wireErr.Retryable
			se.Details = wireErr.Details
		}
	}
	return se
}

// CommitLSN extracts the durable replication LSN reported by the server for a mutation response (0 if unavailable).
func (r *CommandResponse) CommitLSN() uint64 {
	if r == nil {
		return 0
	}
	if r.commitLSN > 0 {
		return r.commitLSN
	}
	if len(r.RawData) >= 5 {
		if rv, err := bson.Raw(r.RawData).LookupErr("commit_lsn"); err == nil {
			switch rv.Type {
			case bson.TypeInt64:
				if v := rv.Int64(); v > 0 {
					return uint64(v)
				}
			case bson.TypeInt32:
				if v := rv.Int32(); v > 0 {
					return uint64(v)
				}
			}
		}
	}
	return 0
}

// NextCursor extracts the keyset pagination cursor ("next_cursor") from a query response, if present.
func (r *CommandResponse) NextCursor() string {
	if r == nil || len(r.RawData) == 0 {
		return ""
	}
	rawDoc := bson.Raw(r.RawData)
	val, err := rawDoc.LookupErr("next_cursor")
	if err != nil {
		return ""
	}
	s, ok := val.StringValueOK()
	if !ok {
		return ""
	}
	return s
}

// BSON unmarshals RawData into v.
func (r *CommandResponse) BSON(v any) error {
	if r == nil || len(r.RawData) == 0 {
		return ErrNoData
	}
	return bson.Unmarshal(r.RawData, v)
}

// UnmarshalResults extracts and unmarshals the top-level "results" field of a query or item-list response.
func (r *CommandResponse) UnmarshalResults(v any) error {
	if r == nil || len(r.RawData) == 0 {
		return ErrNoData
	}
	rawDoc := bson.Raw(r.RawData)
	val, err := rawDoc.LookupErr("results")
	if err != nil {
		return fmt.Errorf("key 'results' not found in response: %w", err)
	}
	return val.Unmarshal(v)
}

// Count extracts the scalar count value from a COUNT(*) query response ({"results": {"count": N}}).
func (r *CommandResponse) Count() (int64, error) {
	if r == nil || len(r.RawData) == 0 {
		return 0, ErrNoData
	}
	var countDoc struct {
		Count int64 `bson:"count"`
	}
	if err := r.UnmarshalResults(&countDoc); err != nil {
		return 0, err
	}
	return countDoc.Count, nil
}

// FailedKeys extracts the "failed_keys" slice returned by CollectionItemUpdateMany when any keys failed.
// Returns (nil, nil) if RawData is empty (meaning no failed keys were reported).
func (r *CommandResponse) FailedKeys() ([]string, error) {
	if r == nil || len(r.RawData) == 0 {
		return nil, nil
	}
	var wrapper struct {
		FailedKeys []string `bson:"failed_keys"`
	}
	if err := bson.Unmarshal(r.RawData, &wrapper); err != nil {
		return nil, err
	}
	return wrapper.FailedKeys, nil
}

// GetResult wraps a CommandResponse for single-item Get operations.
type GetResult struct {
	*CommandResponse
}

// Found reports whether the requested key existed and was retrieved successfully.
func (r *GetResult) Found() bool {
	return r != nil && r.CommandResponse != nil && r.OK()
}

// Value unmarshals the retrieved document BSON payload into v.
func (r *GetResult) Value(v any) error {
	if r == nil || r.CommandResponse == nil {
		return ErrNoData
	}
	return r.BSON(v)
}

// MGetItem holds one matched document returned by CollectionItemGetMany.
type MGetItem struct {
	ID  string   `bson:"_id" json:"_id"`
	Doc bson.Raw `bson:"doc" json:"doc"`
}

// MGetResult wraps the batch response of CmdCollectionItemGetMany (40).
type MGetResult struct {
	Items    []MGetItem
	ByID     map[string]bson.Raw
	Missing  []string
	Response *CommandResponse
}

// DecodeInto unmarshals the document for key into dst, returning (false, nil) if key was missing.
func (r *MGetResult) DecodeInto(key string, dst any) (bool, error) {
	if r == nil || len(r.ByID) == 0 {
		return false, nil
	}
	raw, ok := r.ByID[key]
	if !ok || len(raw) == 0 {
		return false, nil
	}
	return true, bson.Unmarshal(raw, dst)
}

func decodeMGetResponse(resp *CommandResponse) (*MGetResult, error) {
	if resp == nil {
		return nil, ErrProtocol
	}
	if !resp.OK() {
		return nil, resp.Err()
	}
	var wire struct {
		Results []MGetItem `bson:"results"`
		Missing []string   `bson:"missing"`
	}
	if len(resp.RawData) > 0 {
		if err := bson.Unmarshal(resp.RawData, &wire); err != nil {
			return nil, err
		}
	}
	byID := make(map[string]bson.Raw, len(wire.Results))
	items := make([]MGetItem, len(wire.Results))
	for i, it := range wire.Results {
		cp := append(bson.Raw(nil), it.Doc...)
		items[i] = MGetItem{ID: it.ID, Doc: cp}
		byID[it.ID] = cp
	}
	missing := wire.Missing
	if missing == nil {
		missing = []string{}
	}
	return &MGetResult{
		Items:    items,
		ByID:     byID,
		Missing:  missing,
		Response: resp,
	}, nil
}

// OrderByClause defines a sorting criterion for CollectionQuery.
type OrderByClause struct {
	Field     string `bson:"field" json:"field"`
	Direction string `bson:"direction" json:"direction"` // "asc" or "desc"
}

// LookupClause defines a 1-to-N join between collections (1-2 levels deep).
// The server always populates the target field "as" with an array of matched documents ([]bson.M).
type LookupClause struct {
	FromCollection string          `bson:"from" json:"from"`
	LocalField     string          `bson:"localField" json:"localField"`
	ForeignField   string          `bson:"foreignField" json:"foreignField"`
	As             string          `bson:"as" json:"as"`
	Filter         map[string]any  `bson:"filter,omitempty" json:"filter,omitempty"`
	Projection     []string        `bson:"projection,omitempty" json:"projection,omitempty"`
	OrderBy        []OrderByClause `bson:"order_by,omitempty" json:"order_by,omitempty"`
	Limit          *int            `bson:"limit,omitempty" json:"limit,omitempty"`
	Lookups        []LookupClause  `bson:"lookups,omitempty" json:"lookups,omitempty"`
}

// Aggregation defines a typed aggregation specification usable inside Query.Aggregations.
type Aggregation struct {
	Func  string `bson:"func" json:"func"`   // "sum", "avg", "min", "max", "count"
	Field string `bson:"field" json:"field"` // Field name or "*" for count
}

// UpdateManyItem represents a single entry in CollectionItemUpdateMany payloads.
type UpdateManyItem struct {
	ID    string `bson:"_id" json:"_id"`
	Patch any    `bson:"patch" json:"patch"`
}

// TextSearchClause configures an Okapi BM25 full-text search query over an NSFullText index (v2.2+).
type TextSearchClause struct {
	Query    string   `bson:"query" json:"query"`
	Index    string   `bson:"index,omitempty" json:"index,omitempty"`
	Operator string   `bson:"operator,omitempty" json:"operator,omitempty"` // "or" (default) or "and"
	Phrases  []string `bson:"phrases,omitempty" json:"phrases,omitempty"`
	MinScore float64  `bson:"min_score,omitempty" json:"min_score,omitempty"`
}

// VectorSearchClause configures an HNSW approximate or hybrid nearest-neighbor query (v2.2+).
type VectorSearchClause struct {
	Field       string    `bson:"field,omitempty" json:"field,omitempty"`
	Index       string    `bson:"index,omitempty" json:"index,omitempty"`
	Vector      []float32 `bson:"vector" json:"vector"`
	K           int       `bson:"k" json:"k"`
	EfSearch    int       `bson:"ef_search,omitempty" json:"ef_search,omitempty"`
	MaxDistance *float64  `bson:"max_distance,omitempty" json:"max_distance,omitempty"`
}

// ReadPreference controls whether read operations target the primary exclusively or prefer caught-up read replicas.
type ReadPreference string

const (
	// ReadPrimary routes all read operations strictly to the primary node (default, 100% v2.1 compatible).
	ReadPrimary ReadPreference = "primary"
	// ReadSecondaryPreferred routes eligible reads to a caught-up read replica with causal SessionLSN (min_lsn)
	// and falls back transparently to the primary within 40ms if replicas lag or are unavailable.
	ReadSecondaryPreferred ReadPreference = "secondaryPreferred"
)

// Query defines a structured query executed server-side on a collection.
type Query struct {
	Filter         map[string]any      `bson:"filter,omitempty" json:"filter,omitempty"`
	Search         *TextSearchClause   `bson:"search,omitempty" json:"search,omitempty"`
	VectorSearch   *VectorSearchClause `bson:"vector_search,omitempty" json:"vector_search,omitempty"`
	OrderBy        []OrderByClause     `bson:"order_by,omitempty" json:"order_by,omitempty"`
	Limit          *int                `bson:"limit,omitempty" json:"limit,omitempty"`
	Offset         int                 `bson:"offset,omitempty" json:"offset,omitempty"`
	Count          bool                `bson:"count,omitempty" json:"count,omitempty"`
	Aggregations   map[string]any      `bson:"aggregations,omitempty" json:"aggregations,omitempty"`
	GroupBy        []string            `bson:"group_by,omitempty" json:"group_by,omitempty"`
	Having         map[string]any      `bson:"having,omitempty" json:"having,omitempty"`
	Distinct       string              `bson:"distinct,omitempty" json:"distinct,omitempty"`
	Projection     []string            `bson:"projection,omitempty" json:"projection,omitempty"`
	Lookups        []LookupClause      `bson:"lookups,omitempty" json:"lookups,omitempty"`
	Explain        bool                `bson:"explain,omitempty" json:"explain,omitempty"`
	AfterCursor    string              `bson:"after_cursor,omitempty" json:"after_cursor,omitempty"`
	MaxTimeMs      int64               `bson:"max_time_ms,omitempty" json:"max_time_ms,omitempty"`
	AllowDiskUse   bool                `bson:"allow_disk_use,omitempty" json:"allow_disk_use,omitempty"`
	MinLSN         uint64              `bson:"min_lsn,omitempty" json:"min_lsn,omitempty"`
	ReadPreference ReadPreference      `bson:"read_preference,omitempty" json:"read_preference,omitempty"`
}

// ServerInfo describes the server metadata and negotiated capabilities from Protocol v2.1 CmdHello.
type ServerInfo struct {
	ProtocolVersion int      `bson:"protocol_version" json:"protocol_version"`
	ServerVersion   string   `bson:"server_version" json:"server_version"`
	Role            string   `bson:"role" json:"role"`
	ClusterID       string   `bson:"cluster_id" json:"cluster_id"`
	Term            uint64   `bson:"term,omitempty" json:"term,omitempty"`
	Capabilities    []string `bson:"capabilities" json:"capabilities"`
}

// IndexFieldSpec defines one field and sort direction ("asc" or "desc") inside an IndexSpec.
type IndexFieldSpec struct {
	Field     string `bson:"field" json:"field"`
	Direction string `bson:"direction,omitempty" json:"direction,omitempty"`
}

// FullTextIndexOptions configures an Okapi BM25 inverted full-text index (v2.2+).
type FullTextIndexOptions struct {
	Language     string             `bson:"language,omitempty" json:"language,omitempty"` // "none" | "en" | "es"
	Weights      map[string]float64 `bson:"weights,omitempty" json:"weights,omitempty"`
	PreserveEnie bool               `bson:"preserve_enie,omitempty" json:"preserve_enie,omitempty"`
	K1           float64            `bson:"k1,omitempty" json:"k1,omitempty"`
	B            float64            `bson:"b,omitempty" json:"b,omitempty"`
}

// VectorIndexOptions configures a Pebble-paged HNSW vector similarity index (v2.2+).
type VectorIndexOptions struct {
	Dimensions     int    `bson:"dimensions" json:"dimensions"`                               // 1..4096
	Metric         string `bson:"metric" json:"metric"`                                       // "cosine" | "dot" | "l2"
	Quantization   string `bson:"quantization,omitempty" json:"quantization,omitempty"`       // "int8" | "float16" | "float32"
	M              int    `bson:"m,omitempty" json:"m,omitempty"`                             // default 16
	EfConstruction int    `bson:"ef_construction,omitempty" json:"ef_construction,omitempty"` // default 128
}

// IndexSpec defines an industrial v2 index (B-Tree UNIQUE/composite/covering/multikey/partial/TTL, Full-Text BM25, or Vector HNSW).
type IndexSpec struct {
	ID                  uint32                `bson:"id,omitempty" json:"id,omitempty"`
	Name                string                `bson:"name,omitempty" json:"name,omitempty"`
	Type                string                `bson:"type,omitempty" json:"type,omitempty"` // "btree" (default) | "fulltext" | "vector"
	Fields              []IndexFieldSpec      `bson:"fields" json:"fields"`
	Unique              bool                  `bson:"unique,omitempty" json:"unique,omitempty"`
	UniqueNullsDistinct *bool                 `bson:"unique_nulls_distinct,omitempty" json:"unique_nulls_distinct,omitempty"`
	PartialFilter       map[string]any        `bson:"partial_filter,omitempty" json:"partial_filter,omitempty"`
	TTLSeconds          int64                 `bson:"ttl_seconds,omitempty" json:"ttl_seconds,omitempty"`
	Include             []string              `bson:"include,omitempty" json:"include,omitempty"`
	Multikey            bool                  `bson:"multikey,omitempty" json:"multikey,omitempty"`
	HasCI               bool                  `bson:"has_ci,omitempty" json:"has_ci,omitempty"`
	FullText            *FullTextIndexOptions `bson:"fulltext,omitempty" json:"fulltext,omitempty"`
	Vector              *VectorIndexOptions   `bson:"vector,omitempty" json:"vector,omitempty"`
	State               string                `bson:"state,omitempty" json:"state,omitempty"`
	CreatedAt           time.Time             `bson:"created_at,omitempty" json:"created_at,omitempty"`
}

// PropertySchema defines validation constraints on a document property.
type PropertySchema struct {
	Type       string   `bson:"type,omitempty" json:"type,omitempty"`
	Min        *float64 `bson:"min,omitempty" json:"min,omitempty"`
	Max        *float64 `bson:"max,omitempty" json:"max,omitempty"`
	Enum       []any    `bson:"enum,omitempty" json:"enum,omitempty"`
	Dimensions int      `bson:"dimensions,omitempty" json:"dimensions,omitempty"`
}

// CollectionSchema configures optional BSON document validation on a collection.
type CollectionSchema struct {
	Mode                 string                    `bson:"mode,omitempty" json:"mode,omitempty"` // "strict" | "warn"
	Required             []string                  `bson:"required,omitempty" json:"required,omitempty"`
	Properties           map[string]PropertySchema `bson:"properties,omitempty" json:"properties,omitempty"`
	AdditionalProperties *bool                     `bson:"additional_properties,omitempty" json:"additional_properties,omitempty"`
}

// TxOptions configures extended Snapshot Isolation transactions (BeginEx).
type TxOptions struct {
	ReadOnly      bool  `bson:"read_only,omitempty" json:"read_only,omitempty"`
	TimeoutMs     int64 `bson:"timeout_ms,omitempty" json:"timeout_ms,omitempty"`
	MaxWriteBytes int64 `bson:"max_write_bytes,omitempty" json:"max_write_bytes,omitempty"`
}

// RunInTxOptions configures automatic retries on ErrMVCCConflict for Client.RunInTx.
type RunInTxOptions struct {
	TxOptions
	MaxRetries  int           // Default 5
	BaseBackoff time.Duration // Default 10ms
}

// TokenResult is returned by Client.IssueAuthToken.
type TokenResult struct {
	Token     string    `bson:"token" json:"token"`
	Username  string    `bson:"username" json:"username"`
	ExpiresAt time.Time `bson:"expires_at" json:"expires_at"`
}

// AnalyzeResult is returned by Client.CollectionAnalyze.
type AnalyzeResult struct {
	Collection        string `bson:"collection" json:"collection"`
	AnalyzedIndexes   int    `bson:"analyzed_indexes" json:"analyzed_indexes"`
	EstimatedDocCount int64  `bson:"estimated_doc_count" json:"estimated_doc_count"`
}

// ClientOptions configures connection pooling, TLS hardening, Fast-Auth tokens, Serverless lifecycle, and network timeouts for Client.
type ClientOptions struct {
	Host               string
	Port               int
	Username           string
	Password           string
	Token              string // Optional Fast-Auth HMAC session token (uses CmdAuthToken instead of Username/Password)
	Database           string // Optional target database/namespace announced during CmdHello
	ServerCertPath     string
	ServerCertPEM      []byte
	ServerName         string
	InsecureSkipVerify bool
	TLSConfig          *tls.Config
	PoolSize           int
	MinPoolSize        int           // Connections eagerly opened on Connect (default 1; 0 when LazyConnect is true)
	LazyConnect        bool          // When true, Connect validates config/TLS without opening sockets until first operation
	MaxIdleTime        time.Duration // Evicts pooled idle connections unused longer than this duration (default 60s; <0 disables)
	WakeRetryAttempts  int           // Bounded retries on ERR_ENDPOINT_WAKING during dial/handshake (default 3; <0 disables)

	DialTimeout    time.Duration
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	AcquireTimeout time.Duration
	ReadPreference ReadPreference // Default ReadPrimary ("primary")
}

// String returns a redacted representation of ClientOptions without exposing Password or Token.
func (o ClientOptions) String() string {
	return fmt.Sprintf("ClientOptions{Host:%q, Port:%d, Database:%q, Username:%q, Password:<redacted>, TokenPresent:%v, PoolSize:%d, LazyConnect:%v, InsecureSkipVerify:%v}",
		o.Host, o.Port, o.Database, o.Username, o.Token != "", o.PoolSize, o.LazyConnect, o.InsecureSkipVerify)
}

// =========================================================================
// ATOMIC IN-PLACE UPDATE OPERATORS & MUTATE TYPES (v2.2+)
// =========================================================================

// MutateOptions configures atomic single-RTT conditional updates or upserts (CollectionItemMutate).
type MutateOptions struct {
	Condition      map[string]any `bson:"condition,omitempty" json:"condition,omitempty"`
	Upsert         bool           `bson:"upsert,omitempty" json:"upsert,omitempty"`
	ReturnDocument string         `bson:"return_document,omitempty" json:"return_document,omitempty"` // "after" (default), "before", "none"
}

// MutateResult describes the outcome of CollectionItemMutate.
type MutateResult struct {
	Matched     bool
	Modified    bool
	Upserted    bool
	Exists      bool
	Key         string
	CommitLSN   uint64
	RawDocument []byte
	Response    *CommandResponse
}

// Value unmarshals the returned document BSON (if any) into v.
func (r *MutateResult) Value(v any) error {
	if r == nil || len(r.RawDocument) == 0 {
		return ErrNoData
	}
	return bson.Unmarshal(r.RawDocument, v)
}

// UpdateOps is a fluent builder for LunaDB v2.2+ atomic in-place update operators
// ($inc, $set, $unset, $min, $max, $push, $addToSet, $pull).
type UpdateOps struct {
	ops map[string]map[string]any
}

// NewUpdateOps initializes a fluent atomic update builder.
func NewUpdateOps() *UpdateOps {
	return &UpdateOps{ops: make(map[string]map[string]any)}
}

// Update is a shorthand alias for NewUpdateOps.
func Update() *UpdateOps {
	return NewUpdateOps()
}

func (u *UpdateOps) ensureOp(op string) map[string]any {
	if u.ops == nil {
		u.ops = make(map[string]map[string]any)
	}
	m, ok := u.ops[op]
	if !ok {
		m = make(map[string]any)
		u.ops[op] = m
	}
	return m
}

// Set assigns value to field (supports dot-notation such as "profile.name").
func (u *UpdateOps) Set(field string, value any) *UpdateOps {
	u.ensureOp("$set")[field] = value
	return u
}

// Unset removes one or more fields (supports dot-notation).
func (u *UpdateOps) Unset(fields ...string) *UpdateOps {
	m := u.ensureOp("$unset")
	for _, f := range fields {
		m[f] = int32(1)
	}
	return u
}

// Inc atomically increments field by delta (int32, int64, or float64).
func (u *UpdateOps) Inc(field string, delta any) *UpdateOps {
	u.ensureOp("$inc")[field] = delta
	return u
}

// Min updates field only if value is strictly less than the current value.
func (u *UpdateOps) Min(field string, value any) *UpdateOps {
	u.ensureOp("$min")[field] = value
	return u
}

// Max updates field only if value is strictly greater than the current value.
func (u *UpdateOps) Max(field string, value any) *UpdateOps {
	u.ensureOp("$max")[field] = value
	return u
}

// Push appends value to an array field.
func (u *UpdateOps) Push(field string, value any) *UpdateOps {
	u.ensureOp("$push")[field] = value
	return u
}

// PushEach appends multiple values to an array field with an optional $slice cap (negative keeps last |N|).
func (u *UpdateOps) PushEach(field string, values []any, slice ...int) *UpdateOps {
	mod := map[string]any{"$each": values}
	if len(slice) > 0 {
		mod["$slice"] = slice[0]
	}
	u.ensureOp("$push")[field] = mod
	return u
}

// AddToSet appends value to an array field only if an equivalent BSON value is not already present.
func (u *UpdateOps) AddToSet(field string, value any) *UpdateOps {
	u.ensureOp("$addToSet")[field] = value
	return u
}

// AddToSetEach appends each distinct non-present value to an array field.
func (u *UpdateOps) AddToSetEach(field string, values []any) *UpdateOps {
	u.ensureOp("$addToSet")[field] = map[string]any{"$each": values}
	return u
}

// Pull removes all array elements matching value or predicate (e.g. map[string]any{"$lte": 0}).
func (u *UpdateOps) Pull(field string, valueOrPredicate any) *UpdateOps {
	u.ensureOp("$pull")[field] = valueOrPredicate
	return u
}

// Build returns the raw operator map ready for BSON or JSON serialization.
func (u *UpdateOps) Build() map[string]any {
	out := make(map[string]any, len(u.ops))
	for k, v := range u.ops {
		cp := make(map[string]any, len(v))
		for fk, fv := range v {
			cp[fk] = fv
		}
		out[k] = cp
	}
	return out
}

func (u UpdateOps) MarshalBSON() ([]byte, error) {
	return bson.Marshal(u.Build())
}

func (u UpdateOps) MarshalJSON() ([]byte, error) {
	return json.Marshal(u.Build())
}

// =========================================================================
// CHANGE STREAMS / CDC TYPES (v2.2+)
// =========================================================================

// WatchOptions configures a real-time Change Stream subscription (Client.Watch / httpclient.Client.Watch).
type WatchOptions struct {
	Collections  []string `bson:"collections,omitempty" json:"collections,omitempty"`
	Operations   []string `bson:"operations,omitempty" json:"operations,omitempty"`     // "insert", "update", "delete", "collection_drop"
	ResumeAfter  string   `bson:"resume_after,omitempty" json:"resume_after,omitempty"` // deterministic "v1:<cluster12>:<term16hex>:<lsn16hex>:<op4hex>"
	StartAtLSN   uint64   `bson:"start_at_lsn,omitempty" json:"start_at_lsn,omitempty"`
	FullDocument string   `bson:"full_document,omitempty" json:"full_document,omitempty"` // "default", "always", "omit"
	HeartbeatMs  int64    `bson:"heartbeat_ms,omitempty" json:"heartbeat_ms,omitempty"`
	MaxAwaitMs   int64    `bson:"max_await_ms,omitempty" json:"max_await_ms,omitempty"`
}

// UpdateDescription lists modified and removed fields on an "update" ChangeEvent.
type UpdateDescription struct {
	UpdatedFields map[string]any `bson:"updated_fields,omitempty" json:"updated_fields,omitempty"`
	RemovedFields []string       `bson:"removed_fields,omitempty" json:"removed_fields,omitempty"`
}

// ChangeEvent represents a typed WAL change event emitted by LunaDB Change Streams.
type ChangeEvent struct {
	ID                string             `bson:"id" json:"id"`
	OperationType     string             `bson:"operation_type" json:"operation_type"`
	ClusterID         string             `bson:"cluster_id" json:"cluster_id"`
	Term              uint64             `bson:"term" json:"term"`
	LSN               uint64             `bson:"lsn" json:"lsn"`
	Timestamp         string             `bson:"timestamp" json:"timestamp"`
	Collection        string             `bson:"collection" json:"collection"`
	DocumentKey       string             `bson:"document_key,omitempty" json:"document_key,omitempty"`
	FullDocument      map[string]any     `bson:"full_document,omitempty" json:"full_document,omitempty"`
	UpdateDescription *UpdateDescription `bson:"update_description,omitempty" json:"update_description,omitempty"`
}

// =========================================================================
// NATIVE INCREMENTAL ROLLUPS (v3.2+, NSRollup = 0x08)
// =========================================================================

// RollupMetricSpec defines one aggregated metric inside a native incremental rollup.
type RollupMetricSpec struct {
	Alias string `bson:"alias" json:"alias"`
	Func  string `bson:"func" json:"func"`   // "count" | "sum" | "avg" | "min" | "max"
	Field string `bson:"field" json:"field"` // "*" (for count) or dot-delimited field path
}

// RollupSpec defines a synchronous ACID materialized rollup stored in NSRollup (0x08).
type RollupSpec struct {
	ID                  uint32             `bson:"id,omitempty" json:"id,omitempty"`
	Name                string             `bson:"name" json:"name"`
	GroupBy             []string           `bson:"group_by,omitempty" json:"group_by,omitempty"`
	Metrics             []RollupMetricSpec `bson:"metrics" json:"metrics"`
	PartialFilter       map[string]any     `bson:"partial_filter,omitempty" json:"partial_filter,omitempty"`
	SupportIndexIDs     map[string]uint32  `bson:"support_index_ids,omitempty" json:"support_index_ids,omitempty"`
	OwnedSupportIndexes []string           `bson:"owned_support_indexes,omitempty" json:"owned_support_indexes,omitempty"`
	State               string             `bson:"state,omitempty" json:"state,omitempty"` // "building" | "ready"
	CreatedAt           time.Time          `bson:"created_at,omitempty" json:"created_at,omitempty"`
}

// RollupQueryRequest configures post-filtering, HAVING, ordering, pagination, and causal reads over a rollup.
type RollupQueryRequest struct {
	Filter         map[string]any  `bson:"filter,omitempty" json:"filter,omitempty"`
	Having         map[string]any  `bson:"having,omitempty" json:"having,omitempty"`
	OrderBy        []OrderByClause `bson:"order_by,omitempty" json:"order_by,omitempty"`
	Limit          *int            `bson:"limit,omitempty" json:"limit,omitempty"`
	Offset         int             `bson:"offset,omitempty" json:"offset,omitempty"`
	MinLSN         uint64          `bson:"min_lsn,omitempty" json:"min_lsn,omitempty"`
	ReadPreference ReadPreference  `bson:"read_preference,omitempty" json:"read_preference,omitempty"`
}
