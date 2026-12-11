package client

import (
	"crypto/tls"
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

// OrderByClause defines a sorting criterion for CollectionQuery.
type OrderByClause struct {
	Field     string `bson:"field"`
	Direction string `bson:"direction"` // "asc" or "desc"
}

// LookupClause defines a 1-to-N join between collections.
// The server always populates the target field "as" with an array of matched documents ([]bson.M).
type LookupClause struct {
	FromCollection string `bson:"from"`
	LocalField     string `bson:"localField"`
	ForeignField   string `bson:"foreignField"`
	As             string `bson:"as"`
}

// Aggregation defines a typed aggregation specification usable inside Query.Aggregations.
type Aggregation struct {
	Func  string `bson:"func"`  // "sum", "avg", "min", "max", "count"
	Field string `bson:"field"` // Field name or "*" for count
}

// UpdateManyItem represents a single entry in CollectionItemUpdateMany payloads.
type UpdateManyItem struct {
	ID    string `bson:"_id"`
	Patch any    `bson:"patch"`
}

// Query defines a structured query executed server-side on a collection.
type Query struct {
	Filter       map[string]any  `bson:"filter,omitempty"`
	OrderBy      []OrderByClause `bson:"order_by,omitempty"`
	Limit        *int            `bson:"limit,omitempty"`
	Offset       int             `bson:"offset,omitempty"`
	Count        bool            `bson:"count,omitempty"`
	Aggregations map[string]any  `bson:"aggregations,omitempty"`
	GroupBy      []string        `bson:"group_by,omitempty"`
	Having       map[string]any  `bson:"having,omitempty"`
	Distinct     string          `bson:"distinct,omitempty"`
	Projection   []string        `bson:"projection,omitempty"`
	Lookups      []LookupClause  `bson:"lookups,omitempty"`
	Explain      bool            `bson:"explain,omitempty"`
	AfterCursor  string          `bson:"after_cursor,omitempty"`
	MaxTimeMs    int64           `bson:"max_time_ms,omitempty"`
	AllowDiskUse bool            `bson:"allow_disk_use,omitempty"`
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

// IndexSpec defines an industrial v2 index (UNIQUE, composite ASC/DESC, covering, multikey, partial, TTL).
type IndexSpec struct {
	ID                  uint32           `bson:"id,omitempty" json:"id,omitempty"`
	Name                string           `bson:"name,omitempty" json:"name,omitempty"`
	Fields              []IndexFieldSpec `bson:"fields" json:"fields"`
	Unique              bool             `bson:"unique,omitempty" json:"unique,omitempty"`
	UniqueNullsDistinct *bool            `bson:"unique_nulls_distinct,omitempty" json:"unique_nulls_distinct,omitempty"`
	PartialFilter       map[string]any   `bson:"partial_filter,omitempty" json:"partial_filter,omitempty"`
	TTLSeconds          int64            `bson:"ttl_seconds,omitempty" json:"ttl_seconds,omitempty"`
	Include             []string         `bson:"include,omitempty" json:"include,omitempty"`
	Multikey            bool             `bson:"multikey,omitempty" json:"multikey,omitempty"`
	HasCI               bool             `bson:"has_ci,omitempty" json:"has_ci,omitempty"`
	State               string           `bson:"state,omitempty" json:"state,omitempty"`
}

// PropertySchema defines validation constraints on a document property.
type PropertySchema struct {
	Type string   `bson:"type,omitempty" json:"type,omitempty"`
	Min  *float64 `bson:"min,omitempty" json:"min,omitempty"`
	Max  *float64 `bson:"max,omitempty" json:"max,omitempty"`
	Enum []any    `bson:"enum,omitempty" json:"enum,omitempty"`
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
}

// String returns a redacted representation of ClientOptions without exposing Password or Token.
func (o ClientOptions) String() string {
	return fmt.Sprintf("ClientOptions{Host:%q, Port:%d, Database:%q, Username:%q, Password:<redacted>, TokenPresent:%v, PoolSize:%d, LazyConnect:%v, InsecureSkipVerify:%v}",
		o.Host, o.Port, o.Database, o.Username, o.Token != "", o.PoolSize, o.LazyConnect, o.InsecureSkipVerify)
}
