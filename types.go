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

// Err converts a non-OK response into a typed *ServerError, returning nil if OK.
func (r *CommandResponse) Err() error {
	if r == nil {
		return ErrProtocol
	}
	if r.OK() {
		return nil
	}
	return &ServerError{
		StatusCode: r.StatusCode,
		Status:     r.Status,
		Message:    r.Message,
	}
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
}

// ClientOptions configures connection pooling, TLS hardening, and network timeouts for Client.
type ClientOptions struct {
	Host               string
	Port               int
	Username           string
	Password           string
	ServerCertPath     string
	ServerCertPEM      []byte
	ServerName         string
	InsecureSkipVerify bool
	TLSConfig          *tls.Config
	PoolSize           int

	DialTimeout    time.Duration
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	AcquireTimeout time.Duration
}

// String returns a redacted representation of ClientOptions without exposing Password.
func (o ClientOptions) String() string {
	return fmt.Sprintf("ClientOptions{Host:%q, Port:%d, Username:%q, Password:<redacted>, PoolSize:%d, InsecureSkipVerify:%v}",
		o.Host, o.Port, o.Username, o.PoolSize, o.InsecureSkipVerify)
}
