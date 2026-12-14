package client

import (
	"errors"
	"fmt"
	"strings"
)

var (
	// ErrClientClosed is returned when an operation is attempted on a closed Client.
	ErrClientClosed = errors.New("lunadb: client is closed")
	// ErrClientNotConnected is returned when an operation is attempted before Connect succeeds.
	ErrClientNotConnected = errors.New("lunadb: client is not connected")
	// ErrTxClosed is returned when an operation is attempted on a committed or rolled-back Tx.
	ErrTxClosed = errors.New("lunadb: transaction is already closed")
	// ErrAuthFailed is returned when authentication with the server fails.
	ErrAuthFailed = errors.New("lunadb: authentication failed")
	// ErrInvalidCredentials is returned when client credentials violate server constraints.
	ErrInvalidCredentials = errors.New("lunadb: invalid credentials")
	// ErrPayloadTooLarge is returned when a request or response exceeds protocol frame limits.
	ErrPayloadTooLarge = errors.New("lunadb: payload exceeds protocol limit")
	// ErrProtocol is returned when a response violates wire framing rules.
	ErrProtocol = errors.New("lunadb: protocol framing error")
	// ErrNoData is returned when decoding an empty server response payload.
	ErrNoData = errors.New("lunadb: no data to decode")

	// Protocol v2 structured server sentinel errors (matchable via errors.Is).
	ErrMVCCConflict      = errors.New("lunadb: mvcc write-write conflict")
	ErrUniqueViolation   = errors.New("lunadb: unique index constraint violation")
	ErrSchemaViolation   = errors.New("lunadb: collection schema validation failed")
	ErrReadOnlyReplica   = errors.New("lunadb: node is a read-only replica")
	ErrResourceExhausted = errors.New("lunadb: query or transaction resource budget exceeded")
	ErrTimeout           = errors.New("lunadb: server operation timed out")
	ErrDiskFull          = errors.New("lunadb: server free disk space below safety watermark")
	ErrKeyExists         = errors.New("lunadb: key already exists")
	ErrReadOnlyTx        = errors.New("lunadb: cannot write inside a read-only transaction")

	// Protocol v2.1 Open Core & Serverless sentinel errors (matchable via errors.Is).
	ErrQuotaExceeded   = errors.New("lunadb: tenant resource quota exceeded")
	ErrRateLimited     = errors.New("lunadb: tenant operation rate limit exceeded")
	ErrTenantSuspended = errors.New("lunadb: tenant instance is suspended")
	ErrEndpointWaking  = errors.New("lunadb: database endpoint is waking up")
	ErrFencedPrimary   = errors.New("lunadb: primary lease expired or fenced")

	// Protocol v2.2 Atomic Update Operator sentinel errors (matchable via errors.Is).
	ErrInvalidUpdateOp   = errors.New("lunadb: invalid atomic update operator or conflicting paths")
	ErrInvalidUpdatePath = errors.New("lunadb: invalid or non-object intermediate update path")
	ErrTypeMismatch      = errors.New("lunadb: BSON type mismatch for update operator")
	ErrNumericOverflow   = errors.New("lunadb: numeric overflow in atomic update")
	ErrImmutableField    = errors.New("lunadb: cannot mutate immutable system field")

	// Protocol v2.2 / v3.0 Change Stream & Causal Read sentinel errors (matchable via errors.Is).
	ErrResumeTokenExpired = errors.New("lunadb: change stream resume token expired or invalid")
	ErrReplicaLagExceeded = errors.New("lunadb: replica lag exceeded causal min_lsn wait budget")
)

// Protocol v2 / v2.1 / v2.2 structured error code strings returned by LunaDB v2.0+.
const (
	ErrCodeMVCCConflict      = "ERR_MVCC_CONFLICT"
	ErrCodeUniqueViolation   = "ERR_UNIQUE_VIOLATION"
	ErrCodeSchemaViolation   = "ERR_SCHEMA_VIOLATION"
	ErrCodeTimeout           = "ERR_TIMEOUT"
	ErrCodeResourceExhausted = "ERR_RESOURCE_EXHAUSTED"
	ErrCodeReadOnlyReplica   = "ERR_READ_ONLY_REPLICA"
	ErrCodeDiskFull          = "ERR_DISK_FULL"
	ErrCodeKeyExists         = "ERR_KEY_EXISTS"
	ErrCodeReadOnlyTx        = "ERR_READ_ONLY_TX"
	ErrCodeAuthInvalid       = "ERR_AUTH_INVALID"
	ErrCodeQuotaExceeded     = "ERR_QUOTA_EXCEEDED"
	ErrCodeRateLimited       = "ERR_RATE_LIMITED"
	ErrCodeTenantSuspended   = "ERR_TENANT_SUSPENDED"
	ErrCodeEndpointWaking    = "ERR_ENDPOINT_WAKING"
	ErrCodeFencedPrimary     = "ERR_FENCED_PRIMARY"
	ErrCodeInvalidUpdateOp   = "ERR_INVALID_UPDATE_OP"
	ErrCodeInvalidUpdatePath = "ERR_INVALID_UPDATE_PATH"
	ErrCodeTypeMismatch      = "ERR_TYPE_MISMATCH"
	ErrCodeNumericOverflow    = "ERR_NUMERIC_OVERFLOW"
	ErrCodeImmutableField     = "ERR_IMMUTABLE_FIELD"
	ErrCodeResumeTokenExpired = "ERR_RESUME_TOKEN_EXPIRED"
	ErrCodeReplicaLagExceeded = "ERR_REPLICA_LAG_EXCEEDED"
)

// ServerError represents a non-OK logical status returned by the LunaDB server,
// including optional Protocol v2 structured error metadata.
type ServerError struct {
	StatusCode byte
	Status     string
	Message    string
	Code       string
	Retryable  bool
	Details    map[string]any
}

func (e *ServerError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Code != "" {
		return fmt.Sprintf("%s [%s]: %s", e.Status, e.Code, e.Message)
	}
	return fmt.Sprintf("%s: %s", e.Status, e.Message)
}

// Unwrap maps structured error codes (or message fallbacks) to typed sentinel errors for errors.Is().
func (e *ServerError) Unwrap() error {
	if e == nil {
		return nil
	}
	switch e.Code {
	case ErrCodeMVCCConflict:
		return ErrMVCCConflict
	case ErrCodeUniqueViolation:
		return ErrUniqueViolation
	case ErrCodeSchemaViolation:
		return ErrSchemaViolation
	case ErrCodeReadOnlyReplica:
		return ErrReadOnlyReplica
	case ErrCodeResourceExhausted:
		return ErrResourceExhausted
	case ErrCodeTimeout:
		return ErrTimeout
	case ErrCodeDiskFull:
		return ErrDiskFull
	case ErrCodeKeyExists:
		return ErrKeyExists
	case ErrCodeReadOnlyTx:
		return ErrReadOnlyTx
	case ErrCodeAuthInvalid:
		return ErrAuthFailed
	case ErrCodeQuotaExceeded:
		return ErrQuotaExceeded
	case ErrCodeRateLimited:
		return ErrRateLimited
	case ErrCodeTenantSuspended:
		return ErrTenantSuspended
	case ErrCodeEndpointWaking:
		return ErrEndpointWaking
	case ErrCodeFencedPrimary:
		return ErrFencedPrimary
	case ErrCodeInvalidUpdateOp:
		return ErrInvalidUpdateOp
	case ErrCodeInvalidUpdatePath:
		return ErrInvalidUpdatePath
	case ErrCodeTypeMismatch:
		return ErrTypeMismatch
	case ErrCodeNumericOverflow:
		return ErrNumericOverflow
	case ErrCodeImmutableField:
		return ErrImmutableField
	case ErrCodeResumeTokenExpired:
		return ErrResumeTokenExpired
	case ErrCodeReplicaLagExceeded:
		return ErrReplicaLagExceeded
	}
	// Fallback matching for plain text messages
	msg := strings.ToLower(e.Message)
	switch {
	case strings.Contains(msg, "mvcc write-write conflict"):
		return ErrMVCCConflict
	case strings.Contains(msg, "unique index constraint violation"):
		return ErrUniqueViolation
	case strings.Contains(msg, "schema validation failed"):
		return ErrSchemaViolation
	case strings.Contains(msg, "read-only replica"):
		return ErrReadOnlyReplica
	case strings.Contains(msg, "quota exceeded"):
		return ErrQuotaExceeded
	case strings.Contains(msg, "rate limit exceeded"):
		return ErrRateLimited
	case strings.Contains(msg, "suspended"):
		return ErrTenantSuspended
	case strings.Contains(msg, "waking"):
		return ErrEndpointWaking
	case strings.Contains(msg, "lease expired or fenced"):
		return ErrFencedPrimary
	case strings.Contains(msg, "already exists"):
		return ErrKeyExists
	}
	return nil
}

// Helper predicates on *ServerError for ergonomic v2.1 error inspection.
func (e *ServerError) IsQuotaExceeded() bool   { return e != nil && e.Code == ErrCodeQuotaExceeded }
func (e *ServerError) IsRateLimited() bool     { return e != nil && e.Code == ErrCodeRateLimited }
func (e *ServerError) IsTenantSuspended() bool { return e != nil && e.Code == ErrCodeTenantSuspended }
func (e *ServerError) IsEndpointWaking() bool  { return e != nil && e.Code == ErrCodeEndpointWaking }
func (e *ServerError) IsFencedPrimary() bool   { return e != nil && e.Code == ErrCodeFencedPrimary }
func (e *ServerError) IsMVCCConflict() bool       { return e != nil && e.Code == ErrCodeMVCCConflict }
func (e *ServerError) IsUniqueViolation() bool    { return e != nil && e.Code == ErrCodeUniqueViolation }
func (e *ServerError) IsReplicaLagExceeded() bool { return e != nil && e.Code == ErrCodeReplicaLagExceeded }
