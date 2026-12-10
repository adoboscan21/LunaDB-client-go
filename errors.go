package client

import (
	"errors"
	"fmt"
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
)

// ServerError represents a non-OK logical status returned by the LunaDB server.
type ServerError struct {
	StatusCode byte
	Status     string
	Message    string
}

func (e *ServerError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s: %s", e.Status, e.Message)
}
