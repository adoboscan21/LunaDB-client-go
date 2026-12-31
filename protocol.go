package client

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/bson"
)

// Protocol CommandType opcodes (1..27) matching LunaDB internal/protocol/protocol.go.
const (
	// Collection Management Commands
	cmdCollectionCreate byte = 1
	cmdCollectionDelete byte = 2
	cmdCollectionList   byte = 3
	// opcode 4 reserved (removed legacy cmdCollectionIndexCreate)
	cmdCollectionIndexDelete byte = 5
	cmdCollectionIndexList   byte = 6

	// Collection Item Commands
	cmdCollectionItemSet        byte = 7
	cmdCollectionItemSetMany    byte = 8
	cmdCollectionItemGet        byte = 9
	cmdCollectionItemDelete     byte = 10
	cmdCollectionItemList       byte = 11
	cmdCollectionQuery          byte = 12
	cmdCollectionItemDeleteMany byte = 13
	// opcode 14 reserved (removed legacy cmdCollectionItemUpdate)
	cmdCollectionItemUpdateMany byte = 15
	cmdCollectionUpdateWhere    byte = 16
	cmdCollectionDeleteWhere    byte = 17

	// Authentication Commands
	cmdAuthenticate       byte = 18
	cmdChangeUserPassword byte = 19

	// User Management Commands
	cmdUserCreate byte = 20
	cmdUserUpdate byte = 21
	cmdUserDelete byte = 22

	// Admin Commands
	cmdBackup  byte = 23
	cmdRestore byte = 24

	// Transaction Commands
	// opcode 25 reserved (removed legacy cmdBegin)
	cmdCommit   byte = 26
	cmdRollback byte = 27

	// Protocol v3 Canonical Commands (28..39)
	cmdHello                byte = 28
	cmdIndexCreateEx        byte = 29
	cmdCollectionSchemaSet  byte = 30
	cmdCollectionSchemaGet  byte = 31
	cmdBeginEx              byte = 32
	cmdAuthToken            byte = 33
	cmdTokenIssue           byte = 34
	cmdAnalyze              byte = 35
	cmdCompact              byte = 36
	cmdCollectionItemMutate  byte = 38
	cmdWatch                 byte = 39
	cmdCollectionItemGetMany byte = 40
	cmdRollupCreate          byte = 41
	cmdRollupList            byte = 42
	cmdRollupDelete          byte = 43
	cmdRollupQuery           byte = 44

	// Watch server->client sub-frame kinds
	watchFrameEvent     byte = 1
	watchFrameHeartbeat byte = 2
	watchFrameEnd       byte = 3
)

// Server ResponseStatus codes (1..6) matching LunaDB internal/protocol/protocol.go.
const (
	StatusOK           byte = 1
	StatusNotFound     byte = 2
	StatusError        byte = 3
	StatusBadCommand   byte = 4
	StatusUnauthorized byte = 5
	StatusBadRequest   byte = 6
)

// Protocol safety bounds mirroring LunaDB internal/protocol/protocol.go and internal/handler/auth.go.
const (
	MaxAuthFieldLen        uint32 = 1024
	MaxTokenFieldLen       uint32 = 4096
	MaxBcryptPasswordBytes int    = 72
	MaxStringLen           uint32 = 32 * 1024 * 1024  // 32 MB
	MaxBytesLen            uint32 = 64 * 1024 * 1024  // 64 MB
	MaxDeleteKeysCount     uint32 = 65000             // 65k keys per DELETE_MANY (aligned with server CDC TailOpIdx < 65535)
	MaxMGetKeys            uint32 = 10000             // 10k keys per MGET
	MaxTotalPayloadLen     int    = 160 * 1024 * 1024 // 160 MB total frame safety bound
	preallocChunkCap       uint32 = 4096
)

var byteOrder = binary.LittleEndian

func getStatusString(status byte) string {
	switch status {
	case StatusOK:
		return "OK"
	case StatusNotFound:
		return "NOT_FOUND"
	case StatusError:
		return "ERROR"
	case StatusBadCommand:
		return "BAD_COMMAND"
	case StatusUnauthorized:
		return "UNAUTHORIZED"
	case StatusBadRequest:
		return "BAD_REQUEST"
	default:
		return "UNKNOWN_STATUS"
	}
}

func isPoolGenerationEvictionCode(code string) bool {
	return code == ErrCodeFencedPrimary ||
		code == ErrCodeTenantSuspended ||
		code == ErrCodeEndpointWaking
}

func responseStructuredCode(resp *CommandResponse) string {
	if resp == nil || resp.OK() || len(resp.RawData) == 0 {
		return ""
	}
	val, err := bson.Raw(resp.RawData).LookupErr("code")
	if err != nil {
		return ""
	}
	code, ok := val.StringValueOK()
	if !ok {
		return ""
	}
	return code
}

func responseRequiresPoolEviction(resp *CommandResponse) bool {
	return isPoolGenerationEvictionCode(responseStructuredCode(resp))
}

// serverWillCloseConnection reports whether the LunaDB server closes (or must not reuse) the TCP/TLS socket
// immediately after transmitting this response (protocol framing error, unknown command,
// pre-auth violation, session invalidation, fenced primary, suspended tenant, or waking endpoint).
func serverWillCloseConnection(resp *CommandResponse) bool {
	if resp == nil {
		return true
	}
	if resp.StatusCode == StatusBadCommand {
		return true
	}
	if resp.StatusCode == StatusUnauthorized {
		if strings.Contains(resp.Message, "Session invalidated") ||
			strings.Contains(resp.Message, "Please authenticate first") {
			return true
		}
	}
	if responseRequiresPoolEviction(resp) {
		return true
	}
	return false
}

func checkUint32Limit(length int, maxAllowed uint32, label string) (uint32, error) {
	if length < 0 || uint64(length) > uint64(math.MaxUint32) || uint64(length) > uint64(maxAllowed) {
		return 0, fmt.Errorf("%w: %s length (%d bytes) exceeds maximum allowed limit (%d bytes)",
			ErrPayloadTooLarge, label, length, maxAllowed)
	}
	return uint32(length), nil
}

const maxPooledFrameBufCap = 64 * 1024

var frameBuilderPool = sync.Pool{
	New: func() any {
		fb := &frameBuilder{}
		fb.buf.Grow(128)
		return fb
	},
}

type frameBuilder struct {
	buf bytes.Buffer
}

func acquireFrameBuilder(cmd byte, fn func(fb *frameBuilder) error) (*frameBuilder, error) {
	fb := frameBuilderPool.Get().(*frameBuilder)
	fb.buf.Reset()
	_ = fb.buf.WriteByte(cmd)
	if fn != nil {
		if err := fn(fb); err != nil {
			releaseFrameBuilder(fb)
			return nil, err
		}
	}
	if fb.buf.Len() > MaxTotalPayloadLen {
		n := fb.buf.Len()
		releaseFrameBuilder(fb)
		return nil, fmt.Errorf("%w: frame size (%d bytes) exceeds maximum allowed limit (%d bytes)",
			ErrPayloadTooLarge, n, MaxTotalPayloadLen)
	}
	return fb, nil
}

func releaseFrameBuilder(fb *frameBuilder) {
	if fb == nil {
		return
	}
	if fb.buf.Cap() > maxPooledFrameBufCap {
		return
	}
	fb.buf.Reset()
	frameBuilderPool.Put(fb)
}

func (fb *frameBuilder) checkTotalBudget(additional int) error {
	if additional < 0 || fb.buf.Len()+additional > MaxTotalPayloadLen {
		return fmt.Errorf("%w: frame size exceeds maximum allowed limit (%d bytes)", ErrPayloadTooLarge, MaxTotalPayloadLen)
	}
	return nil
}

func (fb *frameBuilder) writeStringWithMax(s string, maxAllowed uint32, label string) error {
	uLen, err := checkUint32Limit(len(s), maxAllowed, label)
	if err != nil {
		return err
	}
	if err := fb.checkTotalBudget(4 + len(s)); err != nil {
		return err
	}
	var lenBytes [4]byte
	byteOrder.PutUint32(lenBytes[:], uLen)
	_, _ = fb.buf.Write(lenBytes[:])
	_, _ = fb.buf.WriteString(s)
	return nil
}

func (fb *frameBuilder) writeString(s string) error {
	return fb.writeStringWithMax(s, MaxStringLen, "string")
}

func (fb *frameBuilder) writeAuthString(s, label string) error {
	return fb.writeStringWithMax(s, MaxAuthFieldLen, label)
}

func (fb *frameBuilder) writeBytes(b []byte) error {
	uLen, err := checkUint32Limit(len(b), MaxBytesLen, "payload")
	if err != nil {
		return err
	}
	if err := fb.checkTotalBudget(4 + len(b)); err != nil {
		return err
	}
	var lenBytes [4]byte
	byteOrder.PutUint32(lenBytes[:], uLen)
	_, _ = fb.buf.Write(lenBytes[:])
	_, _ = fb.buf.Write(b)
	return nil
}

func (fb *frameBuilder) writeUint32(v uint32) error {
	if err := fb.checkTotalBudget(4); err != nil {
		return err
	}
	var b [4]byte
	byteOrder.PutUint32(b[:], v)
	_, _ = fb.buf.Write(b[:])
	return nil
}

func (fb *frameBuilder) writeKeysSlice(keys []string) error {
	return fb.writeKeysSliceWithMax(keys, MaxDeleteKeysCount, "delete keys count")
}

func (fb *frameBuilder) writeMGetKeysSlice(keys []string) error {
	return fb.writeKeysSliceWithMax(keys, MaxMGetKeys, "mget keys count")
}

func (fb *frameBuilder) writeKeysSliceWithMax(keys []string, maxCount uint32, label string) error {
	count, err := checkUint32Limit(len(keys), maxCount, label)
	if err != nil {
		return err
	}
	if err := fb.checkTotalBudget(4); err != nil {
		return err
	}
	var countBytes [4]byte
	byteOrder.PutUint32(countBytes[:], count)
	_, _ = fb.buf.Write(countBytes[:])
	for _, key := range keys {
		if err := fb.writeString(key); err != nil {
			return err
		}
	}
	return nil
}

func readBoundedSlice(r io.Reader, length uint32) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if length <= preallocChunkCap {
		buf := make([]byte, length)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}
	// Do not pre-allocate multi-MB slices solely on an untrusted wire header;
	// grow incrementally as bytes arrive from the network up to exact length.
	limited := io.LimitReader(r, int64(length))
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if uint32(len(data)) < length {
		return nil, io.ErrUnexpectedEOF
	}
	return data, nil
}

func readResponseFrame(r io.Reader) (*CommandResponse, error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}
	status := header[0]
	msgLen := byteOrder.Uint32(header[1:5])
	if msgLen > MaxStringLen {
		return nil, fmt.Errorf("%w: response message length (%d) exceeds limit (%d)",
			ErrPayloadTooLarge, msgLen, MaxStringLen)
	}
	var msg string
	if msgLen > 0 {
		if msgLen <= 256 {
			var msgStack [256]byte
			if _, err := io.ReadFull(r, msgStack[:msgLen]); err != nil {
				return nil, err
			}
			msg = string(msgStack[:msgLen])
		} else {
			msgBytes, err := readBoundedSlice(r, msgLen)
			if err != nil {
				return nil, err
			}
			msg = string(msgBytes)
		}
	}

	var dataLenBuf [4]byte
	if _, err := io.ReadFull(r, dataLenBuf[:]); err != nil {
		return nil, err
	}
	dataLen := byteOrder.Uint32(dataLenBuf[:])
	if dataLen > MaxBytesLen {
		return nil, fmt.Errorf("%w: response data length (%d) exceeds limit (%d)",
			ErrPayloadTooLarge, dataLen, MaxBytesLen)
	}
	if int64(msgLen)+int64(dataLen) > int64(MaxTotalPayloadLen) {
		return nil, fmt.Errorf("%w: total response payload (%d bytes) exceeds limit (%d bytes)",
			ErrPayloadTooLarge, int64(msgLen)+int64(dataLen), MaxTotalPayloadLen)
	}
	dataBytes, err := readBoundedSlice(r, dataLen)
	if err != nil {
		return nil, err
	}

	return &CommandResponse{
		StatusCode: status,
		Status:     getStatusString(status),
		Message:    msg,
		RawData:    dataBytes,
	}, nil
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
