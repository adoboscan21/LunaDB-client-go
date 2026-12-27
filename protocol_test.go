package client

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

type oneByteReader struct {
	data []byte
	pos  int
}

func (r *oneByteReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	p[0] = r.data[r.pos]
	r.pos++
	return 1, nil
}

func encodeTestResponse(status byte, msg string, data []byte) []byte {
	var buf bytes.Buffer
	buf.WriteByte(status)
	var lenBuf [4]byte
	byteOrder.PutUint32(lenBuf[:], uint32(len(msg)))
	buf.Write(lenBuf[:])
	buf.WriteString(msg)
	byteOrder.PutUint32(lenBuf[:], uint32(len(data)))
	buf.Write(lenBuf[:])
	buf.Write(data)
	return buf.Bytes()
}

func TestReadResponseFrame_FragmentedOneByteAndLargePayload(t *testing.T) {
	payload := bytes.Repeat([]byte("A"), 12000) // > preallocChunkCap (4096)
	raw := encodeTestResponse(StatusOK, "OK: fragmented", payload)

	resp, err := readResponseFrame(&oneByteReader{data: raw})
	if err != nil {
		t.Fatalf("readResponseFrame failed on 1-byte chunks: %v", err)
	}
	if !resp.OK() || resp.Status != "OK" || resp.Message != "OK: fragmented" {
		t.Fatalf("unexpected header: %+v", resp)
	}
	if !bytes.Equal(resp.RawData, payload) {
		t.Fatalf("payload mismatch: got %d bytes, want %d", len(resp.RawData), len(payload))
	}
}

func TestReadResponseFrame_AntiOOMAndTruncated(t *testing.T) {
	// 1. Huge msgLen = 0xFFFFFFFF must be rejected immediately without allocating 4GB.
	var hugeMsg bytes.Buffer
	hugeMsg.WriteByte(StatusOK)
	_ = binary.Write(&hugeMsg, byteOrder, uint32(0xFFFFFFFF))
	if _, err := readResponseFrame(&hugeMsg); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge for huge msgLen, got %v", err)
	}

	// 2. Huge dataLen > MaxBytesLen must be rejected immediately without allocating.
	var hugeData bytes.Buffer
	hugeData.WriteByte(StatusOK)
	_ = binary.Write(&hugeData, byteOrder, uint32(2))
	hugeData.WriteString("OK")
	_ = binary.Write(&hugeData, byteOrder, MaxBytesLen+1)
	if _, err := readResponseFrame(&hugeData); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge for huge dataLen, got %v", err)
	}

	// 3. Declared 20 MB dataLen with only 10 bytes sent must return UnexpectedEOF without preallocating 20 MB.
	var trunc bytes.Buffer
	trunc.WriteByte(StatusOK)
	_ = binary.Write(&trunc, byteOrder, uint32(2))
	trunc.WriteString("OK")
	_ = binary.Write(&trunc, byteOrder, uint32(20*1024*1024))
	trunc.WriteString("short-body")
	if _, err := readResponseFrame(&trunc); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected io.ErrUnexpectedEOF on truncated payload, got %v", err)
	}
}

func buildFrame(cmd byte, fn func(fb *frameBuilder) error) ([]byte, error) {
	fb, err := acquireFrameBuilder(cmd, fn)
	if err != nil {
		return nil, err
	}
	defer releaseFrameBuilder(fb)
	cp := make([]byte, fb.buf.Len())
	copy(cp, fb.buf.Bytes())
	return cp, nil
}

func TestFrameBuilder_ValidationLimits(t *testing.T) {
	// Over MaxAuthFieldLen
	longUser := strings.Repeat("u", int(MaxAuthFieldLen)+1)
	if _, err := buildFrame(cmdAuthenticate, func(fb *frameBuilder) error {
		return fb.writeAuthString(longUser, "username")
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge for oversized auth field, got %v", err)
	}

	// Over MaxDeleteKeysCount
	tooManyKeys := make([]string, int(MaxDeleteKeysCount)+1)
	if _, err := buildFrame(cmdCollectionItemDeleteMany, func(fb *frameBuilder) error {
		if err := fb.writeString("col"); err != nil {
			return err
		}
		return fb.writeKeysSlice(tooManyKeys)
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge for >100k keys, got %v", err)
	}

	// Over MaxBytesLen
	bigBytes := make([]byte, int(MaxBytesLen)+1)
	if _, err := buildFrame(cmdCollectionItemSet, func(fb *frameBuilder) error {
		return fb.writeBytes(bigBytes)
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("expected ErrPayloadTooLarge for >64MB bytes, got %v", err)
	}
}

func TestCommandResponseHelpersAndRedactedStrings(t *testing.T) {
	// Count helper
	countBSON, _ := bson.Marshal(bson.M{"results": bson.M{"count": int64(4212345)}})
	resp := &CommandResponse{StatusCode: StatusOK, Status: "OK", Message: "OK", RawData: countBSON}
	n, err := resp.Count()
	if err != nil || n != 4212345 {
		t.Fatalf("Count() = (%d, %v), want (4212345, nil)", n, err)
	}

	// FailedKeys helper (empty and populated)
	emptyResp := &CommandResponse{StatusCode: StatusOK, Status: "OK"}
	fk, err := emptyResp.FailedKeys()
	if err != nil || len(fk) != 0 {
		t.Fatalf("FailedKeys() on empty = (%v, %v), want (nil, nil)", fk, err)
	}
	fkBSON, _ := bson.Marshal(bson.M{"failed_keys": []string{"k1", "k2"}})
	fkResp := &CommandResponse{StatusCode: StatusOK, Status: "OK", RawData: fkBSON}
	fk, err = fkResp.FailedKeys()
	if err != nil || len(fk) != 2 || fk[0] != "k1" || fk[1] != "k2" {
		t.Fatalf("FailedKeys() = (%v, %v), want [k1 k2]", fk, err)
	}

	// Err() -> *ServerError
	errResp := &CommandResponse{StatusCode: StatusNotFound, Status: "NOT_FOUND", Message: "missing"}
	var srvErr *ServerError
	if !errors.As(errResp.Err(), &srvErr) || srvErr.StatusCode != StatusNotFound || srvErr.Message != "missing" {
		t.Fatalf("expected *ServerError with StatusNotFound, got %v", errResp.Err())
	}

	// Redacted String() on ClientOptions and Client
	opts := ClientOptions{Host: "localhost", Port: 5876, Username: "admin", Password: "SuperSecretPassword!"}
	if strings.Contains(opts.String(), "SuperSecretPassword!") {
		t.Fatalf("ClientOptions.String leaked password: %s", opts.String())
	}
	c := NewClient(opts)
	if strings.Contains(c.String(), "SuperSecretPassword!") {
		t.Fatalf("Client.String leaked password: %s", c.String())
	}
}
