package httpclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	client "github.com/adoboscan21/lunadb-client-go/v2"
)

const maxWatchNDJSONLineBytes = 16 * 1024 * 1024 // 16 MiB per event line cap

// EdgeChangeStream reads real-time NDJSON ChangeEvents from POST /v1/watch over HTTP/2.
type EdgeChangeStream struct {
	body        io.ReadCloser
	scanner     *bufio.Scanner
	cancelReq   context.CancelFunc
	mu          sync.Mutex
	resumeToken string
	current     client.ChangeEvent
	err         error
	closed      bool
}

// Watch opens a real-time NDJSON Change Stream over HTTP/2 (POST /v1/watch) with automatic
// Scale-to-Zero wake retry and expired Bearer token refresh during stream establishment.
func (c *Client) Watch(ctx context.Context, opts ...client.WatchOptions) (*EdgeChangeStream, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var opt client.WatchOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	bodyBytes, err := json.Marshal(opt)
	if err != nil {
		return nil, fmt.Errorf("lunadb httpclient: marshal WatchOptions: %w", err)
	}

	reauthed := false
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		authHeader, usedBearer, usedToken, aErr := c.buildAuthHeader()
		if aErr != nil {
			return nil, aErr
		}

		streamCtx, cancelReq := context.WithCancel(ctx)
		req, rErr := http.NewRequestWithContext(streamCtx, http.MethodPost, c.baseURL+"/v1/watch", bytes.NewReader(bodyBytes))
		if rErr != nil {
			cancelReq()
			return nil, rErr
		}
		req.Header.Set("Authorization", authHeader)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/x-ndjson")
		if c.endpoint != "" {
			req.Header.Set("X-LunaDB-Endpoint", c.endpoint)
		}
		if opt.ResumeAfter != "" {
			req.Header.Set("Last-Event-ID", opt.ResumeAfter)
		}

		resp, doErr := c.httpClient.Do(req)
		if doErr != nil {
			cancelReq()
			return nil, doErr
		}

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte, 64*1024), maxWatchNDJSONLineBytes)
			return &EdgeChangeStream{
				body:        resp.Body,
				scanner:     sc,
				cancelReq:   cancelReq,
				resumeToken: strings.TrimSpace(resp.Header.Get("X-LunaDB-Resume-Token")),
			}, nil
		}

		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
		_ = resp.Body.Close()
		cancelReq()

		var parsed struct {
			Code      string         `json:"code"`
			Error     string         `json:"error"`
			Retryable bool           `json:"retryable"`
			Details   map[string]any `json:"details"`
		}
		_ = json.Unmarshal(errBody, &parsed)
		httpErr := &HTTPError{
			HTTPStatus: resp.StatusCode,
			Code:       parsed.Code,
			Message:    parsed.Error,
			Retryable:  parsed.Retryable,
			Details:    parsed.Details,
		}
		if httpErr.Message == "" {
			httpErr.Message = strings.TrimSpace(string(errBody))
		}

		if resp.StatusCode == http.StatusUnauthorized && usedBearer && !reauthed && c.username != "" && c.password != "" {
			reauthed = true
			if c.Token() == usedToken {
				c.SetToken("")
			}
			if _, authErr := c.Authenticate(ctx, c.tokenTTLSeconds); authErr == nil {
				continue
			}
		}

		if attempt < c.maxWakeRetries && shouldRetryWakeError(resp.StatusCode, httpErr) {
			if wErr := sleepWakeBackoff(ctx, attempt); wErr != nil {
				return nil, wErr
			}
			continue
		}
		return nil, httpErr
	}
}

// ResumeToken returns the latest deterministic resume_token received on this stream.
func (s *EdgeChangeStream) ResumeToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resumeToken
}

// Event returns the ChangeEvent most recently loaded by Next().
func (s *EdgeChangeStream) Event() client.ChangeEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current
}

// Err returns the terminal error (if any) that stopped Next().
func (s *EdgeChangeStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Next reads the next matching ChangeEvent from the HTTP/2 NDJSON stream (transparently advancing
// ResumeToken across ready/heartbeat frames).
func (s *EdgeChangeStream) Next(ctx context.Context) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.closed || s.err != nil {
		s.mu.Unlock()
		return false
	}
	s.mu.Unlock()

	stopCancel := context.AfterFunc(ctx, func() {
		_ = s.Close()
	})
	defer stopCancel()

	for s.scanner.Scan() {
		line := bytes.TrimSpace(s.scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var probe struct {
			Type        string         `json:"type"`
			ResumeToken string         `json:"resume_token"`
			Code        string         `json:"code"`
			Error       string         `json:"error"`
			Retryable   bool           `json:"retryable"`
			Details     map[string]any `json:"details"`
		}
		if err := json.Unmarshal(line, &probe); err == nil && probe.Type != "" {
			switch probe.Type {
			case "ready", "heartbeat":
				if probe.ResumeToken != "" {
					s.mu.Lock()
					s.resumeToken = probe.ResumeToken
					s.mu.Unlock()
				}
				continue
			case "end":
				if probe.Details != nil {
					if rt, ok := probe.Details["resume_token"].(string); ok && rt != "" {
						s.mu.Lock()
						s.resumeToken = rt
						s.mu.Unlock()
					}
				}
				if probe.Code == "WATCH_AWAIT_COMPLETED" {
					_ = s.Close()
					return false
				}
				s.fail(&HTTPError{
					HTTPStatus: http.StatusServiceUnavailable,
					Code:       probe.Code,
					Message:    probe.Error,
					Retryable:  probe.Retryable,
					Details:    probe.Details,
				})
				return false
			}
		}

		var ev client.ChangeEvent
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.UseNumber()
		if err := dec.Decode(&ev); err != nil {
			s.fail(fmt.Errorf("lunadb httpclient: decode ChangeEvent: %w", err))
			return false
		}
		s.mu.Lock()
		s.current = ev
		if ev.ID != "" {
			s.resumeToken = ev.ID
		}
		s.mu.Unlock()
		return true
	}

	if err := s.scanner.Err(); err != nil {
		if ctx.Err() != nil {
			s.fail(ctx.Err())
		} else {
			s.fail(err)
		}
		return false
	}
	if ctx.Err() != nil {
		s.fail(ctx.Err())
		return false
	}
	_ = s.Close()
	return false
}

func (s *EdgeChangeStream) fail(err error) {
	if errors.Is(err, io.EOF) {
		err = nil
	}
	s.mu.Lock()
	if s.err == nil && !s.closed {
		s.err = err
	}
	s.closed = true
	body := s.body
	cancel := s.cancelReq
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if body != nil {
		_ = body.Close()
	}
}

// Close closes the underlying HTTP/2 response stream.
func (s *EdgeChangeStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	body := s.body
	cancel := s.cancelReq
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if body != nil {
		return body.Close()
	}
	return nil
}
