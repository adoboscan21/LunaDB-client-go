package client

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const DefaultPort = 5876

// ParseURI parses a lunadb:// or lunadbs:// connection URI into ClientOptions.
// Both schemes strictly enforce TLS 1.2+. Credentials and tokens are always redacted from error messages.
//
// Example:
//
//	lunadb://user:pass@ep-abc123.us-east-1.lunadb.cloud:5876/default?poolSize=10&maxIdleTime=60s&lazy=true
func ParseURI(raw string) (ClientOptions, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ClientOptions{}, fmt.Errorf("lunadb: connection URI cannot be empty")
	}

	lower := strings.ToLower(trimmed)
	if !strings.HasPrefix(lower, "lunadb://") && !strings.HasPrefix(lower, "lunadbs://") {
		return ClientOptions{}, fmt.Errorf("lunadb: invalid URI scheme in %q (expected lunadb:// or lunadbs:// with mandatory TLS 1.2+)", redactRawURI(trimmed))
	}

	u, err := url.Parse(trimmed)
	if err != nil {
		return ClientOptions{}, fmt.Errorf("lunadb: malformed connection URI %q", redactRawURI(trimmed))
	}

	scheme := strings.ToLower(u.Scheme)
	if scheme != "lunadb" && scheme != "lunadbs" {
		return ClientOptions{}, fmt.Errorf("lunadb: unsupported URI scheme %q (expected lunadb or lunadbs)", u.Scheme)
	}

	host := u.Hostname()
	if host == "" {
		return ClientOptions{}, fmt.Errorf("lunadb: connection URI %q is missing host", redactParsedURL(u))
	}

	port := DefaultPort
	if portStr := u.Port(); portStr != "" {
		parsedPort, pErr := strconv.Atoi(portStr)
		if pErr != nil || parsedPort <= 0 || parsedPort > 65535 {
			return ClientOptions{}, fmt.Errorf("lunadb: invalid port %q in connection URI", portStr)
		}
		port = parsedPort
	}

	var opts ClientOptions
	opts.Host = host
	opts.Port = port

	if u.User != nil {
		opts.Username = u.User.Username()
		if pass, ok := u.User.Password(); ok {
			opts.Password = pass
		}
	}

	if dbPath := strings.Trim(u.Path, "/"); dbPath != "" {
		if strings.Contains(dbPath, "/") {
			return ClientOptions{}, fmt.Errorf("lunadb: invalid database path %q in connection URI", u.Path)
		}
		opts.Database = dbPath
	}

	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return ClientOptions{}, fmt.Errorf("lunadb: malformed query parameters in URI %q", redactParsedURL(u))
	}

	for _, key := range []string{"requestTimeout", "requestTimeoutMs"} {
		vals := q[key]
		if len(vals) == 0 {
			continue
		}
		val := vals[len(vals)-1]
		d, dErr := parseURIDuration(val)
		if dErr != nil || d <= 0 {
			return ClientOptions{}, fmt.Errorf("lunadb: invalid duration for %s", key)
		}
		opts.ReadTimeout = d
		opts.WriteTimeout = d
	}

	for key, vals := range q {
		if len(vals) == 0 {
			continue
		}
		val := vals[len(vals)-1]
		switch key {
		case "requestTimeout", "requestTimeoutMs":
			continue
		case "token":
			opts.Token = val
		case "ca", "tlsCAFile", "serverCertPath":
			opts.ServerCertPath = val
		case "servername", "serverName":
			opts.ServerName = val
		case "insecureSkipVerify", "insecure":
			b, bErr := parseURIBool(val)
			if bErr != nil {
				return ClientOptions{}, fmt.Errorf("lunadb: invalid boolean for %s", key)
			}
			opts.InsecureSkipVerify = b
		case "lazy", "lazyConnect":
			b, bErr := parseURIBool(val)
			if bErr != nil {
				return ClientOptions{}, fmt.Errorf("lunadb: invalid boolean for %s", key)
			}
			opts.LazyConnect = b
		case "poolSize":
			n, nErr := strconv.Atoi(val)
			if nErr != nil || n <= 0 {
				return ClientOptions{}, fmt.Errorf("lunadb: poolSize must be a positive integer")
			}
			opts.PoolSize = n
		case "minPoolSize":
			n, nErr := strconv.Atoi(val)
			if nErr != nil || n < 0 {
				return ClientOptions{}, fmt.Errorf("lunadb: minPoolSize must be a non-negative integer")
			}
			opts.MinPoolSize = n
		case "wakeRetryAttempts":
			n, nErr := strconv.Atoi(val)
			if nErr != nil || n < 0 {
				return ClientOptions{}, fmt.Errorf("lunadb: wakeRetryAttempts must be a non-negative integer")
			}
			opts.WakeRetryAttempts = n
			if n == 0 {
				opts.WakeRetryAttempts = -1 // explicit disable
			}
		case "maxIdleTime", "maxIdleTimeMs":
			d, dErr := parseURIDuration(val)
			if dErr != nil || d < 0 {
				return ClientOptions{}, fmt.Errorf("lunadb: invalid duration for %s", key)
			}
			if d == 0 {
				opts.MaxIdleTime = -1 // explicit disable
			} else {
				opts.MaxIdleTime = d
			}
		case "dialTimeout", "connectTimeout", "connectTimeoutMs":
			d, dErr := parseURIDuration(val)
			if dErr != nil || d <= 0 {
				return ClientOptions{}, fmt.Errorf("lunadb: invalid duration for %s", key)
			}
			opts.DialTimeout = d
		case "readTimeout", "readTimeoutMs":
			d, dErr := parseURIDuration(val)
			if dErr != nil || d <= 0 {
				return ClientOptions{}, fmt.Errorf("lunadb: invalid duration for %s", key)
			}
			opts.ReadTimeout = d
		case "writeTimeout", "writeTimeoutMs":
			d, dErr := parseURIDuration(val)
			if dErr != nil || d <= 0 {
				return ClientOptions{}, fmt.Errorf("lunadb: invalid duration for %s", key)
			}
			opts.WriteTimeout = d
		case "acquireTimeout", "acquireTimeoutMs":
			d, dErr := parseURIDuration(val)
			if dErr != nil || d <= 0 {
				return ClientOptions{}, fmt.Errorf("lunadb: invalid duration for %s", key)
			}
			opts.AcquireTimeout = d
		case "database":
			if opts.Database == "" {
				opts.Database = val
			}
		case "readPreference", "read_preference":
			switch strings.ToLower(strings.TrimSpace(val)) {
			case "primary":
				opts.ReadPreference = ReadPrimary
			case "secondarypreferred", "secondary_preferred":
				opts.ReadPreference = ReadSecondaryPreferred
			default:
				return ClientOptions{}, fmt.Errorf("lunadb: invalid readPreference %q", val)
			}
		}
	}

	return opts, nil
}

// NewClientFromURI parses a lunadb:// or lunadbs:// connection URI and returns a configured *Client.
// Call Connect (or ConnectContext) before executing commands.
func NewClientFromURI(raw string) (*Client, error) {
	opts, err := ParseURI(raw)
	if err != nil {
		return nil, err
	}
	return NewClient(opts), nil
}

func parseURIBool(v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true", "1", "yes":
		return true, nil
	case "false", "0", "no":
		return false, nil
	default:
		return false, fmt.Errorf("invalid boolean %q", v)
	}
}

func parseURIDuration(v string) (time.Duration, error) {
	s := strings.TrimSpace(v)
	if s == "" {
		return 0, fmt.Errorf("empty duration")
	}
	if ms, err := strconv.ParseInt(s, 10, 64); err == nil {
		return time.Duration(ms) * time.Millisecond, nil
	}
	return time.ParseDuration(s)
}

func redactParsedURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	cp := *u
	if cp.User != nil {
		cp.User = url.UserPassword(cp.User.Username(), "REDACTED")
	}
	if cp.RawQuery != "" {
		if q, err := url.ParseQuery(cp.RawQuery); err == nil {
			for k := range q {
				lk := strings.ToLower(k)
				if strings.Contains(lk, "token") || strings.Contains(lk, "pass") || strings.Contains(lk, "secret") {
					q.Set(k, "REDACTED")
				}
			}
			cp.RawQuery = q.Encode()
		} else {
			cp.RawQuery = "REDACTED"
		}
	}
	return cp.Redacted()
}

func redactRawURI(raw string) string {
	s := raw
	if idx := strings.Index(s, "://"); idx != -1 {
		prefix := s[:idx+3]
		rest := s[idx+3:]
		slash := strings.IndexAny(rest, "/?")
		authority := rest
		suffix := ""
		if slash != -1 {
			authority = rest[:slash]
			suffix = rest[slash:]
		}
		if at := strings.LastIndex(authority, "@"); at != -1 {
			authority = "<redacted>@" + authority[at+1:]
		}
		if qIdx := strings.Index(suffix, "?"); qIdx != -1 {
			suffix = suffix[:qIdx] + "?<redacted>"
		}
		return prefix + authority + suffix
	}
	return "<redacted-uri>"
}
