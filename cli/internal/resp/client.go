// SPDX-License-Identifier: BUSL-1.1
package resp

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

// Kind identifies the RESP value type.
type Kind string

const (
	KindSimpleString Kind = "simple"
	KindError        Kind = "error"
	KindInteger      Kind = "integer"
	KindBulkString   Kind = "bulk"
	KindNull         Kind = "null"
	KindArray        Kind = "array"
	KindMap          Kind = "map"
	KindBool         Kind = "bool"
	KindDouble       Kind = "double"
)

// Value represents a decoded RESP2/RESP3 value.
type Value struct {
	Kind   Kind    `json:"kind"`
	Str    string  `json:"str,omitempty"`
	Int    int64   `json:"int,omitempty"`
	Float  float64 `json:"float,omitempty"`
	Bool   bool    `json:"bool,omitempty"`
	Array  []Value `json:"array,omitempty"`
	RawLen int     `json:"raw_len,omitempty"`
}

// IsNil reports whether the value is RESP null.
func (v Value) IsNil() bool { return v.Kind == KindNull }

// IsError reports whether the value is a RESP error.
func (v Value) IsError() bool { return v.Kind == KindError }

// ToNative converts a Value into a JSON-friendly Go value.
func (v Value) ToNative() any {
	switch v.Kind {
	case KindNull:
		return nil
	case KindSimpleString, KindBulkString:
		return v.Str
	case KindError:
		return map[string]any{"error": v.Str}
	case KindInteger:
		return v.Int
	case KindFloatKind():
		return v.Float
	case KindBool:
		return v.Bool
	case KindArray:
		out := make([]any, len(v.Array))
		for i, item := range v.Array {
			out[i] = item.ToNative()
		}
		return out
	case KindMap:
		out := make(map[string]any, len(v.Array)/2)
		for i := 0; i+1 < len(v.Array); i += 2 {
			out[v.Array[i].PlainString()] = v.Array[i+1].ToNative()
		}
		return out
	default:
		return v.Str
	}
}

func KindFloatKind() Kind { return KindDouble }

// PlainString returns a human-readable scalar representation.
func (v Value) PlainString() string {
	switch v.Kind {
	case KindNull:
		return "(nil)"
	case KindSimpleString, KindBulkString:
		return v.Str
	case KindError:
		return "(error) " + v.Str
	case KindInteger:
		return strconv.FormatInt(v.Int, 10)
	case KindDouble:
		return strconv.FormatFloat(v.Float, 'g', -1, 64)
	case KindBool:
		if v.Bool {
			return "true"
		}
		return "false"
	default:
		return FormatCLI(v, 0)
	}
}

// FormatCLI formats a RESP value in redis-cli style for terminal display.
func FormatCLI(v Value, indent int) string {
	pad := strings.Repeat(" ", indent)
	switch v.Kind {
	case KindNull:
		return "(nil)"
	case KindSimpleString:
		return v.Str
	case KindError:
		return "(error) " + v.Str
	case KindInteger:
		return fmt.Sprintf("(integer) %d", v.Int)
	case KindDouble:
		return fmt.Sprintf("(double) %g", v.Float)
	case KindBool:
		if v.Bool {
			return "(boolean) true"
		}
		return "(boolean) false"
	case KindBulkString:
		if isPrintable(v.Str) {
			if strings.Contains(v.Str, "\n") {
				return v.Str
			}
			return strconv.Quote(v.Str)
		}
		return quoteBinary(v.Str)
	case KindArray:
		if len(v.Array) == 0 {
			return "(empty array)"
		}
		var b strings.Builder
		width := len(strconv.Itoa(len(v.Array)))
		for i, item := range v.Array {
			if i > 0 {
				b.WriteByte('\n')
				b.WriteString(pad)
			}
			prefix := fmt.Sprintf("%*d) ", width, i+1)
			b.WriteString(prefix)
			b.WriteString(FormatCLI(item, indent+len(prefix)))
		}
		return b.String()
	case KindMap:
		if len(v.Array) == 0 {
			return "(empty map)"
		}
		var b strings.Builder
		for i := 0; i+1 < len(v.Array); i += 2 {
			if i > 0 {
				b.WriteByte('\n')
				b.WriteString(pad)
			}
			b.WriteString(fmt.Sprintf("%s => %s", FormatCLI(v.Array[i], indent), FormatCLI(v.Array[i+1], indent+2)))
		}
		return b.String()
	default:
		return v.Str
	}
}

func isPrintable(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 && c != '\n' && c != '\r' && c != '\t' {
			return false
		}
		if c == 0x7f {
			return false
		}
	}
	return true
}

func quoteBinary(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case c >= 0x20 && c < 0x7f:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "\\x%02x", c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// Config configures a TowerDB RESP connection.
type Config struct {
	Host           string        `json:"host"`
	Port           int           `json:"port"`
	User           string        `json:"user,omitempty"`
	Password       string        `json:"password,omitempty"`
	TLSCA          string        `json:"tls_ca,omitempty"`
	TLSCert        string        `json:"tls_cert,omitempty"`
	TLSKey         string        `json:"tls_key,omitempty"`
	TLSServerName  string        `json:"tls_server_name,omitempty"`
	Timeout        time.Duration `json:"timeout,omitempty"`
	ClusterRouting bool          `json:"cluster_routing,omitempty"`
	ReadOnly       bool          `json:"read_only,omitempty"`
}

// Address returns host:port.
func (c Config) Address() string {
	h := c.Host
	if h == "" {
		h = "127.0.0.1"
	}
	p := c.Port
	if p == 0 {
		p = 6380
	}
	return net.JoinHostPort(h, strconv.Itoa(p))
}

// TLSEnabled reports whether TLS is configured.
func (c Config) TLSEnabled() bool {
	return c.TLSCA != "" || c.TLSCert != "" || c.TLSKey != ""
}

// WithEndpoint returns a shallow copy pointing to a different host:port.
func (c Config) WithEndpoint(host string, port int) Config {
	c.Host = host
	c.Port = port
	return c
}

// Client is a synchronous binary-safe RESP2/RESP3 client for TowerDB.
type Client struct {
	cfg  Config
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

// Dial connects to TowerDB over TCP or TLS 1.3 mTLS and runs AUTH (and READONLY if set).
func Dial(cfg Config) (*Client, error) {
	if cfg.Host == "" {
		cfg.Host = "127.0.0.1"
	}
	if cfg.Port == 0 {
		cfg.Port = 6380
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}

	addr := cfg.Address()
	dialer := &net.Dialer{Timeout: cfg.Timeout}
	var conn net.Conn
	var err error

	if cfg.TLSEnabled() {
		tlsCfg, err := buildTLSConfig(cfg)
		if err != nil {
			return nil, err
		}
		conn, err = tls.DialWithDialer(dialer, "tcp", addr, tlsCfg)
		if err != nil {
			return nil, fmt.Errorf("tls dial %s: %w", addr, err)
		}
	} else {
		conn, err = dialer.Dial("tcp", addr)
		if err != nil {
			return nil, fmt.Errorf("dial %s: %w", addr, err)
		}
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}

	c := &Client{
		cfg:  cfg,
		conn: conn,
		r:    bufio.NewReaderSize(conn, 64*1024),
		w:    bufio.NewWriterSize(conn, 64*1024),
	}

	if cfg.User != "" || cfg.Password != "" {
		var authVal Value
		if cfg.User != "" {
			authVal, err = c.Do("AUTH", cfg.User, cfg.Password)
		} else {
			authVal, err = c.Do("AUTH", cfg.Password)
		}
		if err != nil {
			_ = c.Close()
			return nil, fmt.Errorf("AUTH transport error: %w", err)
		}
		if authVal.IsError() {
			_ = c.Close()
			return nil, fmt.Errorf("AUTH failed: %s", authVal.Str)
		}
	}

	if cfg.ReadOnly {
		roVal, err := c.Do("READONLY")
		if err != nil {
			_ = c.Close()
			return nil, fmt.Errorf("READONLY transport error: %w", err)
		}
		if roVal.IsError() {
			_ = c.Close()
			return nil, fmt.Errorf("READONLY failed: %s", roVal.Str)
		}
	}

	return c, nil
}

func buildTLSConfig(cfg Config) (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
	}
	if cfg.TLSServerName != "" {
		tlsCfg.ServerName = cfg.TLSServerName
	} else {
		tlsCfg.ServerName = cfg.Host
	}
	if cfg.TLSCA != "" {
		pem, err := os.ReadFile(cfg.TLSCA)
		if err != nil {
			return nil, fmt.Errorf("read tls ca %s: %w", cfg.TLSCA, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("invalid PEM in tls ca %s", cfg.TLSCA)
		}
		tlsCfg.RootCAs = pool
	}
	if cfg.TLSCert != "" || cfg.TLSKey != "" {
		if cfg.TLSCert == "" || cfg.TLSKey == "" {
			return nil, errors.New("both tls_cert and tls_key are required for mTLS")
		}
		cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

// Close closes the underlying network connection.
func (c *Client) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// Config returns the client's connection configuration.
func (c *Client) Config() Config { return c.cfg }

// EncodeCommand encodes a RESP array of bulk strings.
func EncodeCommand(args ...string) []byte {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&buf, "$%d\r\n", len(a))
		buf.WriteString(a)
		buf.WriteString("\r\n")
	}
	return buf.Bytes()
}

// Do sends one RESP command and reads its reply.
func (c *Client) Do(args ...string) (Value, error) {
	if len(args) == 0 {
		return Value{}, errors.New("empty command")
	}
	if c.cfg.Timeout > 0 {
		_ = c.conn.SetDeadline(time.Now().Add(c.cfg.Timeout))
	}
	if _, err := c.w.Write(EncodeCommand(args...)); err != nil {
		return Value{}, err
	}
	if err := c.w.Flush(); err != nil {
		return Value{}, err
	}
	return ReadValue(c.r)
}

// ExecResult includes routing metadata and timing alongside a RESP value.
type ExecResult struct {
	Value      Value   `json:"value"`
	LatencyMs  float64 `json:"latency_ms"`
	Endpoint   string  `json:"endpoint"`
	Redirected bool    `json:"redirected,omitempty"`
	Redirect   string  `json:"redirect,omitempty"`
	Attempts   int     `json:"attempts"`
}

// DoRouted executes a command and optionally follows -MOVED, -ASK, and -TRYAGAIN redirects.
func DoRouted(cfg Config, args ...string) (ExecResult, error) {
	start := time.Now()
	cur := cfg
	const maxHops = 6
	var redirected bool
	var redirectNote string

	for attempt := 1; attempt <= maxHops; attempt++ {
		c, err := Dial(cur)
		if err != nil {
			return ExecResult{Endpoint: cur.Address(), Attempts: attempt}, err
		}
		val, err := c.Do(args...)
		_ = c.Close()
		if err != nil {
			return ExecResult{Endpoint: cur.Address(), Attempts: attempt}, err
		}

		if cur.ClusterRouting && val.IsError() {
			if kind, host, port, ok := ParseRedirect(val.Str); ok {
				redirected = true
				redirectNote = fmt.Sprintf("%s -> %s:%d", kind, host, port)
				nextCfg := cur.WithEndpoint(host, port)
				if kind == "ASK" {
					ac, err := Dial(nextCfg)
					if err != nil {
						return ExecResult{Endpoint: nextCfg.Address(), Redirected: true, Redirect: redirectNote, Attempts: attempt}, err
					}
					askVal, err := ac.Do("ASKING")
					if err != nil || askVal.IsError() {
						_ = ac.Close()
						if err != nil {
							return ExecResult{Endpoint: nextCfg.Address(), Redirected: true, Redirect: redirectNote, Attempts: attempt}, err
						}
						return ExecResult{
							Value:      askVal,
							LatencyMs:  float64(time.Since(start).Microseconds()) / 1000.0,
							Endpoint:   nextCfg.Address(),
							Redirected: true,
							Redirect:   redirectNote,
							Attempts:   attempt,
						}, nil
					}
					val, err = ac.Do(args...)
					_ = ac.Close()
					if err != nil {
						return ExecResult{Endpoint: nextCfg.Address(), Redirected: true, Redirect: redirectNote, Attempts: attempt}, err
					}
					return ExecResult{
						Value:      val,
						LatencyMs:  float64(time.Since(start).Microseconds()) / 1000.0,
						Endpoint:   nextCfg.Address(),
						Redirected: true,
						Redirect:   redirectNote,
						Attempts:   attempt + 1,
					}, nil
				}
				cur = nextCfg
				continue
			}
			if strings.HasPrefix(val.Str, "TRYAGAIN") && attempt < maxHops {
				time.Sleep(100 * time.Millisecond)
				continue
			}
		}

		return ExecResult{
			Value:      val,
			LatencyMs:  float64(time.Since(start).Microseconds()) / 1000.0,
			Endpoint:   cur.Address(),
			Redirected: redirected,
			Redirect:   redirectNote,
			Attempts:   attempt,
		}, nil
	}

	return ExecResult{Endpoint: cur.Address(), Redirected: redirected, Redirect: redirectNote, Attempts: maxHops},
		errors.New("cluster redirect limit exceeded")
}

// ParseRedirect parses "MOVED <slot> <host>:<port>" or "ASK <slot> <host>:<port>".
func ParseRedirect(errText string) (kind string, host string, port int, ok bool) {
	fields := strings.Fields(errText)
	if len(fields) < 3 {
		return "", "", 0, false
	}
	if fields[0] != "MOVED" && fields[0] != "ASK" {
		return "", "", 0, false
	}
	h, pStr, err := net.SplitHostPort(fields[2])
	if err != nil {
		return "", "", 0, false
	}
	p, err := strconv.Atoi(pStr)
	if err != nil || p <= 0 || p > 65535 {
		return "", "", 0, false
	}
	return fields[0], h, p, true
}

// ReadValue reads a single RESP2/RESP3 value from r.
func ReadValue(r *bufio.Reader) (Value, error) {
	line, err := readLineCRLF(r)
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, errors.New("empty RESP frame")
	}
	prefix := line[0]
	body := string(line[1:])

	switch prefix {
	case '+':
		return Value{Kind: KindSimpleString, Str: body}, nil
	case '-':
		return Value{Kind: KindError, Str: body}, nil
	case ':':
		n, err := strconv.ParseInt(body, 10, 64)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP integer %q: %w", body, err)
		}
		return Value{Kind: KindInteger, Int: n}, nil
	case '_':
		return Value{Kind: KindNull}, nil
	case '#':
		return Value{Kind: KindBool, Bool: body == "t"}, nil
	case ',':
		f, err := strconv.ParseFloat(body, 64)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP double %q: %w", body, err)
		}
		return Value{Kind: KindDouble, Float: f}, nil
	case '$':
		n, err := strconv.Atoi(body)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP bulk length %q: %w", body, err)
		}
		if n < 0 {
			return Value{Kind: KindNull}, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return Value{}, err
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return Value{}, errors.New("malformed RESP bulk terminator")
		}
		return Value{Kind: KindBulkString, Str: string(buf[:n]), RawLen: n}, nil
	case '*':
		n, err := strconv.Atoi(body)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP array length %q: %w", body, err)
		}
		if n < 0 {
			return Value{Kind: KindNull}, nil
		}
		items := make([]Value, n)
		for i := 0; i < n; i++ {
			item, err := ReadValue(r)
			if err != nil {
				return Value{}, err
			}
			items[i] = item
		}
		return Value{Kind: KindArray, Array: items}, nil
	case '%':
		n, err := strconv.Atoi(body)
		if err != nil {
			return Value{}, fmt.Errorf("invalid RESP map length %q: %w", body, err)
		}
		if n < 0 {
			return Value{Kind: KindNull}, nil
		}
		items := make([]Value, n*2)
		for i := 0; i < n*2; i++ {
			item, err := ReadValue(r)
			if err != nil {
				return Value{}, err
			}
			items[i] = item
		}
		return Value{Kind: KindMap, Array: items}, nil
	default:
		return Value{}, fmt.Errorf("unsupported RESP prefix %q", prefix)
	}
}

func readLineCRLF(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, errors.New("malformed RESP line ending")
	}
	return line[:len(line)-2], nil
}

// SplitCommand tokenizes a Redis/TowerDB CLI command line supporting quotes and escapes.
func SplitCommand(input string) ([]string, error) {
	var args []string
	var cur strings.Builder
	inToken := false
	quote := byte(0)

	for i := 0; i < len(input); i++ {
		c := input[i]
		if quote != 0 {
			if c == quote {
				quote = 0
				continue
			}
			if quote == '"' && c == '\\' && i+1 < len(input) {
				i++
				switch input[i] {
				case 'n':
					cur.WriteByte('\n')
				case 'r':
					cur.WriteByte('\r')
				case 't':
					cur.WriteByte('\t')
				case '\\', '"':
					cur.WriteByte(input[i])
				case 'x':
					if i+2 < len(input) {
						if b, err := strconv.ParseUint(input[i+1:i+3], 16, 8); err == nil {
							cur.WriteByte(byte(b))
							i += 2
							continue
						}
					}
					cur.WriteString(`\x`)
				default:
					cur.WriteByte(input[i])
				}
				continue
			}
			cur.WriteByte(c)
			continue
		}

		switch c {
		case ' ', '\t', '\r', '\n':
			if inToken {
				args = append(args, cur.String())
				cur.Reset()
				inToken = false
			}
		case '"', '\'':
			quote = c
			inToken = true
		default:
			cur.WriteByte(c)
			inToken = true
		}
	}

	if quote != 0 {
		return nil, errors.New("unterminated quote in command")
	}
	if inToken {
		args = append(args, cur.String())
	}
	return args, nil
}
