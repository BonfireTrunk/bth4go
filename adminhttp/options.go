package adminhttp

import (
	"crypto/rand"
	"crypto/sha3"
	"crypto/tls"
	"io/fs"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

// DefaultAddr is the default listen address for Server (loopback only).
const DefaultAddr = "127.0.0.1:8787"

// DefaultSessionTTL is the default fixed lifetime of a signed-in session.
const DefaultSessionTTL = 12 * time.Hour

// DefaultClientTimeout is the default deadline for a client to send its request and again to take the response.
const DefaultClientTimeout = 10 * time.Second

// DefaultMaxConcurrentRequests is the default maximum number of requests handled concurrently.
const DefaultMaxConcurrentRequests = 64

type userEntry struct {
	salt   []byte
	digest []byte
	role   Role
}

type bearerEntry struct {
	name   string
	salt   []byte
	digest []byte
	role   Role
}

// Option configures a Server created with NewServer.
type Option func(*serverConfig)

type serverConfig struct {
	addr                  string
	users                 map[string]userEntry
	bearerTokens          []bearerEntry
	bearerNames           map[string]struct{}
	sessionTTL            time.Duration
	staticFS              fs.FS
	staticDir             string
	corsOrigins           map[string]struct{}
	tlsConfig             *tls.Config
	secureCookie          *bool
	trustedProxies        []string
	clientTimeout         time.Duration
	maxConcurrentRequests int
	clock                 bth.Clock
	logger                *slog.Logger
	auditLogger           *slog.Logger
	loginThrottleCapacity int
	err                   error
}

func defaultServerConfig() *serverConfig {
	return &serverConfig{
		addr:                  DefaultAddr,
		users:                 make(map[string]userEntry),
		bearerNames:           make(map[string]struct{}),
		sessionTTL:            DefaultSessionTTL,
		corsOrigins:           make(map[string]struct{}),
		clientTimeout:         DefaultClientTimeout,
		maxConcurrentRequests: DefaultMaxConcurrentRequests,
		clock:                 bth.SystemClock(),
		logger:                slog.Default(),
		auditLogger:           slog.Default(),
		loginThrottleCapacity: defaultLoginThrottleCapacity,
	}
}

func (c *serverConfig) setErr(err error) {
	if c.err == nil && err != nil {
		c.err = err
	}
}

// WithAddr sets the TCP listen address (default "127.0.0.1:8787").
// Use "127.0.0.1:0" to let the OS choose an ephemeral loopback port.
func WithAddr(addr string) Option {
	return func(c *serverConfig) {
		if strings.TrimSpace(addr) == "" {
			c.setErr(btherr.Configuration("addr is required"))
			return
		}
		c.addr = addr
	}
}

// WithBind sets the host and port to listen on using net.JoinHostPort.
func WithBind(host string, port int) Option {
	return func(c *serverConfig) {
		if strings.TrimSpace(host) == "" {
			c.setErr(btherr.Configuration("host is required"))
			return
		}
		if port < 0 || port > 65535 {
			c.setErr(btherr.Configuration("port must be between 0 and 65535"))
			return
		}
		c.addr = net.JoinHostPort(host, strconv.Itoa(port))
	}
}

// WithUser registers a username/password account for session login.
// Only a per-user random salt and its SHA3-384 digest are retained in memory.
//
// TODO(security): Operator credentials use per-user random salts with SHA3-384 to keep the root
// module free of external dependencies for a single-instance embedded admin server where passwords
// are configured in-process by the operator. For multi-user production deployments, authenticate
// through an upstream OAuth2/OIDC reverse proxy with MFA instead of static passwords.
func WithUser(name, password string, role Role) Option {
	return func(c *serverConfig) {
		if name == "" || password == "" || !role.valid() {
			c.setErr(btherr.Configuration("name, password and role are required"))
			return
		}
		if _, exists := c.users[name]; exists {
			c.setErr(btherr.Configuration("a user with this name was added before"))
			return
		}
		u, err := newUserEntry(password, role)
		if err != nil {
			c.setErr(err)
			return
		}
		c.users[name] = u
	}
}

// WithBearerToken registers a static API bearer token for non-browser callers using
// Authorization: Bearer <token>. Only a random salt and its SHA3-384 digest are retained.
func WithBearerToken(name, token string, role Role) Option {
	return func(c *serverConfig) {
		if name == "" || token == "" || !role.valid() {
			c.setErr(btherr.Configuration("name, token and role are required"))
			return
		}
		if _, exists := c.bearerNames[name]; exists {
			c.setErr(btherr.Configuration("a bearer token with this name was added before"))
			return
		}
		salt, err := randomSalt()
		if err != nil {
			c.setErr(err)
			return
		}
		c.bearerNames[name] = struct{}{}
		c.bearerTokens = append(c.bearerTokens, bearerEntry{
			name:   name,
			salt:   salt,
			digest: digestSecret(salt, token),
			role:   role,
		})
	}
}

// WithSessionTTL sets how long a session lasts from sign-in (default 12h, minimum 1s).
// Requests do not extend a session's lifetime.
func WithSessionTTL(ttl time.Duration) Option {
	return func(c *serverConfig) {
		c.sessionTTL = ttl
	}
}

// WithStaticFS serves static dashboard files from fsys (for example dashboard.FS()) for GET
// requests outside /api/.
func WithStaticFS(fsys fs.FS) Option {
	return func(c *serverConfig) {
		if fsys == nil {
			c.setErr(btherr.Configuration("staticFS cannot be nil"))
			return
		}
		c.staticFS = fsys
	}
}

// WithStaticDir serves static dashboard files below dir via os.OpenRoot for GET requests
// outside /api/.
func WithStaticDir(dir string) Option {
	return func(c *serverConfig) {
		if strings.TrimSpace(dir) == "" {
			c.setErr(btherr.Configuration("staticDir is required"))
			return
		}
		c.staticDir = dir
	}
}

// WithCORSOrigin allows origin (for example "https://admin.example.com") to call the API from a browser.
func WithCORSOrigin(origin string) Option {
	return func(c *serverConfig) {
		trimmed := strings.TrimSpace(origin)
		if trimmed == "" || trimmed == "*" || strings.EqualFold(trimmed, "null") {
			c.setErr(btherr.Configuration("origin must be an explicit http:// or https:// origin"))
			return
		}
		if !strings.HasPrefix(trimmed, "http://") && !strings.HasPrefix(trimmed, "https://") {
			c.setErr(btherr.Configuration("origin must start with http:// or https://"))
			return
		}
		c.corsOrigins[trimmed] = struct{}{}
	}
}

// WithTLSConfig enables HTTPS on Server and defaults the session cookie Secure flag to true
// unless WithSecureCookie overrides it.
func WithTLSConfig(cfg *tls.Config) Option {
	return func(c *serverConfig) {
		if cfg == nil {
			c.setErr(btherr.Configuration("tlsConfig cannot be nil"))
			return
		}
		c.tlsConfig = cfg.Clone()
	}
}

// WithSecureCookie controls whether the session cookie includes the Secure attribute.
// When unset, Secure is enabled automatically when TLS is configured or the request arrived over TLS.
func WithSecureCookie(secure bool) Option {
	return func(c *serverConfig) {
		c.secureCookie = new(secure)
	}
}

// WithTrustedProxy adds a reverse proxy IP address (e.g. "10.0.0.5", "::1") or CIDR range
// (e.g. "10.0.0.0/8") whose X-Forwarded-For header is trusted for login throttling.
func WithTrustedProxy(proxy string) Option {
	return func(c *serverConfig) {
		candidate := append(append([]string(nil), c.trustedProxies...), proxy)
		if _, err := parseTrustedProxies(candidate); err != nil {
			c.setErr(err)
			return
		}
		c.trustedProxies = candidate
	}
}

// WithClock sets the clock used for session expiry and login throttling.
func WithClock(clock bth.Clock) Option {
	return func(c *serverConfig) {
		if clock == nil {
			c.setErr(btherr.Configuration("clock cannot be nil"))
			return
		}
		c.clock = clock
	}
}

// WithLogger sets the structured logger used for operational messages and errors.
func WithLogger(logger *slog.Logger) Option {
	return func(c *serverConfig) {
		if logger == nil {
			c.setErr(btherr.Configuration("logger cannot be nil"))
			return
		}
		c.logger = logger
	}
}

// WithAuditLogger sets the structured logger used for security audit records (sign-ins, refusals,
// and mutations). Keeping it separate from WithLogger ensures raising operational log levels does
// not silence audit records.
func WithAuditLogger(logger *slog.Logger) Option {
	return func(c *serverConfig) {
		if logger == nil {
			c.setErr(btherr.Configuration("auditLogger cannot be nil"))
			return
		}
		c.auditLogger = logger
	}
}

// WithLoginThrottleCapacity sets the maximum number of tracked keys in each login throttle map.
func WithLoginThrottleCapacity(capacity int) Option {
	return func(c *serverConfig) {
		if capacity < 1 {
			c.setErr(btherr.Configuration("loginThrottleCapacity must be at least 1"))
			return
		}
		c.loginThrottleCapacity = capacity
	}
}

// WithClientTimeout sets how long a client has to send its request, and again to take the response
// (default 10s). Store calls are not counted against this timeout.
func WithClientTimeout(timeout time.Duration) Option {
	return func(c *serverConfig) {
		if timeout <= 0 {
			c.setErr(btherr.Configuration("clientTimeout must be positive"))
			return
		}
		c.clientTimeout = timeout
	}
}

// WithMaxConcurrentRequests sets the maximum number of requests the server processes concurrently
// (default 64). Excess requests have their connection closed immediately (or receive 503 when
// mounted on a ResponseWriter that does not support hijacking).
func WithMaxConcurrentRequests(max int) Option {
	return func(c *serverConfig) {
		if max < 1 {
			c.setErr(btherr.Configuration("maxConcurrentRequests must be at least 1"))
			return
		}
		c.maxConcurrentRequests = max
	}
}

func newUserEntry(password string, role Role) (userEntry, error) {
	salt, err := randomSalt()
	if err != nil {
		return userEntry{}, err
	}
	return userEntry{
		salt:   salt,
		digest: digestSecret(salt, password),
		role:   role,
	}, nil
}

func randomSalt() ([]byte, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	return b, nil
}

func digestSecret(salt []byte, secret string) []byte {
	h := sha3.New384()
	_, _ = h.Write(salt)
	_, _ = h.Write([]byte(secret))
	return h.Sum(nil)
}
