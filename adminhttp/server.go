package adminhttp

import (
	"context"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/internal/btherr"
	"github.com/BonfireTrunk/bth4go/internal/jsonutil"
)

const (
	apiPrefix      = "/api/v1"
	sessionCookie  = "bth4j_session"
	csrfHeader     = "X-CSRF-Token"
	maxBodyBytes   = 64 * 1024
	defaultLimit   = 50
	schedulesLimit = 100
	upcomingLimit  = 8
	maxLimit       = 200

	// TODO(security): 'unsafe-eval' in script-src (and 'unsafe-inline' in style-src) is required by
	// the vendored zero-build Vue 3 runtime template compiler in dashboard/. Inline scripts remain
	// blocked and frame-ancestors is set to 'none'.
	htmlCSP = "default-src 'self'; script-src 'self' 'unsafe-eval'; " +
		"style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; connect-src 'self'; " +
		"base-uri 'self'; form-action 'self'; frame-ancestors 'none'"
)

type actorInfo struct {
	user     string
	role     Role
	csrf     string
	token    string
	isBearer bool
}

// Server exposes a JSON admin API over bth.AdminOps on net/http, optionally serving the static
// operator dashboard.
//
// An instance is one-shot for lifecycle methods: after Shutdown or Close it cannot be started
// again. Call Handler() to mount the API and dashboard into an existing net/http server or mux.
type Server struct {
	admin           bth.AdminOps
	addr            string
	users           map[string]userEntry
	bearerTokens    []bearerEntry
	sessionTTL      time.Duration
	staticFiles     *staticFiles
	corsOrigins     map[string]struct{}
	tlsConfig       *tls.Config
	secureCookie    *bool
	sessions        *sessions
	addressThrottle *loginThrottle
	userThrottle    *loginThrottle
	clientAddr      *clientAddress
	clientTimeout   time.Duration
	sem             chan struct{}
	throttleKeySalt []byte
	dummyUser       userEntry
	logger          *slog.Logger
	auditLogger     *slog.Logger

	forwardedHeaderIgnored atomic.Bool

	mu         sync.Mutex
	httpServer *http.Server
	listener   net.Listener
	stopped    bool
	serveWG    sync.WaitGroup
}

// NewServer constructs a configured Server. It validates options and opens any configured static
// directory without binding a network socket until Start or ListenAndServe is called.
func NewServer(admin bth.AdminOps, opts ...Option) (*Server, error) {
	if admin == nil {
		return nil, btherr.Configuration("admin is required")
	}
	cfg := defaultServerConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	if cfg.err != nil {
		return nil, cfg.err
	}
	if len(cfg.users) == 0 && len(cfg.bearerTokens) == 0 {
		return nil, btherr.Configuration("at least one user or bearer token is required")
	}
	if cfg.sessionTTL <= 0 {
		return nil, btherr.Configuration("sessionTTL must be positive")
	}
	if cfg.sessionTTL < time.Second {
		return nil, btherr.Configuration("sessionTTL must be at least one second")
	}
	if cfg.staticFS != nil && cfg.staticDir != "" {
		return nil, btherr.Configuration("cannot configure both staticFS and staticDir")
	}

	var sf *staticFiles
	if cfg.staticFS != nil {
		sf = newStaticFilesFromFS(cfg.staticFS)
	} else if cfg.staticDir != "" {
		var err error
		sf, err = newStaticFilesFromDir(cfg.staticDir)
		if err != nil {
			return nil, btherr.ConfigurationWrap("staticDir", err)
		}
	}

	clientAddr, err := parseTrustedProxies(cfg.trustedProxies)
	if err != nil {
		_ = sf.close()
		return nil, err
	}
	throttleSalt, err := randomSalt()
	if err != nil {
		_ = sf.close()
		return nil, fmt.Errorf("generate throttle salt: %w", err)
	}
	dummyRaw, err := randomSalt()
	if err != nil {
		_ = sf.close()
		return nil, fmt.Errorf("generate dummy password: %w", err)
	}
	dummyUser, err := newUserEntry(hex.EncodeToString(dummyRaw), RoleViewer)
	if err != nil {
		_ = sf.close()
		return nil, fmt.Errorf("create dummy user: %w", err)
	}

	keptUsers := make(map[string]struct{}, len(cfg.users))
	for name := range cfg.users {
		keptUsers[hex.EncodeToString(digestSecret(throttleSalt, name))] = struct{}{}
	}

	usersCopy := make(map[string]userEntry, len(cfg.users))
	maps.Copy(usersCopy, cfg.users)
	corsCopy := make(map[string]struct{}, len(cfg.corsOrigins))
	maps.Copy(corsCopy, cfg.corsOrigins)
	bearersCopy := append([]bearerEntry(nil), cfg.bearerTokens...)

	// TODO(security): Rate limiting is enforced by LoginThrottle on POST /api/v1/session per client
	// IP (/64 for IPv6) and per username. Authenticated dashboard routes poll every 5s and do not
	// apply global per-request rate limits; add proxy-level rate limiting if exposed beyond a
	// private operator network.
	return &Server{
		admin:           admin,
		addr:            cfg.addr,
		users:           usersCopy,
		bearerTokens:    bearersCopy,
		sessionTTL:      cfg.sessionTTL,
		staticFiles:     sf,
		corsOrigins:     corsCopy,
		tlsConfig:       cfg.tlsConfig,
		secureCookie:    cfg.secureCookie,
		sessions:        newSessions(cfg.clock, cfg.sessionTTL, maxSessions),
		addressThrottle: newLoginThrottle(cfg.clock, nil, cfg.loginThrottleCapacity),
		userThrottle:    newLoginThrottle(cfg.clock, keptUsers, cfg.loginThrottleCapacity),
		clientAddr:      clientAddr,
		clientTimeout:   cfg.clientTimeout,
		sem:             make(chan struct{}, cfg.maxConcurrentRequests),
		throttleKeySalt: throttleSalt,
		dummyUser:       dummyUser,
		logger:          cfg.logger,
		auditLogger:     cfg.auditLogger,
	}, nil
}

// Handler returns the http.Handler serving the admin API and optional static dashboard so callers
// can mount it into an existing net/http server or mux.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(s.serveHTTP)
}

// Start binds the configured address and begins serving in the background. Calling Start on an
// already-started server is a no-op. Calling Start after Shutdown or Close returns ErrIllegalState.
func (s *Server) Start(ctx context.Context) error {
	ln, srv, alreadyStarted, err := s.prepareStart(ctx)
	if err != nil || alreadyStarted {
		return err
	}
	go func() {
		defer s.serveWG.Done()
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			s.logger.Error("admin HTTP server stopped with error", "err", serveErr)
		}
	}()
	return nil
}

// ListenAndServe binds the configured address and blocks until Shutdown or Close is called.
// It returns nil when shut down cleanly.
func (s *Server) ListenAndServe() error {
	ln, srv, alreadyStarted, err := s.prepareStart(context.Background())
	if err != nil {
		return err
	}
	if alreadyStarted {
		return nil
	}
	done := make(chan error, 1)
	go func() {
		defer s.serveWG.Done()
		serveErr := srv.Serve(ln)
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
		done <- serveErr
	}()
	return <-done
}

func (s *Server) prepareStart(ctx context.Context) (net.Listener, *http.Server, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.stopped {
		return nil, nil, false, btherr.IllegalState(
			"admin HTTP server was stopped and cannot be started again; build a new server")
	}
	if s.httpServer != nil {
		return nil, nil, true, nil
	}

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.addr)
	if err != nil {
		return nil, nil, false, fmt.Errorf("bind admin HTTP server to %s: %w", s.addr, err)
	}
	scheme := "http"
	if s.tlsConfig != nil {
		ln = tls.NewListener(ln, s.tlsConfig.Clone())
		scheme = "https"
	}
	srv := &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: s.clientTimeout,
		IdleTimeout:       60 * time.Second,
	}
	s.listener = ln
	s.httpServer = srv
	// Register with serveWG while holding s.mu so a concurrent Shutdown cannot call
	// serveWG.Wait before Add(1).
	s.serveWG.Add(1)
	s.logger.Info("admin HTTP server listening", "scheme", scheme, "addr", ln.Addr().String())
	return ln, srv, false, nil
}

// Addr returns the bound listener address (e.g. "127.0.0.1:54321"), or "" when not started.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

// Port returns the bound TCP port, or 0 when not started.
func (s *Server) Port() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return 0
	}
	if tcp, ok := s.listener.Addr().(*net.TCPAddr); ok {
		return tcp.Port
	}
	return 0
}

// Shutdown gracefully stops the server, waiting for active requests until ctx expires.
// It is idempotent and marks the server permanently stopped.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return nil
	}
	s.stopped = true
	srv := s.httpServer
	s.httpServer = nil
	s.listener = nil
	s.mu.Unlock()

	var errs []error
	if srv != nil {
		if err := srv.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
		s.serveWG.Wait()
	}
	if err := s.staticFiles.close(); err != nil {
		errs = append(errs, err)
	}
	s.logger.Info("admin HTTP server stopped")
	return errors.Join(errs...)
}

// Close shuts down the server with a one-second grace period.
func (s *Server) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	return s.Shutdown(ctx)
}

type bodyCtxKey struct{}

type statusRecorder struct {
	http.ResponseWriter
	status       int
	writeArmed   bool
	writeTimeout time.Duration
	responseCtrl *http.ResponseController
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func (r *statusRecorder) armWrite() {
	if !r.writeArmed && r.responseCtrl != nil && r.writeTimeout > 0 {
		r.writeArmed = true
		_ = r.responseCtrl.SetWriteDeadline(time.Now().Add(r.writeTimeout))
	}
}

func (r *statusRecorder) WriteHeader(code int) {
	r.armWrite()
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(p []byte) (int, error) {
	r.armWrite()
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(p)
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	default:
		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "too many concurrent requests"})
		return
	}

	rc := http.NewResponseController(w)
	// Read the request body once under the client read deadline, then clear the deadline
	// before calling into AdminOps so store latency is never cut short by clientTimeout.
	if r.Body != nil {
		_ = rc.SetReadDeadline(time.Now().Add(s.clientTimeout))
		rawBody, readErr := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
		_ = rc.SetReadDeadline(time.Time{})
		if readErr != nil {
			s.logger.DebugContext(r.Context(), "admin request dropped: client did not send body within client timeout",
				"timeout", s.clientTimeout, "err", readErr)
			if conn, _, hijackErr := rc.Hijack(); hijackErr == nil {
				_ = conn.Close()
			}
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), bodyCtxKey{}, rawBody))
	}

	rec := &statusRecorder{
		ResponseWriter: w,
		writeTimeout:   s.clientTimeout,
		responseCtrl:   rc,
	}
	var actor *actorInfo
	rawPath := r.URL.EscapedPath()

	defer func() {
		if actor != nil {
			code := rec.status
			if code == 0 {
				code = http.StatusOK
			}
			s.securityLog(r.Context(), fmt.Sprintf(
				"Admin action %s %s by %s (%s) answered %d",
				r.Method, auditedRoute(rawPath), actor.user, actor.role.String(), code))
		}
		// Arm write deadline before returning so any net/http keep-alive teardown is also bounded.
		rec.armWrite()
	}()

	setCommonSecurityHeaders(rec.Header())
	allowedOrigin := s.applyCORS(rec, r)

	var err error
	switch {
	case r.Method == http.MethodOptions:
		s.handlePreflight(rec, allowedOrigin)
		return
	case rawPath == apiPrefix || strings.HasPrefix(rawPath, apiPrefix+"/"):
		err = s.handleAPI(rec, r, strings.TrimPrefix(rawPath, apiPrefix), &actor)
	case strings.HasPrefix(rawPath, "/api/"):
		err = newHTTPError(http.StatusNotFound, "not found")
	case r.Method == http.MethodGet:
		err = s.handleStatic(rec, r, rawPath)
	default:
		err = newHTTPError(http.StatusMethodNotAllowed, "method not allowed")
	}

	if err != nil {
		s.writeError(rec, r, rawPath, err)
	}
}

func setCommonSecurityHeaders(h http.Header) {
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
	// HSTS is intentionally omitted: RFC 6797 applies to every port on the hostname, so
	// sending it from the admin port could force HTTPS onto plain-HTTP services elsewhere on the host.
}

func (s *Server) isListedOrigin(origin string) bool {
	if origin == "" {
		return false
	}
	_, ok := s.corsOrigins[origin]
	return ok
}

func (s *Server) applyCORS(w http.ResponseWriter, r *http.Request) string {
	origin := r.Header.Get("Origin")
	if !s.isListedOrigin(origin) {
		return ""
	}
	h := w.Header()
	h.Set("Access-Control-Allow-Origin", origin)
	h.Set("Access-Control-Allow-Credentials", "true")
	h.Set("Access-Control-Expose-Headers", "Date")
	h.Add("Vary", "Origin")
	return origin
}

func (s *Server) handlePreflight(w http.ResponseWriter, allowedOrigin string) {
	if allowedOrigin != "" {
		h := w.Header()
		h.Set("Access-Control-Allow-Methods", "GET, POST, DELETE")
		h.Set("Access-Control-Allow-Headers", "Content-Type, X-CSRF-Token, Authorization")
		h.Set("Access-Control-Max-Age", "600")
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) writeError(w http.ResponseWriter, r *http.Request, rawPath string, err error) {
	if he, ok := errors.AsType[*httpError](err); ok {
		body := map[string]any{"error": he.msg}
		if he.code != "" {
			body["code"] = he.code
		}
		writeJSON(w, he.status, body)
		return
	}
	if ue, ok := errors.AsType[*bth.UnreadableTaskError](err); ok {
		s.logger.WarnContext(r.Context(), "admin request hit unreadable task",
			"method", r.Method, "route", routeTemplate(rawPath), "task_id", ue.TaskID)
		writeJSON(w, http.StatusUnprocessableEntity, map[string]any{
			"error": "the task has a stored value that cannot be read",
			"code":  "UNREADABLE_TASK",
		})
		return
	}
	if errors.Is(err, bth.ErrValidation) {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}
	s.logger.ErrorContext(r.Context(), "admin request failed",
		"method", r.Method, "route", routeTemplate(rawPath), "err", err)
	writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "internal error"})
}

func (s *Server) securityLog(ctx context.Context, msg string) {
	s.auditLogger.InfoContext(ctx, msg)
}

func (s *Server) handleAPI(w http.ResponseWriter, r *http.Request, rest string, actor **actorInfo) error {
	segments, err := parseSegments(rest)
	if err != nil {
		return err
	}
	if r.Method == http.MethodPost && len(segments) == 1 && segments[0] == "session" {
		return s.handleLogin(w, r)
	}

	auth, err := s.authenticate(r)
	if err != nil {
		return err
	}
	isLogout := r.Method == http.MethodDelete && len(segments) == 1 && segments[0] == "session"
	isMutation := r.Method != http.MethodGet && r.Method != http.MethodHead
	if isMutation {
		*actor = auth
		if !auth.isBearer {
			sent := r.Header.Get(csrfHeader)
			if sent == "" || subtle.ConstantTimeCompare([]byte(sent), []byte(auth.csrf)) != 1 {
				return newHTTPError(http.StatusForbidden, "missing or wrong CSRF token")
			}
		}
		if !isLogout && auth.role != RoleAdmin {
			return newHTTPError(http.StatusForbidden, "this action needs the ADMIN role")
		}
	}

	if len(segments) >= 2 && segments[0] == "tasks" && segments[1] == "by-key" {
		return s.handleByKey(w, r, segments)
	}
	if len(segments) == 0 || len(segments) > 3 {
		return newHTTPError(http.StatusNotFound, "not found")
	}
	first := segments[0]
	// Reject an encoded slash in the first segment so it cannot impersonate a multi-segment route.
	if strings.ContainsRune(first, '/') {
		return newHTTPError(http.StatusNotFound, "not found")
	}

	key := r.Method + " " + first
	var param string
	if len(segments) > 1 {
		key += "/{}"
		param = segments[1]
	}
	if len(segments) > 2 {
		key += "/" + segments[2]
	}

	ctx := r.Context()
	switch key {
	case "GET me":
		writeJSON(w, http.StatusOK, map[string]any{
			"user": auth.user,
			"role": auth.role.String(),
			"csrf": auth.csrf,
		})
		return nil
	case "DELETE session":
		return s.handleLogout(w, r, auth)
	case "GET health":
		return s.handleHealth(w)
	case "GET overview":
		body, err := s.buildOverview(ctx)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, body)
		return nil
	case "GET queues":
		body, err := s.buildQueues(ctx)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, body)
		return nil
	case "POST queues/{}/pause":
		return s.handlePauseQueue(ctx, w, param, true)
	case "POST queues/{}/resume":
		return s.handlePauseQueue(ctx, w, param, false)
	case "GET tasks":
		body, err := s.buildTasks(ctx, r)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, body)
		return nil
	case "GET tasks/{}":
		id, err := parseTaskID(param)
		if err != nil {
			return err
		}
		t, err := s.requireTask(ctx, id)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, toTaskViewJSON(*t))
		return nil
	case "GET tasks/{}/payload":
		id, err := parseTaskID(param)
		if err != nil {
			return err
		}
		t, err := s.requireTask(ctx, id)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, map[string]any{"payload": t.EncodedPayload()})
		return nil
	case "POST tasks/{}/retry":
		id, err := parseTaskID(param)
		if err != nil {
			return err
		}
		return s.handleRetry(ctx, w, r, id)
	case "POST tasks/{}/cancel":
		id, err := parseTaskID(param)
		if err != nil {
			return err
		}
		return s.handleCancel(ctx, w, r, id)
	case "DELETE tasks/{}":
		id, err := parseTaskID(param)
		if err != nil {
			return err
		}
		return s.handleDeleteTask(ctx, w, r, id)
	case "GET schedules":
		body, err := s.buildSchedules(ctx, r)
		if err != nil {
			return err
		}
		writeJSON(w, http.StatusOK, body)
		return nil
	case "GET schedules/{}":
		if param != "upcoming" {
			return newHTTPError(http.StatusNotFound, "not found")
		}
		q, err := parseQuery(r.URL.RawQuery)
		if err != nil {
			return err
		}
		lim, err := parseLimit(q, upcomingLimit)
		if err != nil {
			return err
		}
		list, err := s.admin.UpcomingSchedules(ctx, lim)
		if err != nil {
			return err
		}
		out := make([]scheduleJSON, 0, len(list))
		for _, item := range list {
			out = append(out, toScheduleJSON(item))
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	case "POST schedules/{}/pause":
		body, err := readJSONObject(w, r)
		if err != nil {
			return err
		}
		rev, err := parseScheduleRevision(body["revision"])
		if err != nil {
			return err
		}
		outcome, err := s.admin.PauseSchedule(ctx, param, rev, true)
		if err != nil {
			return err
		}
		return writeScheduleOutcome(w, outcome)
	case "POST schedules/{}/resume":
		body, err := readJSONObject(w, r)
		if err != nil {
			return err
		}
		rev, err := parseScheduleRevision(body["revision"])
		if err != nil {
			return err
		}
		outcome, err := s.admin.PauseSchedule(ctx, param, rev, false)
		if err != nil {
			return err
		}
		return writeScheduleOutcome(w, outcome)
	case "POST schedules/{}/trigger":
		body, err := readJSONObject(w, r)
		if err != nil {
			return err
		}
		rev, err := parseScheduleRevision(body["revision"])
		if err != nil {
			return err
		}
		outcome, err := s.admin.TriggerSchedule(ctx, param, rev)
		if err != nil {
			return err
		}
		return writeScheduleOutcome(w, outcome)
	case "DELETE schedules/{}":
		q, err := parseQuery(r.URL.RawQuery)
		if err != nil {
			return err
		}
		raw, ok := q["revision"]
		if !ok {
			return newHTTPError(http.StatusBadRequest, "revision is required")
		}
		rev, err := parseScheduleRevision(raw)
		if err != nil {
			return err
		}
		outcome, err := s.admin.DeleteSchedule(ctx, param, rev)
		if err != nil {
			return err
		}
		return writeScheduleOutcome(w, outcome)
	case "GET runners":
		list, err := s.admin.Runners(ctx)
		if err != nil {
			return err
		}
		out := make([]runnerJSON, 0, len(list))
		for _, item := range list {
			out = append(out, toRunnerJSON(item))
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	case "GET unserved":
		list, err := s.admin.UnservedWork(ctx, bth.DefaultUnservedWorkWindow)
		if err != nil {
			return err
		}
		out := make([]unservedJSON, 0, len(list))
		for _, item := range list {
			out = append(out, toUnservedJSON(item))
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	case "GET issues":
		list := s.admin.Issues()
		out := make([]issueJSON, 0, len(list))
		for _, item := range list {
			out = append(out, toIssueJSON(item))
		}
		writeJSON(w, http.StatusOK, out)
		return nil
	default:
		return newHTTPError(http.StatusNotFound, "not found")
	}
}

func (s *Server) handleByKey(w http.ResponseWriter, r *http.Request, segments []string) error {
	isRead := len(segments) == 2 && r.Method == http.MethodGet
	isCancel := len(segments) == 3 && r.Method == http.MethodPost && segments[2] == "cancel"
	if !isRead && !isCancel {
		return newHTTPError(http.StatusNotFound, "not found")
	}
	q, err := parseQuery(r.URL.RawQuery)
	if err != nil {
		return err
	}
	key, ok := q["key"]
	if !ok {
		return newHTTPError(http.StatusBadRequest, "key is required")
	}
	if err := bth.RequireUniqueKey(key); err != nil {
		return newHTTPError(http.StatusBadRequest, err.Error())
	}
	ctx := r.Context()
	if isRead {
		t, err := s.admin.TaskByKey(ctx, key)
		if err != nil {
			return err
		}
		if t == nil {
			return newHTTPError(http.StatusNotFound, "no task holds this key")
		}
		writeJSON(w, http.StatusOK, toTaskViewJSON(*t))
		return nil
	}
	body, err := readJSONObject(w, r)
	if err != nil {
		return err
	}
	reason, err := optionalString(body, "reason")
	if err != nil {
		return err
	}
	outcome, err := s.admin.CancelByKey(ctx, key, reason)
	if err != nil {
		return err
	}
	switch outcome {
	case bth.CancelNotFound:
		return errNotFound("no task holds this key")
	case bth.CancelFinished:
		return errWrongState("the task holding this key is already finished")
	case bth.CancelStale:
		return errStale("task")
	default:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "outcome": outcome.String()})
		return nil
	}
}

func (s *Server) handleHealth(w http.ResponseWriter) error {
	h := s.admin.Health()
	if h == nil {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	writeJSON(w, http.StatusOK, toHealthJSON(h))
	return nil
}

func (s *Server) userThrottleKey(name string) string {
	return hex.EncodeToString(digestSecret(s.throttleKeySalt, name))
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) error {
	client := s.resolveClientAddr(r)
	clientText := "unknown"
	if client.IsValid() {
		clientText = client.String()
	}
	if s.isCrossSite(r) {
		s.securityLog(r.Context(), fmt.Sprintf("Admin sign-in refused, sent by a page on another site, from %s", clientText))
		return newHTTPError(http.StatusForbidden, "a sign-in from a page on another site is refused")
	}
	addrKey := hex.EncodeToString(digestSecret(s.throttleKeySalt, throttleKey(client)))
	if wait := s.addressThrottle.attempt(addrKey); wait > 0 {
		if s.addressThrottle.firstRefusal(addrKey) {
			s.securityLog(r.Context(), fmt.Sprintf("Admin sign-in refused, too many attempts from %s", clientText))
		}
		return tooManyLogins(w, wait)
	}

	body, err := readJSONObject(w, r)
	if err != nil {
		return err
	}
	name, okUser := body["user"].(string)
	password, okPass := body["password"].(string)
	if !okUser || !okPass {
		return newHTTPError(http.StatusBadRequest, "user and password are required")
	}

	// Count every attempted username, known or not, so blocks never reveal which accounts exist.
	userKey := s.userThrottleKey(name)
	if wait := s.userThrottle.attempt(userKey); wait > 0 {
		s.addressThrottle.takeBack(addrKey)
		if s.userThrottle.firstRefusal(userKey) {
			s.securityLog(r.Context(), fmt.Sprintf(
				"Admin sign-in refused, too many attempts for the user with key %s, from %s",
				userKey, clientText))
		}
		return tooManyLogins(w, wait)
	}

	user, exists := s.users[name]
	checked := s.dummyUser
	if exists {
		checked = user
	}
	gotDigest := digestSecret(checked.salt, password)
	matches := subtle.ConstantTimeCompare(gotDigest, checked.digest) == 1
	if !exists || !matches {
		// Emit the same audit format for unknown usernames and wrong passwords.
		s.securityLog(r.Context(), fmt.Sprintf(
			"Admin sign-in refused for the user with key %s, from %s", userKey, clientText))
		return newHTTPError(http.StatusUnauthorized, "invalid credentials")
	}

	s.addressThrottle.takeBack(addrKey)
	s.userThrottle.takeBack(userKey)

	sess, err := s.sessions.create(name, user.role)
	if err != nil {
		return err
	}
	s.securityLog(r.Context(), fmt.Sprintf(
		"Admin sign-in of %s (%s) from %s", name, user.role.String(), clientText))
	w.Header().Add("Set-Cookie", s.formatSessionCookie(sess.token, int64(s.sessionTTL/time.Second), r))
	writeJSON(w, http.StatusOK, map[string]any{
		"csrf": sess.csrf,
		"user": name,
		"role": user.role.String(),
	})
	return nil
}

// isCrossSite checks Sec-Fetch-Site so same-origin sign-ins behind Host-rewriting reverse proxies
// succeed while cross-site and unlisted same-site browser sign-ins are refused.
func (s *Server) isCrossSite(r *http.Request) bool {
	site := strings.TrimSpace(r.Header.Get("Sec-Fetch-Site"))
	if site == "" || site == "same-origin" || site == "none" {
		return false
	}
	return !s.isListedOrigin(r.Header.Get("Origin"))
}

func tooManyLogins(w http.ResponseWriter, waitMillis int64) *httpError {
	w.Header().Set("Retry-After", strconv.FormatInt((waitMillis+999)/1000, 10))
	return newHTTPError(http.StatusTooManyRequests, "too many failed logins, try again later")
}

func (s *Server) resolveClientAddr(r *http.Request) netip.Addr {
	peer := parsePeerAddr(r.RemoteAddr)
	forwardedFor := r.Header.Values("X-Forwarded-For")
	if len(forwardedFor) > 0 && !s.clientAddr.trusts(peer) && s.forwardedHeaderIgnored.CompareAndSwap(false, true) {
		s.logger.Warn("login carried X-Forwarded-For from untrusted peer; header ignored (configure WithTrustedProxy if behind a reverse proxy)",
			"peer", peer.String())
	}
	return s.clientAddr.resolve(peer, forwardedFor)
}

func parsePeerAddr(remoteAddr string) netip.Addr {
	if ap, err := netip.ParseAddrPort(remoteAddr); err == nil {
		return ap.Addr().Unmap()
	}
	if host, _, err := net.SplitHostPort(remoteAddr); err == nil {
		if addr, ok := parseLiteralAddr(host); ok {
			return addr
		}
	}
	if addr, ok := parseLiteralAddr(remoteAddr); ok {
		return addr
	}
	return netip.Addr{}
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request, auth *actorInfo) error {
	s.sessions.remove(auth.token)
	w.Header().Set("Set-Cookie", s.formatSessionCookie("", 0, r))
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	return nil
}

func (s *Server) useSecureCookie(r *http.Request) bool {
	if s.secureCookie != nil {
		return *s.secureCookie
	}
	return s.tlsConfig != nil || r.TLS != nil
}

// formatSessionCookie builds the session cookie header.
//
// TODO(security): Cookie name "bth4j_session" is retained without a "__Host-" prefix for
// compatibility with plain-HTTP loopback development and the bth4j wire protocol. It is always
// HttpOnly, SameSite=Strict, Path=/, without Domain, and includes Secure whenever TLS is active
// or WithSecureCookie(true) is set behind a TLS-terminating proxy.
func (s *Server) formatSessionCookie(token string, maxAgeSeconds int64, r *http.Request) string {
	cookie := sessionCookie + "=" + token + "; HttpOnly; SameSite=Strict; Path=/; Max-Age=" + strconv.FormatInt(maxAgeSeconds, 10)
	if s.useSecureCookie(r) {
		cookie += "; Secure"
	}
	return cookie
}

func (s *Server) authenticate(r *http.Request) (*actorInfo, error) {
	if authz := r.Header.Get("Authorization"); authz != "" {
		return s.authenticateBearer(authz)
	}
	var token string
	for _, header := range r.Header.Values("Cookie") {
		for part := range strings.SplitSeq(header, ";") {
			pair := strings.TrimSpace(part)
			if after, ok := strings.CutPrefix(pair, sessionCookie+"="); ok {
				token = after
			}
		}
	}
	sess := s.sessions.find(token)
	if sess == nil {
		return nil, newHTTPError(http.StatusUnauthorized, "not signed in")
	}
	return &actorInfo{
		user:  sess.user,
		role:  sess.role,
		csrf:  sess.csrf,
		token: sess.token,
	}, nil
}

func (s *Server) authenticateBearer(header string) (*actorInfo, error) {
	scheme, rawToken, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || rawToken == "" || len(s.bearerTokens) == 0 {
		return nil, newHTTPError(http.StatusUnauthorized, "not signed in")
	}
	// Check every configured token without short-circuiting so response timing does not leak position.
	matchedIdx := -1
	for i, entry := range s.bearerTokens {
		got := digestSecret(entry.salt, rawToken)
		if subtle.ConstantTimeCompare(got, entry.digest) == 1 && matchedIdx < 0 {
			matchedIdx = i
		}
	}
	if matchedIdx < 0 {
		return nil, newHTTPError(http.StatusUnauthorized, "not signed in")
	}
	entry := s.bearerTokens[matchedIdx]
	return &actorInfo{
		user:     entry.name,
		role:     entry.role,
		isBearer: true,
	}, nil
}

func (s *Server) buildOverview(ctx context.Context) (overviewJSON, error) {
	rawCounts, err := s.admin.Counts(ctx)
	if err != nil {
		return overviewJSON{}, err
	}
	runners, err := s.admin.Runners(ctx)
	if err != nil {
		return overviewJSON{}, err
	}
	counts := make(map[string]countsJSON, len(rawCounts))
	var total bth.StateCounts
	for name, c := range rawCounts {
		counts[name] = toCountsJSON(c)
		total = total.Add(c)
	}
	return overviewJSON{
		Counts:  counts,
		Totals:  toCountsJSON(total),
		Runners: len(runners),
		Issues:  len(s.admin.Issues()),
		Health:  toHealthJSON(s.admin.Health()),
	}, nil
}

func (s *Server) buildQueues(ctx context.Context) ([]queueJSON, error) {
	rawCounts, err := s.admin.Counts(ctx)
	if err != nil {
		return nil, err
	}
	queues, err := s.admin.Queues(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]queueJSON, 0, len(queues))
	for _, q := range queues {
		out = append(out, toQueueJSON(q, rawCounts[q.Name]))
	}
	return out, nil
}

func (s *Server) handlePauseQueue(ctx context.Context, w http.ResponseWriter, name string, paused bool) error {
	queues, err := s.admin.Queues(ctx)
	if err != nil {
		return err
	}
	found := false
	for _, q := range queues {
		if q.Name == name {
			found = true
			break
		}
	}
	if !found {
		return newHTTPError(http.StatusNotFound, "unknown queue")
	}
	if err := s.admin.PauseQueue(ctx, name, paused); err != nil {
		if errors.Is(err, bth.ErrValidation) {
			return newHTTPError(http.StatusNotFound, "unknown queue")
		}
		return err
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	return nil
}

func (s *Server) buildTasks(ctx context.Context, r *http.Request) (taskPageJSON, error) {
	q, err := parseQuery(r.URL.RawQuery)
	if err != nil {
		return taskPageJSON{}, err
	}
	stateName, ok := q["state"]
	if !ok {
		return taskPageJSON{}, newHTTPError(http.StatusBadRequest, "state is required")
	}
	state, err := bth.ParseTaskState(strings.ToUpper(stateName))
	if err != nil {
		return taskPageJSON{}, newHTTPError(http.StatusBadRequest, "unknown state")
	}
	lim, err := parseLimit(q, defaultLimit)
	if err != nil {
		return taskPageJSON{}, err
	}
	var queuePtr *string
	if qName := q["queue"]; qName != "" {
		queuePtr = &qName
	}
	var cursorPtr *string
	if cursor := q["cursor"]; cursor != "" {
		cursorPtr = &cursor
	}
	page, err := s.admin.Tasks(ctx, state, queuePtr, cursorPtr, lim)
	if err != nil {
		return taskPageJSON{}, err
	}
	items := make([]taskViewJSON, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, toTaskViewJSON(item))
	}
	return taskPageJSON{Items: items, Next: page.Next}, nil
}

func (s *Server) buildSchedules(ctx context.Context, r *http.Request) (schedulePageJSON, error) {
	q, err := parseQuery(r.URL.RawQuery)
	if err != nil {
		return schedulePageJSON{}, err
	}
	lim, err := parseLimit(q, schedulesLimit)
	if err != nil {
		return schedulePageJSON{}, err
	}
	var cursorPtr *string
	if cursor := q["cursor"]; cursor != "" {
		cursorPtr = &cursor
	}
	page, err := s.admin.Schedules(ctx, cursorPtr, lim)
	if err != nil {
		return schedulePageJSON{}, err
	}
	items := make([]scheduleJSON, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, toScheduleJSON(item))
	}
	return schedulePageJSON{Items: items, Next: page.Next}, nil
}

func (s *Server) handleRetry(ctx context.Context, w http.ResponseWriter, r *http.Request, id int64) error {
	body, err := readJSONObject(w, r)
	if err != nil {
		return err
	}
	rev, err := parseTaskRevision(body["revision"])
	if err != nil {
		return err
	}
	outcome, err := s.admin.Retry(ctx, id, rev)
	if err != nil {
		return err
	}
	switch outcome {
	case bth.RetryNotFound:
		return errNotFound("there is no such task")
	case bth.RetryStale:
		return errStale("task")
	case bth.RetryNotRetryable:
		return errWrongState("only a dead, cancelled or expired task can be retried")
	case bth.RetryRetried:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		return nil
	default:
		return fmt.Errorf("unexpected retry outcome: %v", outcome)
	}
}

func (s *Server) handleCancel(ctx context.Context, w http.ResponseWriter, r *http.Request, id int64) error {
	body, err := readJSONObject(w, r)
	if err != nil {
		return err
	}
	rev, err := parseTaskRevision(body["revision"])
	if err != nil {
		return err
	}
	reason, err := optionalString(body, "reason")
	if err != nil {
		return err
	}
	outcome, err := s.admin.Cancel(ctx, id, rev, reason)
	if err != nil {
		return err
	}
	switch outcome {
	case bth.CancelNotFound:
		return errNotFound("there is no such task")
	case bth.CancelStale:
		return errStale("task")
	case bth.CancelFinished:
		return errWrongState("the task has finished and cannot be cancelled")
	default:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "outcome": outcome.String()})
		return nil
	}
}

func (s *Server) handleDeleteTask(ctx context.Context, w http.ResponseWriter, r *http.Request, id int64) error {
	q, err := parseQuery(r.URL.RawQuery)
	if err != nil {
		return err
	}
	raw, ok := q["revision"]
	if !ok {
		return newHTTPError(http.StatusBadRequest, "revision is required")
	}
	rev, err := parseTaskRevision(raw)
	if err != nil {
		return err
	}
	outcome, err := s.admin.Delete(ctx, id, rev)
	if err != nil {
		return err
	}
	switch outcome {
	case bth.DeleteNotFound:
		return errNotFound("there is no such task")
	case bth.DeleteStale:
		return errStale("task")
	case bth.DeleteLeased:
		return errWrongState("a task that is running cannot be deleted")
	case bth.DeleteDeleted:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		return nil
	default:
		return fmt.Errorf("unexpected delete outcome: %v", outcome)
	}
}

func (s *Server) requireTask(ctx context.Context, id int64) (*bth.TaskView, error) {
	t, err := s.admin.Task(ctx, id)
	if err != nil {
		return nil, err
	}
	if t == nil {
		return nil, newHTTPError(http.StatusNotFound, "unknown task")
	}
	return t, nil
}

func writeScheduleOutcome(w http.ResponseWriter, outcome bth.ScheduleOutcome) error {
	switch outcome {
	case bth.ScheduleNotFound:
		return errNotFound("there is no such schedule")
	case bth.ScheduleStale:
		return errStale("schedule")
	case bth.ScheduleApplied:
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
		return nil
	default:
		return fmt.Errorf("unexpected schedule outcome: %v", outcome)
	}
}

func errNotFound(msg string) *httpError {
	return newCodedHTTPError(http.StatusNotFound, msg, "NOT_FOUND")
}

func errStale(what string) *httpError {
	return newCodedHTTPError(http.StatusConflict, "the "+what+" changed since it was loaded", "STALE")
}

func errWrongState(msg string) *httpError {
	return newCodedHTTPError(http.StatusConflict, msg, "WRONG_STATE")
}

func (s *Server) handleStatic(w http.ResponseWriter, r *http.Request, rawPath string) error {
	if s.staticFiles == nil {
		if rawPath == "/" {
			writeJSON(w, http.StatusOK, map[string]any{"name": "bth4go admin", "api": apiPrefix})
			return nil
		}
		return newHTTPError(http.StatusNotFound, "not found")
	}
	decodedPath, err := url.PathUnescape(rawPath)
	if err != nil {
		return newHTTPError(http.StatusBadRequest, "malformed URL encoding")
	}
	resource, err := s.staticFiles.find(decodedPath)
	if err != nil {
		return err
	}
	if resource == nil {
		return newHTTPError(http.StatusNotFound, "not found")
	}
	h := w.Header()
	h.Set("Content-Type", resource.contentType)
	h.Set("Cache-Control", "no-cache")
	if resource.isHTML() {
		h.Set("Content-Security-Policy", htmlCSP)
	}
	h.Set("ETag", resource.etag)
	if resource.matches(r.Header.Values("If-None-Match")) {
		w.WriteHeader(http.StatusNotModified)
		return nil
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(resource.body)
	return nil
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"internal error"}`))
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/json; charset=utf-8")
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func isJSONContentType(ct string) bool {
	if ct == "" {
		return false
	}
	mediaType, _, _ := strings.Cut(ct, ";")
	return strings.EqualFold(strings.TrimSpace(mediaType), "application/json")
}

func readJSONObject(w http.ResponseWriter, r *http.Request) (map[string]any, error) {
	if !isJSONContentType(r.Header.Get("Content-Type")) {
		return nil, newHTTPError(http.StatusUnsupportedMediaType, "the request body must be JSON, sent with Content-Type: application/json")
	}
	var data []byte
	if preRead, ok := r.Context().Value(bodyCtxKey{}).([]byte); ok {
		data = preRead
	} else if r.Body != nil {
		var err error
		data, err = io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
		if err != nil {
			return nil, newHTTPError(http.StatusBadRequest, "malformed JSON")
		}
	}
	if len(data) > maxBodyBytes {
		return nil, newHTTPError(http.StatusBadRequest, "request body too large")
	}
	val, err := jsonutil.ParseStrict(string(data))
	if err != nil {
		return nil, newHTTPError(http.StatusBadRequest, "malformed JSON")
	}
	obj, ok := val.(map[string]any)
	if !ok {
		return nil, newHTTPError(http.StatusBadRequest, "a JSON object is required")
	}
	return obj, nil
}

func optionalString(body map[string]any, field string) (string, error) {
	raw, exists := body[field]
	if !exists || raw == nil {
		return "", nil
	}
	s, ok := raw.(string)
	if !ok {
		return "", newHTTPError(http.StatusBadRequest, field+" must be a string")
	}
	return s, nil
}

func parseTaskID(raw string) (int64, error) {
	return parseNonNegInt64(raw, "id")
}

func parseNonNegInt64(raw, what string) (int64, error) {
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, newHTTPError(http.StatusBadRequest, what+" is not a number")
	}
	if v < 0 {
		return 0, newHTTPError(http.StatusBadRequest, what+" must not be negative")
	}
	return v, nil
}

func parseLimit(q map[string]string, fallback int) (int, error) {
	raw, ok := q["limit"]
	if !ok {
		return fallback, nil
	}
	v, err := parseNonNegInt64(raw, "limit")
	if err != nil {
		return 0, err
	}
	if v < 1 {
		return 0, newHTTPError(http.StatusBadRequest, "limit must be at least 1")
	}
	return int(min(v, int64(maxLimit))), nil
}

func parseTaskRevision(raw any) (int, error) {
	v, err := parseScheduleRevision(raw)
	if err != nil {
		return 0, err
	}
	if v < math.MinInt32 || v > math.MaxInt32 {
		return 0, newHTTPError(http.StatusBadRequest, "revision is not a valid number")
	}
	return int(v), nil
}

func parseScheduleRevision(raw any) (int64, error) {
	switch v := raw.(type) {
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, newHTTPError(http.StatusBadRequest, "revision is not a valid number")
		}
		return n, nil
	case json.Number:
		n, err := strconv.ParseInt(string(v), 10, 64)
		if err != nil {
			return 0, newHTTPError(http.StatusBadRequest, "revision is not a valid number")
		}
		return n, nil
	default:
		return 0, newHTTPError(http.StatusBadRequest, "revision is required")
	}
}

func parseSegments(rest string) ([]string, error) {
	var out []string
	for part := range strings.SplitSeq(rest, "/") {
		if part == "" {
			continue
		}
		decoded, err := url.PathUnescape(part)
		if err != nil {
			return nil, newHTTPError(http.StatusBadRequest, "malformed URL encoding")
		}
		out = append(out, decoded)
	}
	return out, nil
}

func parseQuery(raw string) (map[string]string, error) {
	out := make(map[string]string)
	if raw == "" {
		return out, nil
	}
	for pair := range strings.SplitSeq(raw, "&") {
		eq := strings.IndexByte(pair, '=')
		if eq <= 0 {
			continue
		}
		k, err := url.QueryUnescape(pair[:eq])
		if err != nil {
			return nil, newHTTPError(http.StatusBadRequest, "malformed URL encoding")
		}
		v, err := url.QueryUnescape(pair[eq+1:])
		if err != nil {
			return nil, newHTTPError(http.StatusBadRequest, "malformed URL encoding")
		}
		out[k] = v
	}
	return out, nil
}

// routeTemplate replaces path parameters with "{}" so logs never record sensitive keys or names.
func routeTemplate(rawPath string) string {
	if rawPath != apiPrefix && !strings.HasPrefix(rawPath, apiPrefix+"/") {
		return "(non-api path)"
	}
	var parts []string
	for part := range strings.SplitSeq(strings.TrimPrefix(rawPath, apiPrefix), "/") {
		if part != "" {
			parts = append(parts, part)
		}
	}
	byKey := len(parts) >= 2 && parts[0] == "tasks" && parts[1] == "by-key"
	if !byKey && len(parts) >= 2 {
		parts[1] = "{}"
	}
	if byKey && len(parts) >= 3 && !(len(parts) == 3 && parts[2] == "cancel") {
		parts[2] = "{}"
	}
	if len(parts) > 4 {
		parts = parts[:4]
	}
	return apiPrefix + "/" + strings.Join(parts, "/")
}

// auditedRoute preserves numeric task IDs in mutation audit logs while masking all other path params.
func auditedRoute(rawPath string) string {
	tmpl := routeTemplate(rawPath)
	parts := strings.Split(rawPath, "/")
	// "", "api", "v1", "tasks", id
	if len(parts) >= 5 && parts[3] == "tasks" && isDigits1To19(parts[4]) {
		return strings.Replace(tmpl, "{}", parts[4], 1)
	}
	return tmpl
}

func isDigits1To19(s string) bool {
	if len(s) == 0 || len(s) > 19 {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
