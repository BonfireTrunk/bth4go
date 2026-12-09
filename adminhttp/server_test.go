package adminhttp

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/BonfireTrunk/bth4go"
	"github.com/BonfireTrunk/bth4go/bthtest"
	"github.com/BonfireTrunk/bth4go/dashboard"
	"github.com/BonfireTrunk/bth4go/internal/btherr"
)

type loginSession struct {
	cookie    string
	csrf      string
	setCookie string
}

type testHarness struct {
	t      *testing.T
	ops    *fakeAdminOps
	clock  *bthtest.MutableClock
	server *Server
	client *http.Client
	scheme string
}

func newHarness(t *testing.T, extraOpts ...Option) *testHarness {
	t.Helper()
	ops := newFakeAdminOps()
	ops.queues = append(ops.queues, bth.QueueInfo{ID: 1, Name: "default", Paused: false})
	ops.counts["default"] = bth.StateCounts{Queued: 3, Scheduled: 1, Leased: 2, Succeeded: 10, Dead: 4, Cancelled: 0, Expired: 1}
	ops.counts["mail"] = bth.StateCounts{Queued: 1, Succeeded: 5, Cancelled: 2}
	p1 := `{"to":"a"}`
	p3 := "x"
	p4 := "y"
	ops.tasks[1] = makeFakeTask(1, 7, bth.StateDead, "default", &p1)
	ops.tasks[2] = makeFakeTask(2, 1, bth.StateDead, "mail", nil)
	ops.tasks[3] = makeFakeTask(3, 1, bth.StateQueued, "default", &p3)
	ops.tasks[4] = makeFakeTask(4, 2, bth.StateDead, "default", &p4)

	clock := newTestClock()
	opts := []Option{
		WithBind("127.0.0.1", 0),
		WithUser("alice", "s3cret", RoleAdmin),
		WithUser("victor", "view", RoleViewer),
		WithClock(clock),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithAuditLogger(slog.New(slog.DiscardHandler)),
	}
	opts = append(opts, extraOpts...)
	srv, err := NewServer(ops, opts...)
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	if err := srv.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		_ = srv.Close()
	})
	return &testHarness{
		t:      t,
		ops:    ops,
		clock:  clock,
		server: srv,
		client: &http.Client{Timeout: 5 * time.Second},
		scheme: "http",
	}
}

func (h *testHarness) url(path string) string {
	return fmt.Sprintf("%s://127.0.0.1:%d%s", h.scheme, h.server.Port(), path)
}

type httpResp struct {
	status  int
	headers http.Header
	body    string
}

func (h *testHarness) send(method, path string, login *loginSession, body string, hdrs ...string) httpResp {
	h.t.Helper()
	var bodyReader io.Reader
	if body != "" {
		bodyReader = strings.NewReader(body)
	}
	req, err := http.NewRequestWithContext(h.t.Context(), method, h.url(path), bodyReader)
	if err != nil {
		h.t.Fatalf("NewRequest(%s %s): %v", method, path, err)
	}
	if login != nil {
		req.Header.Set("Cookie", login.cookie)
	}
	hasCT := false
	for i := 0; i+1 < len(hdrs); i += 2 {
		if strings.EqualFold(hdrs[i], "Content-Type") {
			hasCT = true
			if hdrs[i+1] == "" {
				continue
			}
		}
		req.Header.Add(hdrs[i], hdrs[i+1])
	}
	if body != "" && !hasCT {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := h.client.Do(req)
	if err != nil {
		h.t.Fatalf("Do(%s %s): %v", method, path, err)
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		h.t.Fatalf("ReadAll: %v", err)
	}
	return httpResp{status: res.StatusCode, headers: res.Header, body: string(raw)}
}

func (h *testHarness) get(path string, login *loginSession) httpResp {
	return h.send(http.MethodGet, path, login, "")
}

func (h *testHarness) mutate(method, path string, login *loginSession, body string) httpResp {
	return h.send(method, path, login, body, csrfHeader, login.csrf)
}

func (h *testHarness) rawLogin(user, password string, hdrs ...string) httpResp {
	payload, _ := json.Marshal(map[string]string{"user": user, "password": password})
	return h.send(http.MethodPost, "/api/v1/session", nil, string(payload), hdrs...)
}

func (h *testHarness) login(user, password string) *loginSession {
	h.t.Helper()
	res := h.rawLogin(user, password)
	if res.status != http.StatusOK {
		h.t.Fatalf("login(%s): status=%d body=%s", user, res.status, res.body)
	}
	setCookie := res.headers.Get("Set-Cookie")
	semi := strings.IndexByte(setCookie, ';')
	if semi < 0 {
		h.t.Fatalf("unexpected Set-Cookie: %q", setCookie)
	}
	obj := parseJSONMap(h.t, res.body)
	return &loginSession{
		cookie:    setCookie[:semi],
		csrf:      obj["csrf"].(string),
		setCookie: setCookie,
	}
}

func (h *testHarness) admin() *loginSession  { return h.login("alice", "s3cret") }
func (h *testHarness) viewer() *loginSession { return h.login("victor", "view") }

func parseJSONMap(t *testing.T, body string) map[string]any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(body))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("decode JSON object %q: %v", body, err)
	}
	return m
}

func parseJSONSlice(t *testing.T, body string) []map[string]any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(body))
	dec.UseNumber()
	var s []map[string]any
	if err := dec.Decode(&s); err != nil {
		t.Fatalf("decode JSON array %q: %v", body, err)
	}
	return s
}

func pageItems(t *testing.T, page map[string]any) []map[string]any {
	t.Helper()
	raw, ok := page["items"].([]any)
	if !ok {
		t.Fatalf("page missing items array: %v", page)
	}
	out := make([]map[string]any, len(raw))
	for i, item := range raw {
		out[i] = item.(map[string]any)
	}
	return out
}

func assertRefusal(t *testing.T, res httpResp, wantStatus int, wantCode, wantMsg string) {
	t.Helper()
	if res.status != wantStatus {
		t.Fatalf("status=%d, want %d (body=%s)", res.status, wantStatus, res.body)
	}
	m := parseJSONMap(t, res.body)
	if m["code"] != wantCode || m["error"] != wantMsg || len(m) != 2 {
		t.Fatalf("got %v, want {code:%q error:%q}", m, wantCode, wantMsg)
	}
}

func TestLoginSessionsCSRFAndRBAC(t *testing.T) {
	t.Parallel()

	t.Run("login sets hardened cookie and security headers", func(t *testing.T) {
		h := newHarness(t)
		res := h.rawLogin("alice", "s3cret")
		if res.status != 200 {
			t.Fatalf("status=%d body=%s", res.status, res.body)
		}
		cookie := res.headers.Get("Set-Cookie")
		for _, want := range []string{"bth4j_session=", "HttpOnly", "SameSite=Strict", "Path=/"} {
			if !strings.Contains(cookie, want) {
				t.Fatalf("cookie %q missing %q", cookie, want)
			}
		}
		if strings.Contains(cookie, "Secure") {
			t.Fatalf("plain HTTP cookie should not have Secure: %q", cookie)
		}
		body := parseJSONMap(t, res.body)
		if body["user"] != "alice" || body["role"] != "ADMIN" {
			t.Fatalf("unexpected body: %v", body)
		}
		if len(body["csrf"].(string)) != 43 {
			t.Fatalf("csrf length = %d, want 43", len(body["csrf"].(string)))
		}
		if res.headers.Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("missing nosniff header")
		}
		if res.headers.Get("X-Frame-Options") != "DENY" {
			t.Fatalf("missing X-Frame-Options: DENY")
		}
		if res.headers.Get("Referrer-Policy") != "no-referrer" {
			t.Fatalf("missing Referrer-Policy: no-referrer")
		}
		if res.headers.Get("Cache-Control") != "no-store" {
			t.Fatalf("missing Cache-Control: no-store")
		}
	})

	t.Run("login denied for wrong password unknown user and bad body", func(t *testing.T) {
		h := newHarness(t)
		if res := h.rawLogin("alice", "nope"); res.status != 401 || res.headers.Get("Set-Cookie") != "" {
			t.Fatalf("wrong password: status=%d cookie=%q", res.status, res.headers.Get("Set-Cookie"))
		}
		if res := h.rawLogin("nobody", "s3cret"); res.status != 401 {
			t.Fatalf("unknown user: status=%d", res.status)
		}
		if res := h.send(http.MethodPost, "/api/v1/session", nil, `{"user":"alice"}`); res.status != 400 {
			t.Fatalf("missing password: status=%d", res.status)
		}
		if res := h.send(http.MethodPost, "/api/v1/session", nil, "not json"); res.status != 400 {
			t.Fatalf("malformed json: status=%d", res.status)
		}
	})

	t.Run("oversized body rejected with 400", func(t *testing.T) {
		h := newHarness(t)
		big := `{"user":"alice","password":"` + strings.Repeat("a", maxBodyBytes+100) + `"}`
		res := h.send(http.MethodPost, "/api/v1/session", nil, big)
		if res.status != 400 {
			t.Fatalf("oversized body status=%d, want 400 (body=%s)", res.status, res.body)
		}
	})

	t.Run("unauthenticated and unknown session get 401", func(t *testing.T) {
		h := newHarness(t)
		if h.get("/api/v1/me", nil).status != 401 {
			t.Fatal("expected 401 without cookie")
		}
		if h.get("/api/v1/overview", &loginSession{cookie: "bth4j_session=bogus"}).status != 401 {
			t.Fatal("expected 401 for bogus cookie")
		}
		if h.send(http.MethodPost, "/api/v1/queues/default/pause", nil, "").status != 401 {
			t.Fatal("expected 401 on unauthenticated mutation")
		}
	})

	t.Run("me reports user role and csrf", func(t *testing.T) {
		h := newHarness(t)
		v := h.viewer()
		m := parseJSONMap(t, h.get("/api/v1/me", v).body)
		if m["user"] != "victor" || m["role"] != "VIEWER" || m["csrf"] != v.csrf || len(m) != 3 {
			t.Fatalf("unexpected /me: %v", m)
		}
	})

	t.Run("logout ends session and viewers may log out", func(t *testing.T) {
		h := newHarness(t)
		v := h.viewer()
		if res := h.mutate(http.MethodDelete, "/api/v1/session", v, ""); res.status != 200 {
			t.Fatalf("logout status=%d", res.status)
		}
		if res := h.get("/api/v1/me", v); res.status != 401 {
			t.Fatalf("after logout /me status=%d", res.status)
		}
	})

	t.Run("every mutation is forbidden for viewers", func(t *testing.T) {
		h := newHarness(t)
		h.ops.schedules = append(h.ops.schedules, makeFakeSchedule("nightly"))
		v := h.viewer()
		rev := `{"revision":"1"}`
		reqs := []httpResp{
			h.mutate(http.MethodPost, "/api/v1/queues/default/pause", v, ""),
			h.mutate(http.MethodPost, "/api/v1/queues/default/resume", v, ""),
			h.mutate(http.MethodPost, "/api/v1/tasks/1/retry", v, rev),
			h.mutate(http.MethodPost, "/api/v1/tasks/1/cancel", v, rev),
			h.mutate(http.MethodPost, "/api/v1/tasks/by-key/cancel?key=order-1", v, "{}"),
			h.mutate(http.MethodDelete, "/api/v1/tasks/1?revision=7", v, ""),
			h.mutate(http.MethodPost, "/api/v1/schedules/nightly/pause", v, rev),
			h.mutate(http.MethodPost, "/api/v1/schedules/nightly/resume", v, rev),
			h.mutate(http.MethodPost, "/api/v1/schedules/nightly/trigger", v, rev),
			h.mutate(http.MethodDelete, "/api/v1/schedules/nightly?revision=5", v, ""),
		}
		for i, res := range reqs {
			if res.status != 403 {
				t.Fatalf("req %d: status=%d, want 403", i, res.status)
			}
		}
		if len(h.ops.recordedCalls()) != 0 {
			t.Fatalf("viewer caused admin calls: %v", h.ops.recordedCalls())
		}
	})

	t.Run("mutations require matching CSRF token", func(t *testing.T) {
		h := newHarness(t)
		a := h.admin()
		b := h.admin()
		if h.send(http.MethodPost, "/api/v1/tasks/1/retry", a, `{"revision":"7"}`).status != 403 {
			t.Fatal("missing CSRF must be 403")
		}
		if h.send(http.MethodPost, "/api/v1/tasks/1/retry", a, `{"revision":"7"}`, csrfHeader, "wrong").status != 403 {
			t.Fatal("wrong CSRF must be 403")
		}
		if h.send(http.MethodPost, "/api/v1/tasks/1/retry", a, `{"revision":"7"}`, csrfHeader, b.csrf).status != 403 {
			t.Fatal("other session CSRF must be 403")
		}
		if h.send(http.MethodDelete, "/api/v1/tasks/1?revision=7", a, "").status != 403 {
			t.Fatal("DELETE without CSRF must be 403")
		}
		if h.send(http.MethodDelete, "/api/v1/session", a, "").status != 403 {
			t.Fatal("logout without CSRF must be 403")
		}
		if len(h.ops.recordedCalls()) != 0 {
			t.Fatalf("unexpected calls: %v", h.ops.recordedCalls())
		}
	})

	t.Run("session expires fixed TTL after sign-in and cannot mutate after expiry or logout", func(t *testing.T) {
		h := newHarness(t, WithSessionTTL(10*time.Minute))
		a := h.admin()
		if !strings.Contains(a.setCookie, "Max-Age=600") {
			t.Fatalf("cookie missing Max-Age=600: %q", a.setCookie)
		}
		h.clock.Advance(6 * time.Minute)
		me := h.get("/api/v1/me", a)
		if me.status != 200 || me.headers.Get("Set-Cookie") != "" {
			t.Fatalf("at 6m: status=%d setCookie=%q", me.status, me.headers.Get("Set-Cookie"))
		}
		h.clock.Advance(4*time.Minute - time.Millisecond)
		if h.get("/api/v1/me", a).status != 200 {
			t.Fatal("expected valid 1ms before TTL")
		}
		h.clock.Advance(time.Millisecond)
		if h.get("/api/v1/me", a).status != 401 {
			t.Fatal("expected 401 at TTL")
		}
		if h.mutate(http.MethodPost, "/api/v1/tasks/1/retry", a, `{"revision":"7"}`).status != 401 {
			t.Fatal("expired session mutation must be 401")
		}
		a2 := h.admin()
		if h.mutate(http.MethodDelete, "/api/v1/session", a2, "").status != 200 {
			t.Fatal("logout failed")
		}
		if h.mutate(http.MethodPost, "/api/v1/tasks/1/retry", a2, `{"revision":"7"}`).status != 401 {
			t.Fatal("logged out session mutation must be 401")
		}
	})

	t.Run("bearer token auth supports read and CSRF-free mutations with RBAC", func(t *testing.T) {
		h := newHarness(t,
			WithBearerToken("ops-bot", "tok-admin-secret", RoleOperator),
			WithBearerToken("ro-bot", "tok-viewer-secret", RoleViewer),
		)
		// Valid admin bearer token can read and mutate without CSRF header.
		me := h.send(http.MethodGet, "/api/v1/me", nil, "", "Authorization", "Bearer tok-admin-secret")
		if me.status != 200 {
			t.Fatalf("bearer /me status=%d body=%s", me.status, me.body)
		}
		meObj := parseJSONMap(t, me.body)
		if meObj["user"] != "ops-bot" || meObj["role"] != "ADMIN" {
			t.Fatalf("unexpected bearer /me: %v", meObj)
		}
		if res := h.send(http.MethodPost, "/api/v1/tasks/1/retry", nil, `{"revision":"7"}`, "Authorization", "Bearer tok-admin-secret"); res.status != 200 {
			t.Fatalf("bearer admin retry status=%d body=%s", res.status, res.body)
		}
		// Viewer bearer token can read, cannot mutate.
		if res := h.send(http.MethodGet, "/api/v1/queues", nil, "", "Authorization", "Bearer tok-viewer-secret"); res.status != 200 {
			t.Fatalf("bearer viewer read status=%d", res.status)
		}
		if res := h.send(http.MethodPost, "/api/v1/tasks/1/retry", nil, `{"revision":"7"}`, "Authorization", "Bearer tok-viewer-secret"); res.status != 403 {
			t.Fatalf("bearer viewer mutate status=%d, want 403", res.status)
		}
		// Invalid bearer token fails with 401 even when valid session cookie is also sent.
		a := h.admin()
		if res := h.send(http.MethodGet, "/api/v1/me", a, "", "Authorization", "Bearer wrong-token"); res.status != 401 {
			t.Fatalf("bad bearer with cookie status=%d, want 401", res.status)
		}
	})
}

func TestLoginThrottleHTTP(t *testing.T) {
	t.Parallel()

	t.Run("repeated failures block address until delay passes", func(t *testing.T) {
		h := newHarness(t)
		for range 5 {
			if h.rawLogin("alice", "bad").status != 401 {
				t.Fatal("expected 401")
			}
		}
		blocked := h.rawLogin("alice", "s3cret")
		if blocked.status != 429 || blocked.headers.Get("Retry-After") == "" {
			t.Fatalf("blocked status=%d retryAfter=%q", blocked.status, blocked.headers.Get("Retry-After"))
		}
		h.clock.Advance(11 * time.Second)
		if h.rawLogin("alice", "s3cret").status != 200 {
			t.Fatal("expected 200 after block expires")
		}
	})

	t.Run("user throttle blocks only that user across addresses and hides user existence", func(t *testing.T) {
		h := newHarness(t, WithTrustedProxy("127.0.0.1"))
		for i := 1; i <= 5; i++ {
			if h.rawLogin("alice", "bad", "X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i)).status != 401 {
				t.Fatal("expected 401")
			}
			if h.rawLogin("nobody", "bad", "X-Forwarded-For", fmt.Sprintf("198.51.100.%d", i)).status != 401 {
				t.Fatal("expected 401")
			}
		}
		known := h.rawLogin("alice", "s3cret", "X-Forwarded-For", "203.0.113.50")
		unknown := h.rawLogin("nobody", "bad", "X-Forwarded-For", "198.51.100.50")
		if known.status != 429 || unknown.status != 429 {
			t.Fatalf("known=%d unknown=%d, want 429", known.status, unknown.status)
		}
		if known.body != unknown.body || known.headers.Get("Retry-After") != unknown.headers.Get("Retry-After") {
			t.Fatalf("known and unknown blocks differ: %v vs %v", known, unknown)
		}
		// User refusal does not count against address.
		for range 5 {
			if h.rawLogin("alice", "s3cret", "X-Forwarded-For", "203.0.113.50").status != 429 {
				t.Fatal("expected 429")
			}
		}
		if h.rawLogin("victor", "view", "X-Forwarded-For", "203.0.113.50").status != 200 {
			t.Fatal("victor from same address should succeed")
		}
		h.clock.Advance(11 * time.Second)
		if h.rawLogin("alice", "s3cret", "X-Forwarded-For", "203.0.113.50").status != 200 {
			t.Fatal("alice should succeed after backoff")
		}
	})

	t.Run("IPv6 /64 prefix blocks entire subnet and untrusted XFF is ignored", func(t *testing.T) {
		h := newHarness(t, WithTrustedProxy("127.0.0.1"))
		for i := 1; i <= 5; i++ {
			if h.rawLogin(fmt.Sprintf("guess%d", i), "bad", "X-Forwarded-For", fmt.Sprintf("2001:db8:1:2::%d", i)).status != 401 {
				t.Fatal("expected 401")
			}
		}
		if h.rawLogin("victor", "view", "X-Forwarded-For", "2001:db8:1:2:ffff::9").status != 429 {
			t.Fatal("same /64 must be 429")
		}
		if h.rawLogin("victor", "view", "X-Forwarded-For", "2001:db8:1:3::1").status != 200 {
			t.Fatal("different /64 must be 200")
		}

		// Without trusted proxy, XFF is ignored and peer 127.0.0.1 is throttled.
		h2 := newHarness(t)
		for i := 1; i <= 5; i++ {
			if h2.rawLogin(fmt.Sprintf("guess%d", i), "bad", "X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i)).status != 401 {
				t.Fatal("expected 401")
			}
		}
		if h2.rawLogin("victor", "view", "X-Forwarded-For", "203.0.113.50").status != 429 {
			t.Fatal("expected peer 127.0.0.1 to be throttled when proxy not trusted")
		}
	})

	t.Run("flooding with unknown names does not evict known user failures", func(t *testing.T) {
		h := newHarness(t, WithTrustedProxy("127.0.0.1"), WithLoginThrottleCapacity(20))
		for i := 1; i <= 4; i++ {
			if h.rawLogin("alice", "bad", "X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i)).status != 401 {
				t.Fatal("expected 401")
			}
		}
		h.clock.Advance(time.Millisecond)
		for name := range 25 {
			for i := range 4 {
				if h.rawLogin(fmt.Sprintf("made-up-%d", name), "bad", "X-Forwarded-For", fmt.Sprintf("198.51.%d.%d", name, i)).status != 401 {
					t.Fatal("expected 401")
				}
			}
		}
		if h.rawLogin("alice", "bad", "X-Forwarded-For", "203.0.113.5").status != 401 {
			t.Fatal("5th failure should be 401")
		}
		if h.rawLogin("alice", "s3cret", "X-Forwarded-For", "203.0.113.6").status != 429 {
			t.Fatal("alice should be blocked after flood")
		}
	})

	t.Run("Retry-After doubles on repeated blocks", func(t *testing.T) {
		h := newHarness(t, WithTrustedProxy("127.0.0.1"))
		for round := range 2 {
			for i := 1; i <= 5; i++ {
				if h.rawLogin("alice", "bad", "X-Forwarded-For", fmt.Sprintf("203.0.113.%d", round*10+i)).status != 401 {
					t.Fatal("expected 401")
				}
			}
			blocked := h.rawLogin("alice", "s3cret", "X-Forwarded-For", "203.0.113.99")
			wantRetry := "10"
			if round == 1 {
				wantRetry = "20"
			}
			if blocked.status != 429 || blocked.headers.Get("Retry-After") != wantRetry {
				t.Fatalf("round %d: status=%d Retry-After=%q, want %q", round, blocked.status, blocked.headers.Get("Retry-After"), wantRetry)
			}
			h.clock.Advance(11 * time.Second)
		}
		if h.rawLogin("alice", "s3cret", "X-Forwarded-For", "203.0.113.99").status != 429 {
			t.Fatal("expected still blocked at 11s of 20s block")
		}
		h.clock.Advance(10 * time.Second)
		if h.rawLogin("alice", "s3cret", "X-Forwarded-For", "203.0.113.99").status != 200 {
			t.Fatal("expected allowed after 21s")
		}
	})
}

func TestTasksQueuesSchedulesRunnersAndOverview(t *testing.T) {
	t.Parallel()

	t.Run("64-bit task IDs round-trip as strings across reads and mutations", func(t *testing.T) {
		h := newHarness(t)
		bigID := int64(1<<53) + 1
		maxID := int64(math.MaxInt64)
		waitingID := maxID - 1
		p, q, w := "p", "q", "w"
		h.ops.tasks[bigID] = makeFakeTask(bigID, 7, bth.StateDead, "default", &p)
		h.ops.tasks[maxID] = makeFakeTask(maxID, 7, bth.StateDead, "default", &q)
		h.ops.tasks[waitingID] = makeFakeTask(waitingID, 7, bth.StateQueued, "default", &w)
		a := h.admin()

		if m := parseJSONMap(t, h.get("/api/v1/tasks/"+strconv.FormatInt(bigID, 10), a).body); m["id"] != strconv.FormatInt(bigID, 10) {
			t.Fatalf("big id mismatch: %v", m["id"])
		}
		if m := parseJSONMap(t, h.get("/api/v1/tasks/"+strconv.FormatInt(maxID, 10), a).body); m["id"] != strconv.FormatInt(maxID, 10) {
			t.Fatalf("max id mismatch: %v", m["id"])
		}
		page := parseJSONMap(t, h.get("/api/v1/tasks?state=DEAD&limit=1&cursor=4", a).body)
		if items := pageItems(t, page); len(items) != 1 || items[0]["id"] != strconv.FormatInt(bigID, 10) || page["next"] != strconv.FormatInt(bigID, 10) {
			t.Fatalf("unexpected page: %v", page)
		}
		next := parseJSONMap(t, h.get("/api/v1/tasks?state=DEAD&limit=1&cursor="+page["next"].(string), a).body)
		if items := pageItems(t, next); len(items) != 1 || items[0]["id"] != strconv.FormatInt(maxID, 10) {
			t.Fatalf("unexpected next page: %v", next)
		}
		if h.mutate(http.MethodPost, "/api/v1/tasks/"+strconv.FormatInt(bigID, 10)+"/retry", a, `{"revision":"7"}`).status != 200 {
			t.Fatal("retry big failed")
		}
		if h.mutate(http.MethodPost, "/api/v1/tasks/"+strconv.FormatInt(waitingID, 10)+"/cancel", a, `{"revision":7,"reason":"r"}`).status != 200 {
			t.Fatal("cancel waiting failed")
		}
		if h.mutate(http.MethodDelete, "/api/v1/tasks/"+strconv.FormatInt(bigID, 10)+"?revision=7", a, "").status != 200 {
			t.Fatal("delete big failed")
		}
		calls := h.ops.recordedCalls()
		for _, want := range []string{
			fmt.Sprintf("retry %d 7", bigID),
			fmt.Sprintf("cancel %d 7 r", waitingID),
			fmt.Sprintf("delete %d 7", bigID),
		} {
			if !slices.Contains(calls, want) {
				t.Fatalf("missing call %q in %v", want, calls)
			}
		}
	})

	t.Run("task JSON shape has string IDs ISO times and no payload", func(t *testing.T) {
		h := newHarness(t)
		a := h.admin()
		task := parseJSONMap(t, h.get("/api/v1/tasks/1", a).body)
		if task["id"] != "1" || task["revision"] != "7" || task["state"] != "DEAD" ||
			task["queue"] != "default" || task["type"] != "send-mail" ||
			task["createdAt"] != "2026-01-01T00:00:00Z" || task["maxRunTime"] != "PT5M" {
			t.Fatalf("unexpected task json: %v", task)
		}
		if _, has := task["payload"]; has {
			t.Fatal("task JSON must not include payload")
		}
		if _, has := task["data"]; has {
			t.Fatal("task JSON must not include data")
		}
		if task["claimedAt"] != nil {
			t.Fatalf("claimedAt = %v, want nil", task["claimedAt"])
		}

		// Payload endpoint
		v := h.viewer()
		if m := parseJSONMap(t, h.get("/api/v1/tasks/1/payload", v).body); m["payload"] != `{"to":"a"}` {
			t.Fatalf("payload 1: %v", m)
		}
		if m := parseJSONMap(t, h.get("/api/v1/tasks/2/payload", v).body); m["payload"] != nil {
			t.Fatalf("payload 2: %v", m)
		}
		if h.get("/api/v1/tasks/99/payload", v).status != 404 {
			t.Fatal("payload 99 must be 404")
		}
	})

	t.Run("by-key read cancel and validation", func(t *testing.T) {
		h := newHarness(t)
		h.ops.keyHolders["order 1/a+b"] = 1
		h.ops.keyHolders[".."] = 3
		h.ops.keyHolders[" padded "] = 3
		h.ops.keyHolders["42"] = 3
		h.ops.keyHolders["done"] = 1
		h.ops.keyHolders["racy"] = 3
		h.ops.staleKeys["racy"] = struct{}{}

		v := h.viewer()
		a := h.admin()
		if m := parseJSONMap(t, h.get("/api/v1/tasks/by-key?key=order%201%2Fa%2Bb", v).body); m["id"] != "1" {
			t.Fatalf("by-key decoded: %v", m)
		}
		if m := parseJSONMap(t, h.get("/api/v1/tasks/by-key?key=..", v).body); m["id"] != "3" {
			t.Fatalf("by-key ..: %v", m)
		}
		if m := parseJSONMap(t, h.get("/api/v1/tasks/by-key?key=%20padded%20", v).body); m["id"] != "3" {
			t.Fatalf("by-key padded: %v", m)
		}
		if h.get("/api/v1/tasks/by-key", v).status != 400 {
			t.Fatal("missing key must be 400")
		}
		if h.get("/api/v1/tasks/by-key?key=missing", v).status != 404 {
			t.Fatal("missing holder must be 404")
		}
		tooLong := strings.Repeat("k", 257)
		if h.get("/api/v1/tasks/by-key?key="+tooLong, a).status != 400 {
			t.Fatal("too long key must be 400")
		}
		if h.get("/api/v1/tasks/by-key?key=%20", a).status != 400 {
			t.Fatal("blank key must be 400")
		}
		if h.mutate(http.MethodPost, "/api/v1/tasks/by-key/cancel?key="+tooLong, a, "{}").status != 400 {
			t.Fatal("cancel too long key must be 400")
		}

		res := h.mutate(http.MethodPost, "/api/v1/tasks/by-key/cancel?key=42", a, `{"reason":"why"}`)
		if res.status != 200 || parseJSONMap(t, res.body)["outcome"] != "REQUESTED" {
			t.Fatalf("cancel by key: status=%d body=%s", res.status, res.body)
		}
		if h.mutate(http.MethodPost, "/api/v1/tasks/by-key/cancel?key=42", a, `{"reason":5}`).status != 400 {
			t.Fatal("non-string reason must be 400")
		}
		if h.get("/api/v1/tasks/by-key/cancel?key=42", a).status != 404 {
			t.Fatal("GET cancel must be 404")
		}
		if h.mutate(http.MethodPost, "/api/v1/tasks/by-key/42/cancel", a, "{}").status != 404 {
			t.Fatal("legacy path cancel must be 404")
		}
		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/by-key/cancel?key=missing", a, "{}"),
			404, "NOT_FOUND", "no task holds this key")
		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/by-key/cancel?key=done", a, "{}"),
			409, "WRONG_STATE", "the task holding this key is already finished")
		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/by-key/cancel?key=racy", a, "{}"),
			409, "STALE", "the task changed since it was loaded")
	})

	t.Run("task mutation refusals return stable codes without extra lookups", func(t *testing.T) {
		h := newHarness(t)
		p5 := "z"
		h.ops.tasks[5] = makeFakeTask(5, 1, bth.StateLeased, "default", &p5)
		a := h.admin()

		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/99/retry", a, `{"revision":"1"}`),
			404, "NOT_FOUND", "there is no such task")
		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/1/retry", a, `{"revision":"6"}`),
			409, "STALE", "the task changed since it was loaded")
		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/3/retry", a, `{"revision":"1"}`),
			409, "WRONG_STATE", "only a dead, cancelled or expired task can be retried")

		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/99/cancel", a, `{"revision":1}`),
			404, "NOT_FOUND", "there is no such task")
		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/1/cancel", a, `{"revision":6}`),
			409, "STALE", "the task changed since it was loaded")
		assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/tasks/1/cancel", a, `{"revision":7}`),
			409, "WRONG_STATE", "the task has finished and cannot be cancelled")

		assertRefusal(t, h.mutate(http.MethodDelete, "/api/v1/tasks/99?revision=1", a, ""),
			404, "NOT_FOUND", "there is no such task")
		assertRefusal(t, h.mutate(http.MethodDelete, "/api/v1/tasks/5?revision=2", a, ""),
			409, "STALE", "the task changed since it was loaded")
		assertRefusal(t, h.mutate(http.MethodDelete, "/api/v1/tasks/5?revision=1", a, ""),
			409, "WRONG_STATE", "a task that is running cannot be deleted")

		if h.ops.taskLookups != 0 {
			t.Fatalf("refused mutations performed %d task lookups, want 0", h.ops.taskLookups)
		}
	})

	t.Run("schedule actions, paging, upcoming, and 64-bit revisions", func(t *testing.T) {
		h := newHarness(t)
		base := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
		for i := range 10 {
			s := makeFakeSchedule(fmt.Sprintf("s%d", i))
			s.NextFireAt = base.Add(time.Duration(100-i) * time.Second)
			h.ops.schedules = append(h.ops.schedules, s)
		}
		paused := makeFakeSchedule("paused")
		paused.NextFireAt = base
		paused.Paused = true
		h.ops.schedules = append(h.ops.schedules, paused)
		h.ops.schedules = append(h.ops.schedules, makeFakeSchedule("upcoming"))

		v := h.viewer()
		a := h.admin()

		// Paging
		first := parseJSONMap(t, h.get("/api/v1/schedules?limit=2", v).body)
		if items := pageItems(t, first); len(items) != 2 || items[0]["id"] != "paused" || items[1]["id"] != "s0" || first["next"] != "s0" {
			t.Fatalf("unexpected schedules page 1: %v", first)
		}
		if _, hasCatchUp := pageItems(t, first)[0]["catchUpMaxFires"]; hasCatchUp {
			t.Fatal("non-catch-up schedule must omit catchUpMaxFires")
		}

		// Upcoming default 8 and override
		up := parseJSONSlice(t, h.get("/api/v1/schedules/upcoming", v).body)
		if len(up) != 8 || up[0]["id"] != "upcoming" {
			t.Fatalf("unexpected upcoming: len=%d first=%v", len(up), up[0])
		}
		if h.get("/api/v1/schedules/other", a).status != 404 {
			t.Fatal("GET /schedules/other must be 404")
		}
		if h.mutate(http.MethodPost, "/api/v1/schedules/upcoming/pause", a, `{"revision":"5"}`).status != 200 {
			t.Fatal("schedule named upcoming must still be pausable")
		}

		// 64-bit revision passed unchanged
		if h.mutate(http.MethodPost, "/api/v1/schedules/s0/trigger", a, `{"revision":"5000000000"}`).status != 409 {
			t.Fatal("expected 409 for stale 64-bit revision")
		}
		if !slices.Contains(h.ops.recordedCalls(), "triggerSchedule s0 5000000000") {
			t.Fatalf("missing 64-bit rev call in %v", h.ops.recordedCalls())
		}

		// Bad limits match between tasks and schedules
		for _, bad := range []string{"0", "-1", "x", "1.5"} {
			sr := h.get("/api/v1/schedules?limit="+bad, v)
			tr := h.get("/api/v1/tasks?state=DEAD&limit="+bad, v)
			if sr.status != 400 || tr.status != 400 || sr.body != tr.body {
				t.Fatalf("limit=%s: sched=%v task=%v", bad, sr, tr)
			}
			if h.get("/api/v1/schedules/upcoming?limit="+bad, v).status != 400 {
				t.Fatalf("upcoming limit=%s must be 400", bad)
			}
		}

		// Pause/resume/trigger/delete outcomes
		for _, act := range []string{"pause", "resume", "trigger"} {
			if h.mutate(http.MethodPost, "/api/v1/schedules/s0/"+act, a, `{"revision":"5"}`).status != 200 {
				t.Fatalf("%s applied failed", act)
			}
			assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/schedules/s0/"+act, a, `{"revision":"4"}`),
				409, "STALE", "the schedule changed since it was loaded")
			assertRefusal(t, h.mutate(http.MethodPost, "/api/v1/schedules/missing/"+act, a, `{"revision":"5"}`),
				404, "NOT_FOUND", "there is no such schedule")
			if h.mutate(http.MethodPost, "/api/v1/schedules/s0/"+act, a, `{}`).status != 400 {
				t.Fatalf("%s missing rev must be 400", act)
			}
		}
		if h.mutate(http.MethodDelete, "/api/v1/schedules/s0", a, "").status != 400 {
			t.Fatal("DELETE schedule without revision must be 400")
		}
		assertRefusal(t, h.mutate(http.MethodDelete, "/api/v1/schedules/s0?revision=4", a, ""),
			409, "STALE", "the schedule changed since it was loaded")
		assertRefusal(t, h.mutate(http.MethodDelete, "/api/v1/schedules/missing?revision=5", a, ""),
			404, "NOT_FOUND", "there is no such schedule")
		if h.mutate(http.MethodDelete, "/api/v1/schedules/s0?revision=5", a, "").status != 200 {
			t.Fatal("DELETE schedule applied failed")
		}
	})

	t.Run("overview, health, queues, runners, unserved, issues, errors, and encoded slash", func(t *testing.T) {
		h := newHarness(t)
		v := h.viewer()
		a := h.admin()

		// Without runner health -> overview.health == null, /health == 204
		ov := parseJSONMap(t, h.get("/api/v1/overview", v).body)
		if ov["health"] != nil {
			t.Fatalf("expected null health, got %v", ov["health"])
		}
		if h.get("/api/v1/health", v).status != 204 {
			t.Fatal("expected 204 without runner health")
		}

		task5 := int64(5)
		h.ops.runners = append(h.ops.runners,
			bth.RunnerView{
				ID: 1, Label: "known", StartedAt: time.Unix(0, 0).UTC(),
				LastSeenAt: time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
				Running:    2, Accepting: true,
				Queues: []string{"mail", "default"}, Types: []string{"send-mail", "export"},
			},
			bth.RunnerView{ID: 3, Label: "empty", StartedAt: time.Unix(0, 0).UTC(), LastSeenAt: time.Unix(0, 0).UTC()},
		)
		h.ops.issues = append(h.ops.issues,
			bth.Issue{At: time.Unix(0, 0).UTC(), Kind: bth.IssueStoreError, Detail: "boom", TaskID: &task5},
			bth.Issue{At: time.Unix(0, 0).UTC(), Kind: bth.IssueLeaseLost, Detail: "x"},
		)
		expType := "export"
		h.ops.unserved = append(h.ops.unserved,
			bth.UnservedWork{Queue: "mail", Type: nil, Waiting: 12},
			bth.UnservedWork{Queue: "default", Type: &expType, Waiting: 3},
		)
		h.ops.health = &bth.RunnerHealth{Status: bth.RunnerStatusRunning, RunnerID: 1, RunningTasks: 2, IssueCount: 2}

		ov2 := parseJSONMap(t, h.get("/api/v1/overview", v).body)
		totals := ov2["totals"].(map[string]any)
		if totals["QUEUED"].(json.Number) != "4" || totals["SUCCEEDED"].(json.Number) != "15" {
			t.Fatalf("unexpected totals: %v", totals)
		}
		if ov2["runners"].(json.Number) != "2" || ov2["issues"].(json.Number) != "2" {
			t.Fatalf("unexpected overview counts: %v", ov2)
		}
		hr := h.get("/api/v1/health", v)
		if hr.status != 200 || parseJSONMap(t, hr.body)["status"] != "RUNNING" {
			t.Fatalf("unexpected /health: %v", hr)
		}

		runners := parseJSONSlice(t, h.get("/api/v1/runners", v).body)
		if len(runners) != 2 {
			t.Fatalf("runners len=%d", len(runners))
		}
		// Queues and types sorted
		qList := runners[0]["queues"].([]any)
		if len(qList) != 2 || qList[0] != "default" || qList[1] != "mail" {
			t.Fatalf("unsorted runner queues: %v", qList)
		}
		if len(runners[1]["queues"].([]any)) != 0 {
			t.Fatalf("expected empty array, got %v", runners[1]["queues"])
		}

		unserved := parseJSONSlice(t, h.get("/api/v1/unserved", v).body)
		if len(unserved) != 2 || unserved[0]["type"] != nil || unserved[1]["type"] != "export" {
			t.Fatalf("unexpected unserved: %v", unserved)
		}
		if !slices.Contains(h.ops.recordedCalls(), "unservedWork PT1M") {
			t.Fatalf("missing unservedWork PT1M call: %v", h.ops.recordedCalls())
		}

		issues := parseJSONSlice(t, h.get("/api/v1/issues", v).body)
		if len(issues) != 2 || issues[0]["kind"] != "store-error" || issues[0]["taskId"] != "5" || issues[1]["taskId"] != nil {
			t.Fatalf("unexpected issues: %v", issues)
		}

		// Plus in query value decodes as space
		h.get("/api/v1/tasks?state=DEAD&queue=bulk+mail", a)
		if !slices.Contains(h.ops.recordedCalls(), "tasks DEAD bulk mail cursor=null 50") {
			t.Fatalf("plus not decoded to space: %v", h.ops.recordedCalls())
		}

		// Encoded slash cannot impersonate multi-segment route
		enc := h.send(http.MethodPost, "/api/v1/schedules%2F%7B%7D%2Ftrigger", a, "", csrfHeader, a.csrf)
		if enc.status != 404 {
			t.Fatalf("encoded slash status=%d, want 404", enc.status)
		}

		// UnreadableTaskError -> 422 without leaking underlying detail
		h.ops.failure = btherr.UnreadableTask(1, "bad stored value", errors.New("secret value"))
		uRes := h.get("/api/v1/tasks/1", a)
		if uRes.status != 422 || !strings.Contains(uRes.body, "UNREADABLE_TASK") || strings.Contains(uRes.body, "secret") {
			t.Fatalf("unreadable task response: %v", uRes)
		}

		// Unexpected error -> 500 with generic message
		h.ops.failure = errors.New("secret database detail")
		eRes := h.get("/api/v1/tasks/1", a)
		if eRes.status != 500 || !strings.Contains(eRes.body, "internal error") || strings.Contains(eRes.body, "secret") {
			t.Fatalf("500 response leaked details: %v", eRes)
		}
		h.ops.failure = nil

		// Unknown queue validation error -> 400 on list, 404 on pause
		h.ops.queueFailure = btherr.Validation("Unknown queue: nope")
		if qRes := h.get("/api/v1/tasks?state=DEAD&queue=nope", a); qRes.status != 400 || parseJSONMap(t, qRes.body)["error"] != "Unknown queue: nope" {
			t.Fatalf("unknown queue list: %v", qRes)
		}
		if h.mutate(http.MethodPost, "/api/v1/queues/default/pause", a, "").status != 404 {
			t.Fatal("queue validation failure on pause must be 404")
		}
	})
}

func TestStaticServingCORSAndSecurity(t *testing.T) {
	t.Parallel()

	t.Run("root without static config returns JSON stub", func(t *testing.T) {
		h := newHarness(t)
		res := h.get("/", nil)
		if res.status != 200 {
			t.Fatalf("status=%d", res.status)
		}
		m := parseJSONMap(t, res.body)
		if m["api"] != "/api/v1" {
			t.Fatalf("unexpected stub: %v", m)
		}
		if h.get("/other", nil).status != 404 {
			t.Fatal("expected 404 for /other")
		}
		if h.send(http.MethodPost, "/other", nil, "").status != 405 {
			t.Fatal("expected 405 for POST /other")
		}
	})

	t.Run("staticDir serves types CSP ETag 304 and blocks path traversal and symlinks", func(t *testing.T) {
		tmp := t.TempDir()
		site := filepath.Join(tmp, "site")
		if err := os.MkdirAll(filepath.Join(site, "pages"), 0o755); err != nil {
			t.Fatal(err)
		}
		mustWriteFile(t, filepath.Join(site, "index.html"), "<html>home</html>")
		mustWriteFile(t, filepath.Join(site, "app.js"), "console.log(1)")
		mustWriteFile(t, filepath.Join(site, "app.css"), "a{}")
		mustWriteFile(t, filepath.Join(site, "pages", "x.js"), "x")
		mustWriteFile(t, filepath.Join(tmp, "secret.txt"), "TOP SECRET")
		if err := os.Symlink(filepath.Join(tmp, "secret.txt"), filepath.Join(site, "link.txt")); err != nil {
			t.Fatal(err)
		}

		h := newHarness(t, WithStaticDir(site))

		index := h.get("/", nil)
		if index.status != 200 || index.body != "<html>home</html>" {
			t.Fatalf("index: %v", index)
		}
		if index.headers.Get("Content-Type") != "text/html; charset=utf-8" || index.headers.Get("Cache-Control") != "no-cache" {
			t.Fatalf("index headers: %v", index.headers)
		}
		csp := index.headers.Get("Content-Security-Policy")
		if !strings.Contains(csp, "script-src 'self' 'unsafe-eval';") || !strings.Contains(csp, "frame-ancestors 'none'") {
			t.Fatalf("unexpected CSP: %q", csp)
		}

		js := h.get("/app.js", nil)
		if js.headers.Get("Content-Type") != "text/javascript; charset=utf-8" || js.headers.Get("Content-Security-Policy") != "" {
			t.Fatalf("js headers: %v", js.headers)
		}
		etag := js.headers.Get("ETag")
		if !regexp.MustCompile(`^"[0-9a-f]{32}"$`).MatchString(etag) {
			t.Fatalf("unexpected ETag: %q", etag)
		}
		for _, hdr := range []string{etag, "W/" + etag, `"other", ` + etag, "*"} {
			r304 := h.send(http.MethodGet, "/app.js", nil, "", "If-None-Match", hdr)
			if r304.status != 304 || r304.body != "" || r304.headers.Get("ETag") != etag {
				t.Fatalf("If-None-Match %q: status=%d body=%q etag=%q", hdr, r304.status, r304.body, r304.headers.Get("ETag"))
			}
		}
		if h.send(http.MethodGet, "/app.js", nil, "", "If-None-Match", `"other"`).status != 200 {
			t.Fatal("non-matching ETag must return 200")
		}

		// ETag tracks bytes even when mtime is unchanged
		jsFile := filepath.Join(site, "app.js")
		oldTime := time.UnixMilli(1_000_000)
		mustWriteFile(t, jsFile, "version=1")
		_ = os.Chtimes(jsFile, oldTime, oldTime)
		tag1 := h.get("/app.js", nil).headers.Get("ETag")
		if h.send(http.MethodGet, "/app.js", nil, "", "If-None-Match", tag1).status != 304 {
			t.Fatal("expected 304")
		}
		mustWriteFile(t, jsFile, "version=2")
		_ = os.Chtimes(jsFile, oldTime, oldTime)
		replaced := h.send(http.MethodGet, "/app.js", nil, "", "If-None-Match", tag1)
		if replaced.status != 200 || replaced.body != "version=2" || replaced.headers.Get("ETag") == tag1 {
			t.Fatalf("etag did not update on content change: %v", replaced)
		}

		// SPA fallback vs missing asset
		if fb := h.get("/tasks/12", nil); fb.status != 200 || fb.body != "<html>home</html>" {
			t.Fatalf("fallback: %v", fb)
		}
		if h.get("/missing.js", nil).status != 404 {
			t.Fatal("missing.js must be 404")
		}
		if h.get("/api/unknown", nil).status != 404 {
			t.Fatal("/api/unknown must be 404")
		}

		// Traversal & symlink escape blocked
		for _, p := range []string{"/..%2fsecret.txt", "/%2e%2e/secret.txt", "/%2e%2e%2fsecret.txt", "/link.txt"} {
			res := h.get(p, nil)
			if res.status != 404 || strings.Contains(res.body, "TOP SECRET") {
				t.Fatalf("traversal %q: status=%d body=%q", p, res.status, res.body)
			}
		}
		for _, rawPath := range []string{"/../secret.txt", "/a/../../secret.txt"} {
			rawResp := rawHTTPGet(t, h.server.Port(), rawPath)
			if strings.Contains(rawResp, "TOP SECRET") {
				t.Fatalf("raw traversal %q leaked secret: %s", rawPath, rawResp)
			}
		}
	})

	t.Run("staticFS serves embedded dashboard assets with ETag and CSP", func(t *testing.T) {
		h := newHarness(t, WithStaticFS(dashboard.FS()))
		idx := h.get("/", nil)
		if idx.status != 200 || !strings.Contains(idx.body, "vendor/vue.global.prod.js") {
			t.Fatalf("embedded index unexpected: status=%d", idx.status)
		}
		if idx.headers.Get("Content-Security-Policy") == "" {
			t.Fatal("embedded index missing CSP")
		}
		apiJS := h.get("/api.js", nil)
		if apiJS.status != 200 || apiJS.headers.Get("Content-Type") != "text/javascript; charset=utf-8" {
			t.Fatalf("embedded api.js: status=%d ct=%q", apiJS.status, apiJS.headers.Get("Content-Type"))
		}
		if h.send(http.MethodGet, "/api.js", nil, "", "If-None-Match", apiJS.headers.Get("ETag")).status != 304 {
			t.Fatal("embedded api.js 304 failed")
		}
	})

	t.Run("CORS preflight, actual responses, and Date header", func(t *testing.T) {
		h := newHarness(t, WithCORSOrigin("https://admin.example.com"), WithCORSOrigin("http://localhost:3000"))

		ok := h.send(http.MethodOptions, "/api/v1/tasks", nil, "",
			"Origin", "https://admin.example.com", "Access-Control-Request-Method", "POST")
		if ok.status != 204 || ok.headers.Get("Access-Control-Allow-Origin") != "https://admin.example.com" ||
			ok.headers.Get("Access-Control-Allow-Credentials") != "true" ||
			ok.headers.Get("Vary") != "Origin" ||
			!strings.Contains(ok.headers.Get("Access-Control-Allow-Methods"), "DELETE") ||
			!strings.Contains(ok.headers.Get("Access-Control-Allow-Headers"), "X-CSRF-Token") {
			t.Fatalf("preflight headers: %v", ok.headers)
		}

		denied := h.send(http.MethodOptions, "/api/v1/tasks", nil, "", "Origin", "https://evil.example.com")
		if denied.status != 204 || denied.headers.Get("Access-Control-Allow-Origin") != "" {
			t.Fatalf("denied preflight leaked CORS: %v", denied.headers)
		}

		allowed := h.send(http.MethodGet, "/api/v1/me", nil, "", "Origin", "http://localhost:3000")
		if allowed.status != 401 || allowed.headers.Get("Access-Control-Allow-Origin") != "http://localhost:3000" ||
			allowed.headers.Get("Date") == "" || allowed.headers.Get("Access-Control-Expose-Headers") != "Date" {
			t.Fatalf("allowed actual response headers: %v", allowed.headers)
		}
		plain := h.get("/api/v1/me", nil)
		if plain.headers.Get("Date") == "" || plain.headers.Get("Access-Control-Expose-Headers") != "" {
			t.Fatalf("plain response headers: %v", plain.headers)
		}
	})
}

func TestTLSAndSecureCookie(t *testing.T) {
	t.Parallel()

	t.Run("HTTPS sets Secure cookie on login and logout", func(t *testing.T) {
		serverTLS, clientTLS := selfSignedLoopbackTLS(t)
		ops := newFakeAdminOps()
		srv, err := NewServer(ops,
			WithBind("127.0.0.1", 0),
			WithUser("alice", "s3cret", RoleAdmin),
			WithTLSConfig(serverTLS),
			WithLogger(slog.New(slog.DiscardHandler)),
			WithAuditLogger(slog.New(slog.DiscardHandler)),
		)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if err := srv.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = srv.Close() })

		h := &testHarness{
			t:      t,
			ops:    ops,
			server: srv,
			client: &http.Client{
				Timeout:   5 * time.Second,
				Transport: &http.Transport{TLSClientConfig: clientTLS},
			},
			scheme: "https",
		}
		loginRes := h.rawLogin("alice", "s3cret")
		if loginRes.status != 200 {
			t.Fatalf("https login status=%d", loginRes.status)
		}
		cookie := loginRes.headers.Get("Set-Cookie")
		for _, want := range []string{"HttpOnly", "SameSite=Strict", "Path=/", "Secure"} {
			if !strings.Contains(cookie, want) {
				t.Fatalf("HTTPS cookie %q missing %q", cookie, want)
			}
		}
		csrf := parseJSONMap(t, loginRes.body)["csrf"].(string)
		pair := cookie[:strings.IndexByte(cookie, ';')]
		logoutRes := h.send(http.MethodDelete, "/api/v1/session", &loginSession{cookie: pair, csrf: csrf}, "", csrfHeader, csrf)
		if logoutRes.status != 200 {
			t.Fatalf("https logout status=%d", logoutRes.status)
		}
		lc := logoutRes.headers.Get("Set-Cookie")
		if !strings.Contains(lc, "Max-Age=0") || !strings.Contains(lc, "Secure") {
			t.Fatalf("HTTPS logout cookie unexpected: %q", lc)
		}
	})

	t.Run("WithSecureCookie overrides plain HTTP", func(t *testing.T) {
		h := newHarness(t, WithSecureCookie(true))
		res := h.rawLogin("alice", "s3cret")
		if !strings.Contains(res.headers.Get("Set-Cookie"), "Secure") {
			t.Fatalf("expected Secure flag: %q", res.headers.Get("Set-Cookie"))
		}
	})
}

func TestConfigurationLifecycleAndAuditLogging(t *testing.T) {
	t.Parallel()

	t.Run("configuration validation returns ErrConfiguration", func(t *testing.T) {
		ops := newFakeAdminOps()
		badCases := []struct {
			name string
			fn   func() (*Server, error)
		}{
			{"nil admin", func() (*Server, error) { return NewServer(nil, WithUser("a", "b", RoleAdmin)) }},
			{"no users", func() (*Server, error) { return NewServer(ops) }},
			{"empty password", func() (*Server, error) { return NewServer(ops, WithUser("a", "", RoleAdmin)) }},
			{"duplicate user", func() (*Server, error) {
				return NewServer(ops, WithUser("a", "1", RoleAdmin), WithUser("a", "2", RoleViewer))
			}},
			{"zero ttl", func() (*Server, error) {
				return NewServer(ops, WithUser("a", "1", RoleAdmin), WithSessionTTL(0))
			}},
			{"sub-second ttl", func() (*Server, error) {
				return NewServer(ops, WithUser("a", "1", RoleAdmin), WithSessionTTL(999*time.Millisecond))
			}},
			{"blank cors origin", func() (*Server, error) {
				return NewServer(ops, WithUser("a", "1", RoleAdmin), WithCORSOrigin("  "))
			}},
			{"bad trusted proxy", func() (*Server, error) {
				return NewServer(ops, WithUser("a", "1", RoleAdmin), WithTrustedProxy("10.0.0.1"), WithTrustedProxy("proxy.internal"))
			}},
			{"bad cidr prefix", func() (*Server, error) {
				return NewServer(ops, WithUser("a", "1", RoleAdmin), WithTrustedProxy("10.0.0.0/33"))
			}},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := tc.fn()
				if !errors.Is(err, bth.ErrConfiguration) {
					t.Fatalf("%s: got %v, want ErrConfiguration", tc.name, err)
				}
			})
		}
		// Ensure bad trusted proxy error does not echo input
		_, err := NewServer(ops, WithUser("a", "1", RoleAdmin), WithTrustedProxy("10.0.0.1"), WithTrustedProxy("proxy.secret.internal"))
		if strings.Contains(err.Error(), "proxy.secret.internal") || !strings.Contains(err.Error(), "trusted proxy 2") {
			t.Fatalf("unexpected proxy error: %v", err)
		}
	})

	t.Run("lifecycle start idempotent and stopped server cannot restart", func(t *testing.T) {
		ops := newFakeAdminOps()
		srv, err := NewServer(ops, WithBind("127.0.0.1", 0), WithUser("a", "b", RoleAdmin), WithLogger(slog.New(slog.DiscardHandler)))
		if err != nil {
			t.Fatal(err)
		}
		if err := srv.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		port := srv.Port()
		if port == 0 || srv.Addr() == "" {
			t.Fatalf("expected non-zero port and addr")
		}
		if err := srv.Start(t.Context()); err != nil || srv.Port() != port {
			t.Fatalf("second Start failed or changed port: %v", err)
		}
		if err := srv.Close(); err != nil {
			t.Fatal(err)
		}
		if err := srv.Close(); err != nil {
			t.Fatal("second Close should be idempotent")
		}
		if srv.Port() != 0 || srv.Addr() != "" {
			t.Fatal("stopped server should report port 0 and empty addr")
		}
		if err := srv.Start(t.Context()); !errors.Is(err, bth.ErrIllegalState) {
			t.Fatalf("restart after stop: got %v, want ErrIllegalState", err)
		}

		// Stopped before ever started cannot start
		srv2, err := NewServer(ops, WithBind("127.0.0.1", 0), WithUser("a", "b", RoleAdmin), WithLogger(slog.New(slog.DiscardHandler)))
		if err != nil {
			t.Fatal(err)
		}
		_ = srv2.Close()
		if err := srv2.Start(t.Context()); !errors.Is(err, bth.ErrIllegalState) {
			t.Fatalf("start after pre-stop: got %v, want ErrIllegalState", err)
		}
	})

	t.Run("audit log records sign-ins and mutations without secrets or guessed names", func(t *testing.T) {
		rec := &logCapture{}
		auditLogger := slog.New(rec)
		h := newHarness(t,
			WithLogger(slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelWarn}))),
			WithAuditLogger(auditLogger),
		)
		h.rawLogin("alice", "wrong-pass")
		h.rawLogin("mallory", "s3cret")
		a := h.admin()
		v := h.viewer()
		h.mutate(http.MethodPost, "/api/v1/tasks/1/retry", a, `{"revision":"7"}`)
		h.mutate(http.MethodPost, "/api/v1/schedules/nightly/pause", v, `{"revision":"5"}`)
		h.mutate(http.MethodPost, "/api/v1/tasks/by-key/cancel?key=customer-7", a, "{}")
		h.get("/api/v1/tasks/1", a)

		lines := rec.messages()
		for _, want := range []string{
			"Admin sign-in of alice (ADMIN) from 127.0.0.1",
			"Admin sign-in of victor (VIEWER) from 127.0.0.1",
			"Admin action POST /api/v1/tasks/1/retry by alice (ADMIN) answered 200",
			"Admin action POST /api/v1/schedules/{}/pause by victor (VIEWER) answered 403",
			"Admin action POST /api/v1/tasks/by-key/cancel by alice (ADMIN) answered 404",
		} {
			if !slices.Contains(lines, want) {
				t.Fatalf("audit log missing %q in:\n%s", want, strings.Join(lines, "\n"))
			}
		}
		joined := strings.Join(lines, "\n")
		token := a.cookie[strings.IndexByte(a.cookie, '=')+1:]
		for _, secret := range []string{"mallory", "wrong-pass", "s3cret", "customer-7", "nightly", a.csrf, token, " GET "} {
			if strings.Contains(joined, secret) {
				t.Fatalf("audit log leaked %q:\n%s", secret, joined)
			}
		}
	})

	t.Run("routeTemplate and auditedRoute mask path parameters", func(t *testing.T) {
		if got := auditedRoute("/api/v1/tasks/7/cancel"); got != "/api/v1/tasks/7/cancel" {
			t.Fatalf("got %q", got)
		}
		if got := auditedRoute("/api/v1/tasks/7"); got != "/api/v1/tasks/7" {
			t.Fatalf("got %q", got)
		}
		if got := auditedRoute("/api/v1/tasks/7x/cancel"); got != "/api/v1/tasks/{}/cancel" {
			t.Fatalf("got %q", got)
		}
		if got := auditedRoute("/api/v1/tasks/by-key/cancel"); got != "/api/v1/tasks/by-key/cancel" {
			t.Fatalf("got %q", got)
		}
		if got := auditedRoute("/api/v1/queues/mail/pause"); got != "/api/v1/queues/{}/pause" {
			t.Fatalf("got %q", got)
		}
		if got := auditedRoute("/api/v1/schedules/7/pause"); got != "/api/v1/schedules/{}/pause" {
			t.Fatalf("got %q", got)
		}
		if got := routeTemplate("/api/v1/tasks/by-key/customer-7"); got != "/api/v1/tasks/by-key/{}" {
			t.Fatalf("got %q", got)
		}
		if got := routeTemplate("/secret/file"); strings.Contains(got, "secret") {
			t.Fatalf("non-api path leaked: %q", got)
		}
	})
}

func TestHandlerMountAndLiveRunnerEndToEnd(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	clock := bthtest.NewMutableClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	store := bthtest.NewInMemoryStore(bthtest.WithClock(clock))

	type emailPayload struct {
		To string `json:"to"`
	}
	emailType := bth.MustTaskType[emailPayload]("send-email")
	unhandledType := bth.MustTaskType[emailPayload]("export-report")

	reg := bth.NewProcessorRegistry()
	if err := bth.Register(reg, emailType, func(_ context.Context, _ *bth.TaskContext, _ emailPayload) error {
		return errors.New("smtp unavailable")
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	queues, err := bth.NewQueues("default", "mail")
	if err != nil {
		t.Fatalf("NewQueues: %v", err)
	}

	runner, err := bth.NewRunner(ctx, store,
		bth.WithRegistry(reg),
		bth.WithClock(clock),
		bth.WithQueues(queues),
		bth.WithProcessQueues("default"),
		bth.WithDefaultMaxAttempts(1),
		bth.WithIdlePollInterval(10*time.Millisecond),
		bth.WithLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	if err := runner.Start(ctx); err != nil {
		t.Fatalf("runner.Start: %v", err)
	}
	t.Cleanup(func() { _ = runner.Close() })

	client := runner.Client()

	// Enqueue a task on "default" that will fail and become DEAD (maxAttempts=1).
	deadReq, err := bth.NewRequest(emailType, emailPayload{To: "ops@example.com"}).
		UniqueKey("dead-key-1").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	deadRes, err := client.Enqueue(ctx, deadReq)
	if err != nil {
		t.Fatal(err)
	}
	deadID := deadRes.ID

	// Wait until the runner drives the task to DEAD.
	deadline := time.Now().Add(3 * time.Second)
	for {
		tv, err := runner.Admin().Task(ctx, deadID)
		if err != nil {
			t.Fatal(err)
		}
		if tv != nil && tv.State() == bth.StateDead {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %d did not reach DEAD in time (state=%v)", deadID, tv.State())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Enqueue a delayed task with a unique key and an unserved task on "mail".
	schedReq, err := bth.NewRequest(emailType, emailPayload{To: "later@example.com"}).
		Delay(10 * time.Minute).
		UniqueKey("later-key").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	schedRes, err := client.Enqueue(ctx, schedReq)
	if err != nil {
		t.Fatal(err)
	}
	schedID := schedRes.ID

	unservedReq, err := bth.NewRequest(unhandledType, emailPayload{To: "report@example.com"}).
		Queue("mail").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Enqueue(ctx, unservedReq); err != nil {
		t.Fatal(err)
	}

	// Register a cron schedule with CatchUp misfire.
	catchUp, err := bth.MisfireCatchUp(5)
	if err != nil {
		t.Fatal(err)
	}
	schedDef, err := bth.NewCronSchedule("hourly-mail", emailType, emailPayload{To: "cron@example.com"}, "0 * * * *", bth.OverlapSkip)
	if err != nil {
		t.Fatal(err)
	}
	schedDef = schedDef.WithMisfire(catchUp)
	if _, err := client.PutSchedule(ctx, schedDef); err != nil {
		t.Fatal(err)
	}

	// Mount Server.Handler() on an httptest.Server (bound to 127.0.0.1 by httptest).
	adminSrv, err := NewServer(runner.Admin(),
		WithUser("admin", "pass123", RoleOperator),
		WithStaticFS(dashboard.FS()),
		WithClock(clock),
		WithLogger(slog.New(slog.DiscardHandler)),
		WithAuditLogger(slog.New(slog.DiscardHandler)),
	)
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(adminSrv.Handler())
	t.Cleanup(ts.Close)

	httpClient := ts.Client()
	do := func(method, path string, cookie, csrf, body string) httpResp {
		t.Helper()
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, ts.URL+path, r)
		if err != nil {
			t.Fatal(err)
		}
		if cookie != "" {
			req.Header.Set("Cookie", cookie)
		}
		if csrf != "" {
			req.Header.Set(csrfHeader, csrf)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, _ := io.ReadAll(res.Body)
		return httpResp{status: res.StatusCode, headers: res.Header, body: string(b)}
	}

	// 1. Embedded dashboard serves cleanly.
	idx := do(http.MethodGet, "/", "", "", "")
	if idx.status != 200 || !strings.Contains(idx.body, "app.js") {
		t.Fatalf("dashboard index failed: status=%d", idx.status)
	}

	// 2. Sign in.
	loginRes := do(http.MethodPost, "/api/v1/session", "", "", `{"user":"admin","password":"pass123"}`)
	if loginRes.status != 200 {
		t.Fatalf("login failed: %v", loginRes)
	}
	sc := loginRes.headers.Get("Set-Cookie")
	cookie := sc[:strings.IndexByte(sc, ';')]
	csrf := parseJSONMap(t, loginRes.body)["csrf"].(string)

	// 3. Overview & Health.
	ov := parseJSONMap(t, do(http.MethodGet, "/api/v1/overview", cookie, "", "").body)
	if ov["health"] == nil || ov["runners"].(json.Number) != "1" {
		t.Fatalf("unexpected live overview: %v", ov)
	}
	if hr := do(http.MethodGet, "/api/v1/health", cookie, "", ""); hr.status != 200 || parseJSONMap(t, hr.body)["status"] != "RUNNING" {
		t.Fatalf("unexpected live health: %v", hr)
	}

	// 4. Queues + pause + resume.
	qs := parseJSONSlice(t, do(http.MethodGet, "/api/v1/queues", cookie, "", "").body)
	if len(qs) < 2 {
		t.Fatalf("expected >=2 queues, got %v", qs)
	}
	if do(http.MethodPost, "/api/v1/queues/mail/pause", cookie, csrf, "{}").status != 200 {
		t.Fatal("pause mail failed")
	}
	if do(http.MethodPost, "/api/v1/queues/mail/resume", cookie, csrf, "{}").status != 200 {
		t.Fatal("resume mail failed")
	}

	// 5. Tasks, task detail, payload, by-key, cancel-by-key, retry, delete.
	deadPage := parseJSONMap(t, do(http.MethodGet, "/api/v1/tasks?state=DEAD", cookie, "", "").body)
	deadItems := pageItems(t, deadPage)
	if len(deadItems) != 1 || deadItems[0]["id"] != strconv.FormatInt(deadID, 10) {
		t.Fatalf("unexpected dead tasks: %v", deadPage)
	}
	deadRev := deadItems[0]["revision"].(string)

	payloadRes := parseJSONMap(t, do(http.MethodGet, fmt.Sprintf("/api/v1/tasks/%d/payload", deadID), cookie, "", "").body)
	if !strings.Contains(payloadRes["payload"].(string), "ops@example.com") {
		t.Fatalf("unexpected payload: %v", payloadRes)
	}

	byKey := parseJSONMap(t, do(http.MethodGet, "/api/v1/tasks/by-key?key=later-key", cookie, "", "").body)
	if byKey["id"] != strconv.FormatInt(schedID, 10) {
		t.Fatalf("by-key mismatch: %v", byKey)
	}
	if do(http.MethodPost, "/api/v1/tasks/by-key/cancel?key=later-key", cookie, csrf, `{"reason":"stop"}`).status != 200 {
		t.Fatal("cancel-by-key failed")
	}
	if do(http.MethodDelete, fmt.Sprintf("/api/v1/tasks/%d?revision=%s", deadID, deadRev), cookie, csrf, "").status != 200 {
		t.Fatal("delete dead task failed")
	}

	// 6. Schedules (with catchUpMaxFires), upcoming, pause, resume, trigger, delete.
	sPage := parseJSONMap(t, do(http.MethodGet, "/api/v1/schedules", cookie, "", "").body)
	sItems := pageItems(t, sPage)
	if len(sItems) != 1 || sItems[0]["id"] != "hourly-mail" || sItems[0]["catchUpMaxFires"].(json.Number) != "5" {
		t.Fatalf("unexpected schedules: %v", sPage)
	}
	sRev := sItems[0]["revision"].(string)
	if up := parseJSONSlice(t, do(http.MethodGet, "/api/v1/schedules/upcoming", cookie, "", "").body); len(up) != 1 {
		t.Fatalf("unexpected upcoming: %v", up)
	}
	if do(http.MethodPost, "/api/v1/schedules/hourly-mail/pause", cookie, csrf, fmt.Sprintf(`{"revision":%q}`, sRev)).status != 200 {
		t.Fatal("pause schedule failed")
	}
	// Reload revision after pause
	sRev = pageItems(t, parseJSONMap(t, do(http.MethodGet, "/api/v1/schedules", cookie, "", "").body))[0]["revision"].(string)
	if do(http.MethodPost, "/api/v1/schedules/hourly-mail/resume", cookie, csrf, fmt.Sprintf(`{"revision":%q}`, sRev)).status != 200 {
		t.Fatal("resume schedule failed")
	}
	sRev = pageItems(t, parseJSONMap(t, do(http.MethodGet, "/api/v1/schedules", cookie, "", "").body))[0]["revision"].(string)
	if do(http.MethodPost, "/api/v1/schedules/hourly-mail/trigger", cookie, csrf, fmt.Sprintf(`{"revision":%q}`, sRev)).status != 200 {
		t.Fatal("trigger schedule failed")
	}
	sRev = pageItems(t, parseJSONMap(t, do(http.MethodGet, "/api/v1/schedules", cookie, "", "").body))[0]["revision"].(string)
	if do(http.MethodDelete, "/api/v1/schedules/hourly-mail?revision="+sRev, cookie, csrf, "").status != 200 {
		t.Fatal("delete schedule failed")
	}

	// 7. Runners, unserved, issues, logout.
	if runners := parseJSONSlice(t, do(http.MethodGet, "/api/v1/runners", cookie, "", "").body); len(runners) != 1 {
		t.Fatalf("expected 1 runner, got %v", runners)
	}
	unserved := parseJSONSlice(t, do(http.MethodGet, "/api/v1/unserved", cookie, "", "").body)
	if len(unserved) != 1 || unserved[0]["queue"] != "mail" || unserved[0]["type"] != nil {
		t.Fatalf("expected mail unserved, got %v", unserved)
	}
	if issuesRes := do(http.MethodGet, "/api/v1/issues", cookie, "", ""); issuesRes.status != 200 {
		t.Fatalf("issues status=%d", issuesRes.status)
	}
	if do(http.MethodDelete, "/api/v1/session", cookie, csrf, "").status != 200 {
		t.Fatal("logout failed")
	}
	if do(http.MethodGet, "/api/v1/me", cookie, "", "").status != 401 {
		t.Fatal("expected 401 after logout")
	}
}

func mustWriteFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("WriteFile(%s): %v", path, err)
	}
}

func rawHTTPGet(t *testing.T, port int, path string) string {
	t.Helper()
	conn, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()
	_, err = fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n", path)
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	var buf bytes.Buffer
	_, _ = io.Copy(&buf, conn)
	return buf.String()
}

func selfSignedLoopbackTLS(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	tlsCert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}
	return &tls.Config{Certificates: []tls.Certificate{tlsCert}, MinVersion: tls.VersionTLS12},
		&tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
}

type logCapture struct {
	mu   sync.Mutex
	msgs []string
}

func (c *logCapture) Enabled(context.Context, slog.Level) bool { return true }
func (c *logCapture) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	c.msgs = append(c.msgs, r.Message)
	c.mu.Unlock()
	return nil
}
func (c *logCapture) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c *logCapture) WithGroup(string) slog.Handler      { return c }
func (c *logCapture) messages() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.msgs)
}

func TestAdmin502Hardening(t *testing.T) {
	t.Run("content type json required for request bodies", func(t *testing.T) {
		h := newHarness(t)
		for _, ct := range []string{"", "text/plain", "application/x-www-form-urlencoded", "multipart/form-data; boundary=x"} {
			res := h.rawLogin("alice", "s3cret", "Content-Type", ct)
			if res.status != http.StatusUnsupportedMediaType {
				t.Fatalf("login with Content-Type=%q: status=%d, want 415", ct, res.status)
			}
		}
		res := h.rawLogin("alice", "s3cret", "Content-Type", "APPLICATION/JSON; charset=utf-8")
		if res.status != http.StatusOK {
			t.Fatalf("login with application/json; charset=utf-8: status=%d body=%s", res.status, res.body)
		}
		// Authenticated mutations carrying JSON bodies also require application/json.
		adm := h.admin()
		badMut := h.send(http.MethodPost, "/api/v1/tasks/1/retry", adm, `{"revision":"1"}`,
			csrfHeader, adm.csrf, "Content-Type", "text/plain")
		if badMut.status != http.StatusUnsupportedMediaType {
			t.Fatalf("retry with text/plain: status=%d, want 415", badMut.status)
		}
	})

	t.Run("sec-fetch-site sign-in rules", func(t *testing.T) {
		audit := &logCapture{}
		h := newHarness(t,
			WithCORSOrigin("https://dash.example.com"),
			WithAuditLogger(slog.New(audit)),
		)
		// same-origin and none and absent are allowed (including behind Host-rewriting proxies).
		for _, site := range []string{"same-origin", "none"} {
			res := h.rawLogin("alice", "s3cret", "Sec-Fetch-Site", site, "Origin", "https://proxy.internal")
			if res.status != http.StatusOK {
				t.Fatalf("Sec-Fetch-Site=%q: status=%d body=%s", site, res.status, res.body)
			}
		}
		// cross-site and unlisted same-site are refused with 403 and audited.
		for _, site := range []string{"cross-site", "same-site"} {
			res := h.rawLogin("alice", "s3cret", "Sec-Fetch-Site", site, "Origin", "https://other.example.com")
			if res.status != http.StatusForbidden {
				t.Fatalf("Sec-Fetch-Site=%q unlisted origin: status=%d, want 403", site, res.status)
			}
		}
		// Listed CORS origin is allowed even with Sec-Fetch-Site: cross-site or same-site.
		res := h.rawLogin("alice", "s3cret", "Sec-Fetch-Site", "cross-site", "Origin", "https://dash.example.com")
		if res.status != http.StatusOK {
			t.Fatalf("listed CORS origin cross-site login: status=%d body=%s", res.status, res.body)
		}
		foundAudit := false
		for _, m := range audit.messages() {
			if strings.Contains(m, "Admin sign-in refused, sent by a page on another site") {
				foundAudit = true
				break
			}
		}
		if !foundAudit {
			t.Fatalf("expected audit log for cross-site refusal, got %v", audit.messages())
		}
	})

	t.Run("cors rejects wildcard and null and options validate client limits", func(t *testing.T) {
		fake := newFakeAdminOps()
		for _, bad := range []string{"*", "null", "NULL", " ", "ftp://example.com"} {
			if _, err := NewServer(fake, WithUser("alice", "pw", RoleAdmin), WithCORSOrigin(bad)); !errors.Is(err, bth.ErrConfiguration) {
				t.Fatalf("WithCORSOrigin(%q) err = %v, want ErrConfiguration", bad, err)
			}
		}
		if _, err := NewServer(fake, WithUser("alice", "pw", RoleAdmin), WithClientTimeout(0)); !errors.Is(err, bth.ErrConfiguration) {
			t.Fatalf("WithClientTimeout(0) err = %v, want ErrConfiguration", err)
		}
		if _, err := NewServer(fake, WithUser("alice", "pw", RoleAdmin), WithMaxConcurrentRequests(0)); !errors.Is(err, bth.ErrConfiguration) {
			t.Fatalf("WithMaxConcurrentRequests(0) err = %v, want ErrConfiguration", err)
		}
	})

	t.Run("tls omits HSTS header", func(t *testing.T) {
		srvTLS, cliTLS := selfSignedLoopbackTLS(t)
		fake := newFakeAdminOps()
		srv, err := NewServer(fake,
			WithAddr("127.0.0.1:0"),
			WithUser("alice", "s3cret", RoleAdmin),
			WithTLSConfig(srvTLS),
		)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if err := srv.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = srv.Close() })

		client := &http.Client{Transport: &http.Transport{TLSClientConfig: cliTLS}}
		res, err := client.Get("https://" + srv.Addr() + "/")
		if err != nil {
			t.Fatalf("HTTPS GET: %v", err)
		}
		defer res.Body.Close()
		if got := res.Header.Get("Strict-Transport-Security"); got != "" {
			t.Fatalf("expected no HSTS header, got %q", got)
		}
		if got := res.Header.Get("Referrer-Policy"); got != "no-referrer" {
			t.Fatalf("Referrer-Policy = %q, want no-referrer", got)
		}
	})

	t.Run("slow body dropped while slow store call succeeds", func(t *testing.T) {
		fake := newFakeAdminOps()
		slowAdmin := &slowCountsAdmin{fakeAdminOps: fake, delay: 150 * time.Millisecond}
		srv, err := NewServer(slowAdmin,
			WithAddr("127.0.0.1:0"),
			WithUser("alice", "s3cret", RoleAdmin),
			WithClientTimeout(80*time.Millisecond),
			WithLogger(slog.New(slog.DiscardHandler)),
			WithAuditLogger(slog.New(slog.DiscardHandler)),
		)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if err := srv.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = srv.Close() })

		// 1. Slow client body stalls past 80ms and loses its connection.
		conn, err := net.Dial("tcp", srv.Addr())
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		defer conn.Close()
		_, _ = io.WriteString(conn, "POST /api/v1/session HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: 50\r\n\r\n{\"user\":")
		_ = conn.SetReadDeadline(time.Now().Add(time.Second))
		buf := make([]byte, 16)
		n, readErr := conn.Read(buf)
		if readErr == nil && n > 0 {
			t.Fatalf("expected slow body connection to be dropped, got %q", string(buf[:n]))
		}

		// 2. Store call taking 150ms (> 80ms clientTimeout) still succeeds.
		client := &http.Client{Timeout: 5 * time.Second}
		loginReq, _ := http.NewRequest(http.MethodPost, "http://"+srv.Addr()+"/api/v1/session", strings.NewReader(`{"user":"alice","password":"s3cret"}`))
		loginReq.Header.Set("Content-Type", "application/json")
		loginRes, err := client.Do(loginReq)
		if err != nil || loginRes.StatusCode != http.StatusOK {
			t.Fatalf("login failed: res=%v err=%v", loginRes, err)
		}
		cookie, _, _ := strings.Cut(loginRes.Header.Get("Set-Cookie"), ";")
		_ = loginRes.Body.Close()

		ovReq, _ := http.NewRequest(http.MethodGet, "http://"+srv.Addr()+"/api/v1/overview", nil)
		ovReq.Header.Set("Cookie", cookie)
		ovRes, err := client.Do(ovReq)
		if err != nil {
			t.Fatalf("slow overview failed: %v", err)
		}
		defer ovRes.Body.Close()
		if ovRes.StatusCode != http.StatusOK {
			t.Fatalf("slow overview status = %d, want 200", ovRes.StatusCode)
		}
	})

	t.Run("max concurrent requests rejects overflow and frees slot", func(t *testing.T) {
		fake := newFakeAdminOps()
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		gateAdmin := &blockingCountsAdmin{fakeAdminOps: fake, entered: entered, release: release}
		srv, err := NewServer(gateAdmin,
			WithAddr("127.0.0.1:0"),
			WithBearerToken("bot", "tok-123", RoleViewer),
			WithMaxConcurrentRequests(1),
			WithLogger(slog.New(slog.DiscardHandler)),
			WithAuditLogger(slog.New(slog.DiscardHandler)),
		)
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		if err := srv.Start(t.Context()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = srv.Close() })

		firstDone := make(chan error, 1)
		go func() {
			req, _ := http.NewRequest(http.MethodGet, "http://"+srv.Addr()+"/api/v1/overview", nil)
			req.Header.Set("Authorization", "Bearer tok-123")
			c := &http.Client{Timeout: 5 * time.Second}
			res, err := c.Do(req)
			if err != nil {
				firstDone <- err
				return
			}
			_ = res.Body.Close()
			if res.StatusCode != http.StatusOK {
				firstDone <- fmt.Errorf("status=%d", res.StatusCode)
				return
			}
			firstDone <- nil
		}()

		<-entered

		// Second concurrent request must be refused immediately (connection closed).
		req2, _ := http.NewRequest(http.MethodGet, "http://"+srv.Addr()+"/api/v1/overview", nil)
		req2.Header.Set("Authorization", "Bearer tok-123")
		c2 := &http.Client{Timeout: 2 * time.Second}
		if res2, err2 := c2.Do(req2); err2 == nil {
			_ = res2.Body.Close()
			t.Fatalf("expected overflow request connection close, got HTTP %d", res2.StatusCode)
		}

		close(release)
		if err := <-firstDone; err != nil {
			t.Fatalf("first request failed: %v", err)
		}

		// Slot is freed: next request succeeds.
		req3, _ := http.NewRequest(http.MethodGet, "http://"+srv.Addr()+"/api/v1/health", nil)
		req3.Header.Set("Authorization", "Bearer tok-123")
		res3, err := c2.Do(req3)
		if err != nil {
			t.Fatalf("subsequent request after slot release failed: %v", err)
		}
		_ = res3.Body.Close()
		if res3.StatusCode != http.StatusOK && res3.StatusCode != http.StatusNoContent {
			t.Fatalf("subsequent request status = %d", res3.StatusCode)
		}
	})
}

type slowCountsAdmin struct {
	*fakeAdminOps
	delay time.Duration
}

func (s *slowCountsAdmin) Counts(ctx context.Context) (map[string]bth.StateCounts, error) {
	time.Sleep(s.delay)
	return s.fakeAdminOps.Counts(ctx)
}

type blockingCountsAdmin struct {
	*fakeAdminOps
	entered chan struct{}
	release chan struct{}
}

func (b *blockingCountsAdmin) Counts(ctx context.Context) (map[string]bth.StateCounts, error) {
	select {
	case b.entered <- struct{}{}:
	default:
	}
	<-b.release
	return b.fakeAdminOps.Counts(ctx)
}
