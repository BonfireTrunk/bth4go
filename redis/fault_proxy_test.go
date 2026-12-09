package redis_test

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type faultCut int

const (
	cutNone faultCut = iota
	cutBefore
	cutAfter
)

type replyAction int

const (
	replyPass replyAction = iota
	replyDrop
)

// notFaultPoints lists connection setup, liveness, and teardown commands that are not fault points.
var notFaultPoints = map[string]struct{}{
	"hello":  {},
	"auth":   {},
	"client": {},
	"select": {},
	"ping":   {},
	"quit":   {},
	"reset":  {},
}

// faultyRedisProxy is a loopback TCP proxy between a Redis client and server that cuts
// connections before or after individual RESP commands according to a reach callback.
type faultyRedisProxy struct {
	upstream string
	reach    func() faultCut
	listener net.Listener

	closed atomic.Bool
	mu     sync.Mutex
	open   map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func newFaultyRedisProxy(upstream string, reach func() faultCut) (*faultyRedisProxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &faultyRedisProxy{
		upstream: upstream,
		reach:    reach,
		listener: ln,
		open:     make(map[net.Conn]struct{}),
	}
	p.wg.Go(p.acceptLoop)
	return p, nil
}

func (p *faultyRedisProxy) addr() string {
	return p.listener.Addr().String()
}

func (p *faultyRedisProxy) port() int {
	return p.listener.Addr().(*net.TCPAddr).Port
}

func (p *faultyRedisProxy) Close() error {
	p.closed.Store(true)
	err := p.listener.Close()
	p.mu.Lock()
	conns := make([]net.Conn, 0, len(p.open))
	for c := range p.open {
		conns = append(conns, c)
	}
	p.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
	p.wg.Wait()
	return err
}

func (p *faultyRedisProxy) trackConn(c net.Conn) {
	p.mu.Lock()
	p.open[c] = struct{}{}
	p.mu.Unlock()
}

func (p *faultyRedisProxy) untrackConn(c net.Conn) {
	p.mu.Lock()
	delete(p.open, c)
	p.mu.Unlock()
}

func (p *faultyRedisProxy) acceptLoop() {
	for !p.closed.Load() {
		clientConn, err := p.listener.Accept()
		if err != nil {
			if p.closed.Load() {
				return
			}
			continue
		}
		serverConn, err := net.Dial("tcp", p.upstream)
		if err != nil {
			_ = clientConn.Close()
			continue
		}
		if tc, ok := clientConn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		if tc, ok := serverConn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		p.trackConn(clientConn)
		p.trackConn(serverConn)

		conn := &proxyConnection{
			proxy:   p,
			client:  clientConn,
			server:  serverConn,
			replies: make(chan replyAction, 1024),
			done:    make(chan struct{}),
		}
		p.wg.Go(conn.forwardCommands)
		p.wg.Go(conn.forwardReplies)
	}
}

type proxyConnection struct {
	proxy     *faultyRedisProxy
	client    net.Conn
	server    net.Conn
	replies   chan replyAction
	done      chan struct{}
	closeOnce sync.Once
}

func (c *proxyConnection) endBoth() {
	c.closeOnce.Do(func() {
		close(c.done)
		_ = c.client.Close()
		_ = c.server.Close()
		c.proxy.untrackConn(c.client)
		c.proxy.untrackConn(c.server)
	})
}

func (c *proxyConnection) forwardCommands() {
	cutAfterHit := false
	defer func() {
		if !cutAfterHit {
			c.endBoth()
		}
	}()

	in := bufio.NewReaderSize(c.client, 1<<16)
	var raw bytes.Buffer
	for {
		raw.Reset()
		name, ok, err := readRESPCommand(in, &raw)
		if err != nil || !ok {
			return
		}
		cut := cutNone
		if _, skip := notFaultPoints[name]; !skip && c.proxy.reach != nil {
			cut = c.proxy.reach()
		}
		if cut == cutBefore {
			return
		}
		action := replyPass
		if cut == cutAfter {
			action = replyDrop
		}
		select {
		case c.replies <- action:
		case <-c.done:
			return
		}
		if _, err := c.server.Write(raw.Bytes()); err != nil {
			return
		}
		if cut == cutAfter {
			// Subsequent pipelined commands must not reach the server; forwardReplies closes both sockets after dropping this reply.
			cutAfterHit = true
			return
		}
	}
}

func (c *proxyConnection) forwardReplies() {
	defer c.endBoth()

	in := bufio.NewReaderSize(c.server, 1<<16)
	var raw bytes.Buffer
	for {
		raw.Reset()
		if err := readRESPReply(in, &raw); err != nil {
			return
		}
		select {
		case action := <-c.replies:
			if action == replyDrop {
				return
			}
		case <-c.done:
			return
		}
		if _, err := c.client.Write(raw.Bytes()); err != nil {
			return
		}
	}
}

// readRESPCommand reads one RESP array of bulk strings into raw and returns its lowercased command name.
func readRESPCommand(in *bufio.Reader, raw *bytes.Buffer) (string, bool, error) {
	first, err := in.ReadByte()
	if err != nil {
		if err == io.EOF {
			return "", false, nil
		}
		return "", false, err
	}
	raw.WriteByte(first)
	if first != '*' {
		return "", false, fmt.Errorf("a command is an array, not %q", first)
	}
	count, err := readRESPLineNum(in, raw)
	if err != nil {
		return "", false, err
	}
	var name string
	for i := range int(count) {
		typ, err := in.ReadByte()
		if err != nil {
			return "", false, err
		}
		if typ != '$' {
			return "", false, fmt.Errorf("a command part is a bulk string, not %q", typ)
		}
		raw.WriteByte(typ)
		length, err := readRESPLineNum(in, raw)
		if err != nil {
			return "", false, err
		}
		buf := make([]byte, int(length)+2)
		if _, err := io.ReadFull(in, buf); err != nil {
			return "", false, err
		}
		raw.Write(buf)
		if i == 0 {
			name = strings.ToLower(string(buf[:length]))
		}
	}
	return name, true, nil
}

// readRESPReply reads one complete RESP2 or RESP3 reply frame into raw.
func readRESPReply(in *bufio.Reader, raw *bytes.Buffer) error {
	typ, err := in.ReadByte()
	if err != nil {
		return err
	}
	raw.WriteByte(typ)
	switch typ {
	case '+', '-', ':', ',', '(', '#', '_':
		_, err := readRESPLineNum(in, raw)
		return err
	case '$', '=', '!':
		length, err := readRESPLineNum(in, raw)
		if err != nil {
			return err
		}
		if length >= 0 {
			buf := make([]byte, int(length)+2)
			if _, err := io.ReadFull(in, buf); err != nil {
				return err
			}
			raw.Write(buf)
		}
		return nil
	case '*', '~', '>':
		count, err := readRESPLineNum(in, raw)
		if err != nil {
			return err
		}
		for range int(count) {
			if err := readRESPReply(in, raw); err != nil {
				return err
			}
		}
		return nil
	case '%':
		count, err := readRESPLineNum(in, raw)
		if err != nil {
			return err
		}
		for range 2 * int(count) {
			if err := readRESPReply(in, raw); err != nil {
				return err
			}
		}
		return nil
	case '|':
		count, err := readRESPLineNum(in, raw)
		if err != nil {
			return err
		}
		for range 2 * int(count) {
			if err := readRESPReply(in, raw); err != nil {
				return err
			}
		}
		return readRESPReply(in, raw)
	default:
		return fmt.Errorf("unknown reply type %q", typ)
	}
}

func readRESPLineNum(in *bufio.Reader, raw *bytes.Buffer) (int64, error) {
	line, err := in.ReadBytes('\n')
	if err != nil {
		return 0, err
	}
	raw.Write(line)
	trimmed := strings.TrimRight(string(line), "\r\n")
	n, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, nil
	}
	return n, nil
}

func encodeRESPCommand(parts ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(parts))
	for _, p := range parts {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(p), p)
	}
	return b.String()
}

func TestFaultyRedisProxyPassThroughAndNonPoints(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var received []string
	srv := startFakeRESPServer(t, func(cmd []string) string {
		mu.Lock()
		received = append(received, strings.Join(cmd, " "))
		mu.Unlock()
		switch strings.ToUpper(cmd[0]) {
		case "PING":
			return "+PONG\r\n"
		case "GET":
			return "$-1\r\n"
		case "HGETALL":
			return "%1\r\n$1\r\na\r\n$1\r\nb\r\n"
		case "LRANGE":
			return "*2\r\n:1\r\n$3\r\nfoo\r\n"
		default:
			return "+OK\r\n"
		}
	})

	var points atomic.Int32
	proxy, err := newFaultyRedisProxy(srv.addr, func() faultCut {
		points.Add(1)
		return cutNone
	})
	if err != nil {
		t.Fatalf("newFaultyRedisProxy: %v", err)
	}
	defer func() { _ = proxy.Close() }()

	if proxy.port() <= 0 {
		t.Fatalf("invalid proxy port %d", proxy.port())
	}

	conn, err := net.DialTimeout("tcp", proxy.addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(conn)

	send := func(wantReply string, args ...string) {
		t.Helper()
		if _, err := io.WriteString(conn, encodeRESPCommand(args...)); err != nil {
			t.Fatalf("write %v: %v", args, err)
		}
		var got bytes.Buffer
		if err := readRESPReply(r, &got); err != nil {
			t.Fatalf("read reply for %v: %v", args, err)
		}
		if got.String() != wantReply {
			t.Fatalf("reply for %v = %q, want %q", args, got.String(), wantReply)
		}
	}

	send("+PONG\r\n", "PING")
	send("+OK\r\n", "CLIENT", "SETNAME", "test")
	send("$-1\r\n", "GET", "missing")
	send("%1\r\n$1\r\na\r\n$1\r\nb\r\n", "HGETALL", "k")
	send("*2\r\n:1\r\n$3\r\nfoo\r\n", "LRANGE", "f", "0", "-1")

	if got := points.Load(); got != 3 {
		t.Errorf("counted fault points = %d, want 3 (PING and CLIENT excluded)", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(received) != 5 {
		t.Errorf("server received %d commands, want 5: %v", len(received), received)
	}
}

func TestFaultyRedisProxyCutBeforeDropsBeforeServerSeesCommand(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var received []string
	srv := startFakeRESPServer(t, func(cmd []string) string {
		mu.Lock()
		received = append(received, strings.Join(cmd, " "))
		mu.Unlock()
		return "+OK\r\n"
	})

	var points atomic.Int32
	proxy, err := newFaultyRedisProxy(srv.addr, func() faultCut {
		if points.Add(1) == 2 {
			return cutBefore
		}
		return cutNone
	})
	if err != nil {
		t.Fatalf("newFaultyRedisProxy: %v", err)
	}
	defer func() { _ = proxy.Close() }()

	conn, err := net.DialTimeout("tcp", proxy.addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(conn)

	if _, err := io.WriteString(conn, encodeRESPCommand("SET", "k1", "v1")); err != nil {
		t.Fatalf("write cmd1: %v", err)
	}
	var got bytes.Buffer
	if err := readRESPReply(r, &got); err != nil || got.String() != "+OK\r\n" {
		t.Fatalf("cmd1 reply = %q, %v", got.String(), err)
	}

	if _, err := io.WriteString(conn, encodeRESPCommand("SET", "k2", "v2")); err != nil {
		t.Fatalf("write cmd2: %v", err)
	}
	got.Reset()
	if err := readRESPReply(r, &got); err == nil {
		t.Fatalf("expected connection cut for cmd2, got %q", got.String())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0] != "SET k1 v1" {
		t.Fatalf("server received %v, want only [SET k1 v1]", received)
	}
}

func TestFaultyRedisProxyCutAfterExecutesCommandDropsReplyAndTruncatesPipeline(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var received []string
	firstDone := make(chan struct{})
	srv := startFakeRESPServer(t, func(cmd []string) string {
		mu.Lock()
		received = append(received, strings.Join(cmd, " "))
		n := len(received)
		mu.Unlock()
		if n == 1 {
			close(firstDone)
		}
		return "+OK\r\n"
	})

	proxy, err := newFaultyRedisProxy(srv.addr, func() faultCut {
		return cutAfter
	})
	if err != nil {
		t.Fatalf("newFaultyRedisProxy: %v", err)
	}
	defer func() { _ = proxy.Close() }()

	conn, err := net.DialTimeout("tcp", proxy.addr(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(conn)

	// Send two pipelined commands at once: first hits cutAfter, second must never reach server.
	pipeline := encodeRESPCommand("SET", "k1", "v1") + encodeRESPCommand("SET", "k2", "v2")
	if _, err := io.WriteString(conn, pipeline); err != nil {
		t.Fatalf("write pipeline: %v", err)
	}

	var got bytes.Buffer
	if err := readRESPReply(r, &got); err == nil {
		t.Fatalf("expected cutAfter to drop reply and close socket, got %q", got.String())
	}

	select {
	case <-firstDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server to receive first command")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0] != "SET k1 v1" {
		t.Fatalf("server received %v, want only [SET k1 v1]", received)
	}
}
