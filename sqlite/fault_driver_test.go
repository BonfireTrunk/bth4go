package sqlite_test

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"

	moderncsqlite "modernc.org/sqlite"
)

// FaultCut specifies where in a database round trip a fault is injected.
type FaultCut int

const (
	// CutNone lets the database call proceed normally.
	CutNone FaultCut = iota
	// CutBefore aborts the connection before the database call executes.
	CutBefore
	// CutAfter lets the database call execute, then aborts the connection and returns an error.
	CutAfter
)

type faultMode int

const (
	faultOff faultMode = iota
	faultCount
	faultCut
	faultRandom
	faultDown
)

// FaultPlan decides which SQL statement or commit fault points fail and how.
type FaultPlan struct {
	mu          sync.Mutex
	mode        faultMode
	reached     int
	target      int
	cut         FaultCut
	fired       bool
	rng         *rand.Rand
	probability float64
	budget      int
	faults      int
}

// Count counts reached fault points without cutting any until Disarm.
func (p *FaultPlan) Count() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armLocked(faultCount)
}

// CutAt cuts the 1-indexed point with cut.
func (p *FaultPlan) CutAt(point int, cut FaultCut) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armLocked(faultCut)
	p.target = point
	p.cut = cut
}

// FailRandomly cuts each reached point with the given probability up to maxFaults times.
func (p *FaultPlan) FailRandomly(seed uint64, probability float64, maxFaults int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armLocked(faultRandom)
	p.rng = rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	p.probability = probability
	p.budget = maxFaults
}

// Down cuts every point before execution.
func (p *FaultPlan) Down() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.armLocked(faultDown)
}

// Disarm stops counting and cutting while preserving recorded counts.
func (p *FaultPlan) Disarm() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = faultOff
}

func (p *FaultPlan) armLocked(mode faultMode) {
	p.mode = mode
	p.reached = 0
	p.fired = false
	p.faults = 0
}

// Reached returns how many fault points were reached since the plan was armed.
func (p *FaultPlan) Reached() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reached
}

// Fired reports whether CutAt cut its target point.
func (p *FaultPlan) Fired() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fired
}

// Faults returns how many fault points were cut since the plan was armed.
func (p *FaultPlan) Faults() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.faults
}

// Reach records one fault point and returns whether and how it should be cut.
func (p *FaultPlan) Reach() FaultCut {
	if p == nil {
		return CutNone
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	switch p.mode {
	case faultOff:
		return CutNone
	case faultCount:
		p.reached++
		return CutNone
	case faultCut:
		p.reached++
		if p.reached != p.target {
			return CutNone
		}
		p.fired = true
		p.faults++
		return p.cut
	case faultRandom:
		p.reached++
		if p.faults >= p.budget || p.rng.Float64() >= p.probability {
			return CutNone
		}
		p.faults++
		if p.rng.IntN(2) == 0 {
			return CutBefore
		}
		return CutAfter
	default:
		p.reached++
		p.faults++
		return CutBefore
	}
}

// NewFaultConnector wraps modernc.org/sqlite for dsn so every statement execution and commit
// consults plan and aborts the underlying connection when cut.
func NewFaultConnector(dsn string, plan *FaultPlan) driver.Connector {
	return &faultConnector{
		drv:  &moderncsqlite.Driver{},
		dsn:  dsn,
		plan: plan,
	}
}

type faultConnector struct {
	drv  driver.Driver
	dsn  string
	plan *FaultPlan
}

func (c *faultConnector) Connect(_ context.Context) (driver.Conn, error) {
	realConn, err := c.drv.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &faultConn{real: realConn, plan: c.plan}, nil
}

func (c *faultConnector) Driver() driver.Driver {
	return c.drv
}

type faultConn struct {
	real    driver.Conn
	plan    *FaultPlan
	aborted atomic.Bool
}

var (
	_ driver.Conn               = (*faultConn)(nil)
	_ driver.ConnPrepareContext = (*faultConn)(nil)
	_ driver.ConnBeginTx        = (*faultConn)(nil)
	_ driver.ExecerContext      = (*faultConn)(nil)
	_ driver.QueryerContext     = (*faultConn)(nil)
	_ driver.Validator          = (*faultConn)(nil)
	_ driver.SessionResetter    = (*faultConn)(nil)
)

func (c *faultConn) abort() {
	if c.aborted.CompareAndSwap(false, true) {
		_ = c.real.Close()
	}
}

func (c *faultConn) IsValid() bool {
	return !c.aborted.Load()
}

func (c *faultConn) ResetSession(_ context.Context) error {
	if c.aborted.Load() {
		return driver.ErrBadConn
	}
	return nil
}

func (c *faultConn) Close() error {
	if c.aborted.CompareAndSwap(false, true) {
		return c.real.Close()
	}
	return nil
}

func (c *faultConn) Prepare(query string) (driver.Stmt, error) {
	return c.PrepareContext(context.Background(), query)
}

func (c *faultConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if c.aborted.Load() {
		return nil, errors.New("connection aborted")
	}
	var st driver.Stmt
	var err error
	if pc, ok := c.real.(driver.ConnPrepareContext); ok {
		st, err = pc.PrepareContext(ctx, query)
	} else {
		st, err = c.real.Prepare(query)
	}
	if err != nil {
		return nil, err
	}
	return &faultStmt{conn: c, real: st, query: query}, nil
}

func (c *faultConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *faultConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if c.aborted.Load() {
		return nil, errors.New("connection aborted")
	}
	var tx driver.Tx
	var err error
	if bt, ok := c.real.(driver.ConnBeginTx); ok {
		tx, err = bt.BeginTx(ctx, opts)
	} else {
		tx, err = c.real.Begin()
	}
	if err != nil {
		return nil, err
	}
	return &faultTx{conn: c, real: tx}, nil
}

func (c *faultConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.aborted.Load() {
		return nil, errors.New("connection aborted")
	}
	cut := c.plan.Reach()
	if cut == CutBefore {
		c.abort()
		return nil, fmt.Errorf("injected fault before exec %q", query)
	}
	var res driver.Result
	var err error
	if ec, ok := c.real.(driver.ExecerContext); ok {
		res, err = ec.ExecContext(ctx, query, args)
	} else {
		st, prepErr := c.real.Prepare(query)
		if prepErr != nil {
			return nil, prepErr
		}
		defer st.Close()
		if se, ok := st.(driver.StmtExecContext); ok {
			res, err = se.ExecContext(ctx, args)
		} else {
			res, err = st.Exec(namedToValues(args))
		}
	}
	if err != nil {
		return nil, err
	}
	if cut == CutAfter {
		c.abort()
		return nil, fmt.Errorf("injected fault after exec %q", query)
	}
	return res, nil
}

func (c *faultConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.aborted.Load() {
		return nil, errors.New("connection aborted")
	}
	cut := c.plan.Reach()
	if cut == CutBefore {
		c.abort()
		return nil, fmt.Errorf("injected fault before query %q", query)
	}
	var rows driver.Rows
	var err error
	if qc, ok := c.real.(driver.QueryerContext); ok {
		rows, err = qc.QueryContext(ctx, query, args)
	} else {
		st, prepErr := c.real.Prepare(query)
		if prepErr != nil {
			return nil, prepErr
		}
		defer st.Close()
		if sq, ok := st.(driver.StmtQueryContext); ok {
			rows, err = sq.QueryContext(ctx, args)
		} else {
			rows, err = st.Query(namedToValues(args))
		}
	}
	if err != nil {
		return nil, err
	}
	if cut == CutAfter {
		_ = rows.Close()
		c.abort()
		return nil, fmt.Errorf("injected fault after query %q", query)
	}
	return rows, nil
}

type faultStmt struct {
	conn  *faultConn
	real  driver.Stmt
	query string
}

var (
	_ driver.Stmt             = (*faultStmt)(nil)
	_ driver.StmtExecContext  = (*faultStmt)(nil)
	_ driver.StmtQueryContext = (*faultStmt)(nil)
)

func (s *faultStmt) Close() error {
	return s.real.Close()
}

func (s *faultStmt) NumInput() int {
	return s.real.NumInput()
}

func (s *faultStmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), valuesToNamed(args))
}

func (s *faultStmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), valuesToNamed(args))
}

func (s *faultStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if s.conn.aborted.Load() {
		return nil, errors.New("connection aborted")
	}
	cut := s.conn.plan.Reach()
	if cut == CutBefore {
		s.conn.abort()
		return nil, fmt.Errorf("injected fault before stmt exec %q", s.query)
	}
	var res driver.Result
	var err error
	if se, ok := s.real.(driver.StmtExecContext); ok {
		res, err = se.ExecContext(ctx, args)
	} else {
		res, err = s.real.Exec(namedToValues(args))
	}
	if err != nil {
		return nil, err
	}
	if cut == CutAfter {
		s.conn.abort()
		return nil, fmt.Errorf("injected fault after stmt exec %q", s.query)
	}
	return res, nil
}

func (s *faultStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if s.conn.aborted.Load() {
		return nil, errors.New("connection aborted")
	}
	cut := s.conn.plan.Reach()
	if cut == CutBefore {
		s.conn.abort()
		return nil, fmt.Errorf("injected fault before stmt query %q", s.query)
	}
	var rows driver.Rows
	var err error
	if sq, ok := s.real.(driver.StmtQueryContext); ok {
		rows, err = sq.QueryContext(ctx, args)
	} else {
		rows, err = s.real.Query(namedToValues(args))
	}
	if err != nil {
		return nil, err
	}
	if cut == CutAfter {
		_ = rows.Close()
		s.conn.abort()
		return nil, fmt.Errorf("injected fault after stmt query %q", s.query)
	}
	return rows, nil
}

type faultTx struct {
	conn *faultConn
	real driver.Tx
}

func (t *faultTx) Commit() error {
	if t.conn.aborted.Load() {
		return errors.New("connection aborted")
	}
	cut := t.conn.plan.Reach()
	if cut == CutBefore {
		t.conn.abort()
		return errors.New("injected fault before commit")
	}
	if err := t.real.Commit(); err != nil {
		return err
	}
	if cut == CutAfter {
		t.conn.abort()
		return errors.New("injected fault after commit")
	}
	return nil
}

func (t *faultTx) Rollback() error {
	if t.conn.aborted.Load() {
		return nil
	}
	return t.real.Rollback()
}

func namedToValues(args []driver.NamedValue) []driver.Value {
	out := make([]driver.Value, len(args))
	for i, a := range args {
		out[i] = a.Value
	}
	return out
}

func valuesToNamed(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}
	return out
}
