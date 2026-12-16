package postgres

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type poolOpKind uint8

const (
	opQuery poolOpKind = iota + 1
	opExec
	opPing
	opClose
	opBegin
	opCommit
	opRollback
)

type poolExpectation struct {
	err       error
	rows      *fakeRows
	tx        *fakeTx
	sql       string
	tag       pgconn.CommandTag
	args      []any
	delay     time.Duration
	remaining int
	kind      poolOpKind
}

func (e *poolExpectation) withArgs(args ...any) *poolExpectation {
	e.args = args
	return e
}

func (e *poolExpectation) willReturnRows(rows *fakeRows) {
	e.rows = rows
}

func (e *poolExpectation) willReturnError(err error) {
	e.err = err
}

func (e *poolExpectation) willReturnTag(tag string) {
	e.tag = pgconn.NewCommandTag(tag)
}

func (e *poolExpectation) withDelay(d time.Duration) *poolExpectation {
	e.delay = d
	return e
}

func (e *poolExpectation) times(n int) *poolExpectation {
	e.remaining = n
	return e
}

type fakePool struct {
	pingHandler  func(ctx context.Context) error
	expectations []*poolExpectation
	returnedRows []*fakeRows
	mu           sync.Mutex
	closed       bool
}

func newFakePool(t *testing.T) *fakePool {
	t.Helper()
	fp := new(fakePool)
	t.Cleanup(func() {
		fp.assertExpectationsMet(t)
		fp.closeIfOpen()
	})
	return fp
}

func (fp *fakePool) expect(kind poolOpKind, sql string) *poolExpectation {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	exp := new(poolExpectation{
		kind:      kind,
		sql:       sql,
		remaining: 1,
	})
	fp.expectations = append(fp.expectations, exp)
	return exp
}

func (fp *fakePool) expectQuery(sql string) *poolExpectation { return fp.expect(opQuery, sql) }
func (fp *fakePool) expectExec(sql string) *poolExpectation  { return fp.expect(opExec, sql) }
func (fp *fakePool) expectPing() *poolExpectation            { return fp.expect(opPing, "") }
func (fp *fakePool) expectClose() *poolExpectation           { return fp.expect(opClose, "") }
func (fp *fakePool) expectBegin() *poolExpectation           { return fp.expect(opBegin, "") }
func (fp *fakePool) expectCommit() *poolExpectation          { return fp.expect(opCommit, "") }

func (fp *fakePool) nextExpectation(kind poolOpKind, sql string, args []any) (*poolExpectation, error) {
	fp.mu.Lock()
	defer fp.mu.Unlock()

	if fp.closed {
		return nil, pgconn.ErrConnClosed
	}
	if len(fp.expectations) == 0 {
		return nil, fmt.Errorf("unexpected pool call (kind=%d, sql=%q)", kind, sql)
	}
	exp := fp.expectations[0]
	if exp.kind != kind {
		return nil, fmt.Errorf("unexpected pool op kind=%d, want %d", kind, exp.kind)
	}
	if exp.sql != sql {
		return nil, fmt.Errorf("sql mismatch:\ngot:  %q\nwant: %q", sql, exp.sql)
	}
	if len(exp.args) != len(args) || (len(exp.args) > 0 && !reflect.DeepEqual(exp.args, args)) {
		return nil, fmt.Errorf("args mismatch: got %v, want %v", args, exp.args)
	}
	exp.remaining--
	if exp.remaining <= 0 {
		fp.expectations = fp.expectations[1:]
	}
	return exp, nil
}

func (fp *fakePool) consumeIfNext(kind poolOpKind) (*poolExpectation, bool) {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if fp.closed || len(fp.expectations) == 0 || fp.expectations[0].kind != kind {
		return nil, false
	}
	exp := fp.expectations[0]
	exp.remaining--
	if exp.remaining <= 0 {
		fp.expectations = fp.expectations[1:]
	}
	return exp, true
}

func waitForDelay(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (fp *fakePool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	exp, err := fp.nextExpectation(opQuery, sql, args)
	if err != nil {
		return nil, err
	}
	if delayErr := waitForDelay(ctx, exp.delay); delayErr != nil {
		return nil, delayErr
	}
	if exp.err != nil {
		return nil, exp.err
	}
	if exp.rows != nil {
		fp.mu.Lock()
		fp.returnedRows = append(fp.returnedRows, exp.rows)
		fp.mu.Unlock()
	}
	return exp.rows, nil
}

func (fp *fakePool) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	exp, err := fp.nextExpectation(opExec, sql, arguments)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	if delayErr := waitForDelay(ctx, exp.delay); delayErr != nil {
		return pgconn.CommandTag{}, delayErr
	}
	if exp.err != nil {
		return pgconn.CommandTag{}, exp.err
	}
	return exp.tag, nil
}

func (fp *fakePool) Ping(ctx context.Context) error {
	if fp.pingHandler != nil {
		return fp.pingHandler(ctx)
	}
	exp, err := fp.nextExpectation(opPing, "", nil)
	if err != nil {
		return err
	}
	if delayErr := waitForDelay(ctx, exp.delay); delayErr != nil {
		return delayErr
	}
	return exp.err
}

func (fp *fakePool) Begin(ctx context.Context) (pgx.Tx, error) {
	exp, err := fp.nextExpectation(opBegin, "", nil)
	if err != nil {
		return nil, err
	}
	if delayErr := waitForDelay(ctx, exp.delay); delayErr != nil {
		return nil, delayErr
	}
	if exp.err != nil {
		return nil, exp.err
	}
	if exp.tx != nil {
		return exp.tx, nil
	}
	return new(fakeTx{fp: fp}), nil
}

func (fp *fakePool) Close() {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if len(fp.expectations) > 0 && fp.expectations[0].kind == opClose {
		fp.expectations[0].remaining--
		if fp.expectations[0].remaining <= 0 {
			fp.expectations = fp.expectations[1:]
		}
	}
	fp.closed = true
}

func (fp *fakePool) closeIfOpen() {
	fp.mu.Lock()
	defer fp.mu.Unlock()
	fp.closed = true
}

func (fp *fakePool) assertExpectationsMet(t *testing.T) {
	t.Helper()
	fp.mu.Lock()
	defer fp.mu.Unlock()
	if len(fp.expectations) > 0 {
		t.Errorf("unmet fakePool expectations: %d remaining (next kind=%d)", len(fp.expectations), fp.expectations[0].kind)
	}
	for i, r := range fp.returnedRows {
		if !r.closed {
			t.Errorf("returned fakeRows[%d] was not closed", i)
		}
	}
}

type fakeTx struct {
	pgx.Tx
	fp     *fakePool
	closed bool
}

func (tx *fakeTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if tx.closed {
		return pgconn.CommandTag{}, pgx.ErrTxClosed
	}
	return tx.fp.Exec(ctx, sql, arguments...)
}

func (tx *fakeTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if tx.closed {
		return nil, pgx.ErrTxClosed
	}
	return tx.fp.Query(ctx, sql, args...)
}

func (tx *fakeTx) Commit(ctx context.Context) error {
	if tx.closed {
		return pgx.ErrTxClosed
	}
	exp, err := tx.fp.nextExpectation(opCommit, "", nil)
	tx.closed = true
	if err != nil {
		return err
	}
	if delayErr := waitForDelay(ctx, exp.delay); delayErr != nil {
		return delayErr
	}
	return exp.err
}

func (tx *fakeTx) Rollback(_ context.Context) error {
	if tx.closed {
		return pgx.ErrTxClosed
	}
	tx.closed = true
	if exp, ok := tx.fp.consumeIfNext(opRollback); ok {
		return exp.err
	}
	return nil
}

type fakeRows struct {
	pgx.Rows
	rowErr   error
	closeErr error
	err      error
	columns  []string
	data     [][]any
	idx      int
	errRow   int
	closed   bool
}

func newFakeRows(columns ...string) *fakeRows {
	return new(fakeRows{
		columns: columns,
		idx:     -1,
		errRow:  -1,
	})
}

func (r *fakeRows) addRow(values ...any) *fakeRows {
	r.data = append(r.data, values)
	return r
}

func (r *fakeRows) withRowError(rowIdx int, err error) *fakeRows {
	r.errRow = rowIdx
	r.rowErr = err
	return r
}

func (r *fakeRows) withCloseError(err error) *fakeRows {
	r.closeErr = err
	return r
}

func (r *fakeRows) Close() {
	if !r.closed {
		r.closed = true
		if r.err == nil && r.closeErr != nil {
			r.err = r.closeErr
		}
	}
}

func (r *fakeRows) Err() error {
	return r.err
}

func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription {
	descs := make([]pgconn.FieldDescription, len(r.columns))
	for i, col := range r.columns {
		descs[i] = pgconn.FieldDescription{Name: col}
	}
	return descs
}

func (r *fakeRows) Next() bool {
	if r.closed || r.err != nil {
		return false
	}
	nextIdx := r.idx + 1
	if r.errRow == nextIdx && r.rowErr != nil {
		r.err = r.rowErr
		r.Close()
		return false
	}
	if nextIdx >= len(r.data) {
		r.Close()
		return false
	}
	r.idx = nextIdx
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	if r.idx < 0 || r.idx >= len(r.data) {
		return errors.New("scan called without active row")
	}
	row := r.data[r.idx]
	if len(dest) != len(row) {
		return fmt.Errorf("scan column count mismatch: dest=%d row=%d", len(dest), len(row))
	}
	for i, val := range row {
		if val == nil {
			return fmt.Errorf("cannot scan nil into column %d", i)
		}
		switch target := dest[i].(type) {
		case *string:
			s, ok := val.(string)
			if !ok {
				return fmt.Errorf("column %d: cannot scan %T into *string", i, val)
			}
			*target = s
		case *int:
			n, ok := val.(int)
			if !ok {
				return fmt.Errorf("column %d: cannot scan %T into *int", i, val)
			}
			*target = n
		case *bool:
			b, ok := val.(bool)
			if !ok {
				return fmt.Errorf("column %d: cannot scan %T into *bool", i, val)
			}
			*target = b
		default:
			return fmt.Errorf("column %d: unsupported scan destination %T", i, dest[i])
		}
	}
	return nil
}
