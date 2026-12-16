package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/internal/platform"
	"github.com/flexer2006/findline-core/tests/testutil"
)

const (
	defaultTestTimeout  = 500 * time.Millisecond
	shortTestTimeout    = 50 * time.Millisecond
	deadlineTestTimeout = 40 * time.Millisecond
	deadlineTestDelay   = 200 * time.Millisecond
	customTestTimeout   = 750 * time.Millisecond
	healingTestTimeout  = 100 * time.Millisecond

	testSubjectA     = "tok_s01"
	testSubjectEmpty = "tok_s02"
	testTenantA      = "tok_t01"
	testIndexA       = "tok_idx_01"
	testIndexB       = "tok_idx_02"
	testIndexUnknown = "tok_idx_99"

	testDSNValid       = "postgres://tok_u01@127.0.0.1:5432/tok_db01?sslmode=disable"
	testDSNUnreachable = "postgres://h01.synth.invalid:5432/tok_db01?sslmode=disable"
	testDSNInvalid     = "invalid-dsn-without-protocol-or-params ::: ///"

	pgCodeQueryCanceled = "57014"
	pgCodeAdminShutdown = "57P01"
	pgCodeConnFailure   = "08006"
	pgCodeSyntaxError   = "42601"

	testMigration1Up   = "000001_tok_init.up.sql"
	testMigration2Up   = "000002_tok_ext.up.sql"
	testMigration1Down = "000001_tok_init.down.sql"
	testDDLCreateT1    = "CREATE TABLE tok_tbl_01 (id int);"
	testDDLCreateT2    = "CREATE TABLE tok_tbl_02 (id int);"
	testDDLDropT1      = "DROP TABLE tok_tbl_01;"
	testDDLInvalid     = "INVALID SQL SYNTAX;"
	testTagCreateTable = "CREATE TABLE"
	testTagSelect      = "SELECT"
	testTagInsert      = "INSERT 0 1"

	colLogicalIndexID    = "logical_index_id"
	colTenantID          = "tenant_id"
	colVersion           = "version"
	colSubjectAuthorized = "subject_authorized"
	colIndexValid        = "index_valid"

	concurrentTestGoroutines = 20
)

//go:embed sql/*.sql
var testEmbeddedSQLFS embed.FS

func TestMain(m *testing.M) {
	testutil.VerifyTestMain(m)
}

func newWithPool(pool pgPool, statementTimeout time.Duration) *Store {
	if statementTimeout <= 0 {
		statementTimeout = (config.Postgres{}).WithDefaults().StatementTimeout
	}
	return new(Store{
		pool:             pool,
		statementTimeout: statementTimeout,
	})
}

func newMockStore(t *testing.T) (*Store, *fakePool) {
	t.Helper()
	fp := newFakePool(t)
	return newWithPool(fp, defaultTestTimeout), fp
}

func migrateDir(ctx context.Context, s *Store, migrationsDir string) (err error) {
	if _, poolErr := s.ensurePool(ctx); poolErr != nil {
		return domain.NewError(domain.ErrInternal, poolErr.Error())
	}
	root, openErr := os.OpenRoot(migrationsDir)
	if openErr != nil {
		return fmt.Errorf("failed to open migrations directory %q: %w", migrationsDir, openErr)
	}
	defer func() { err = platform.CloseWithErr(root, err) }()
	return s.migrateFS(ctx, root.FS(), migrationRootDir)
}

func expectMigrationPreamble(fp *fakePool, appliedVersions ...string) {
	fp.expectBegin()
	fp.expectExec(sqlAdvisoryXactLock).withArgs(migrationAdvisoryLockID).willReturnTag(testTagSelect)
	fp.expectExec(sqlCreateAuthSchema).willReturnTag("CREATE SCHEMA")
	fp.expectExec(sqlCreateSchemaMigrations).willReturnTag(testTagCreateTable)
	rows := newFakeRows(colVersion)
	for _, v := range appliedVersions {
		rows.addRow(v)
	}
	fp.expectQuery(sqlSelectAppliedMigrations).willReturnRows(rows)
}

func expectMigrationFile(fp *fakePool, fileName, ddl string) {
	fp.expectExec(ddl).willReturnTag(testTagCreateTable)
	fp.expectExec(sqlInsertMigration).withArgs(fileName).willReturnTag(testTagInsert)
}

func assertPgError(t *testing.T, err, wantSentinel error, wantCode string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error wrapping %v, got nil", wantSentinel)
	}
	if !errors.Is(err, wantSentinel) {
		t.Fatalf("errors.Is(%v, %v) = false, want true", err, wantSentinel)
	}
	if wantCode != "" {
		if !strings.Contains(err.Error(), wantCode) {
			t.Errorf("error %v does not contain pg code %q", err, wantCode)
		}
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.Code != wantCode {
			t.Errorf("unwrapped pgconn.PgError = (%v, %v), want code %q", pgErr, ok, wantCode)
		}
	}
}

func TestEmbeddedSQLContract(t *testing.T) {
	t.Parallel()

	entries, err := fs.ReadDir(testEmbeddedSQLFS, "sql")
	if err != nil {
		t.Fatalf("read embedded sql dir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 embedded SQL files in sql/, got %d", len(entries))
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".sql") {
			t.Errorf("unexpected entry in sql/: %s", entry.Name())
		}
		raw, readErr := fs.ReadFile(testEmbeddedSQLFS, "sql/"+entry.Name())
		if readErr != nil {
			t.Fatalf("read sql/%s: %v", entry.Name(), readErr)
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" || !strings.HasSuffix(trimmed, ";") {
			t.Errorf("sql/%s must be non-empty and terminate with ';'", entry.Name())
		}
	}

	requiredActiveGrants := [...]string{
		"findline_auth.subject_grants",
		"findline_auth.logical_indexes",
		"sg.subject_id = $1",
		"ORDER BY sg.grant_id",
	}
	for _, clause := range requiredActiveGrants {
		if !strings.Contains(activeGrantsSQL, clause) {
			t.Errorf("active_grants.sql missing required clause %q", clause)
		}
	}

	requiredIngestAccess := [...]string{
		"findline_auth.subjects",
		"SYSTEM_PIPELINE",
		"findline_auth.subject_grants",
		"findline_auth.logical_indexes",
		"findline_auth.tenants",
		"s.subject_id = $3",
		"li.logical_index_id = $2",
		"li.tenant_id = $1",
	}
	for _, clause := range requiredIngestAccess {
		if !strings.Contains(ingestAccessSQL, clause) {
			t.Errorf("ingest_access.sql missing required clause %q", clause)
		}
	}
}

func TestNewLazy_PoolConfiguration(t *testing.T) {
	t.Parallel()

	const (
		wantDialTimeout      = 3 * time.Second
		wantStatementTimeout = 500 * time.Millisecond
		wantMaxConns         = int32(15)
		wantMinConns         = int32(2)
	)

	store, err := NewLazy(config.Postgres{
		DSN:              testDSNValid,
		MaxConns:         wantMaxConns,
		MinConns:         wantMinConns,
		DialTimeout:      wantDialTimeout,
		StatementTimeout: wantStatementTimeout,
		MaxConnLifetime:  time.Hour,
		MaxConnIdleTime:  30 * time.Minute,
	})
	if err != nil {
		t.Fatalf("NewLazy failed: %v", err)
	}

	cfg := store.poolCfg
	if cfg == nil {
		t.Fatal("expected non-nil poolCfg")
	}
	if cfg.ConnConfig.ConnectTimeout != wantDialTimeout {
		t.Errorf("ConnectTimeout = %v, want %v", cfg.ConnConfig.ConnectTimeout, wantDialTimeout)
	}
	if cfg.PingTimeout != defaultPingTimeout {
		t.Errorf("PingTimeout = %v, want %v", cfg.PingTimeout, defaultPingTimeout)
	}
	if cfg.MaxConnLifetimeJitter != defaultConnLifetimeJitter {
		t.Errorf("MaxConnLifetimeJitter = %v, want %v", cfg.MaxConnLifetimeJitter, defaultConnLifetimeJitter)
	}
	if got := cfg.ConnConfig.RuntimeParams[pgParamStatementTimeout]; got != "500ms" {
		t.Errorf("RuntimeParams[%q] = %q, want %q", pgParamStatementTimeout, got, "500ms")
	}
	if cfg.AfterConnect != nil {
		t.Errorf("expected nil AfterConnect hook (statement_timeout is set via StartupMessage RuntimeParams)")
	}

	shortStore, err := NewLazy(config.Postgres{
		DSN:              testDSNValid,
		StatementTimeout: shortTestTimeout,
	})
	if err != nil {
		t.Fatalf("NewLazy (short timeout) failed: %v", err)
	}
	if wantShortPing := shortTestTimeout / pingTimeoutDivisor; shortStore.poolCfg.PingTimeout != wantShortPing {
		t.Errorf("short PingTimeout = %v, want %v", shortStore.poolCfg.PingTimeout, wantShortPing)
	}

	if _, badErr := NewLazy(config.Postgres{DSN: testDSNInvalid}); badErr == nil {
		t.Fatal("expected error on invalid DSN, got nil")
	}
}

func TestGetActiveGrants(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		wantErr    error
		setupMock  func(fp *fakePool, subjectID string)
		name       string
		subjectID  string
		wantCode   string
		wantGrants []ActiveGrant
		timeout    time.Duration
		nilPool    bool
	}{
		{
			name:      "subject with multiple active grants",
			subjectID: testSubjectA,
			setupMock: func(fp *fakePool, subjectID string) {
				rows := newFakeRows(colLogicalIndexID, colTenantID).
					addRow(testIndexA, testTenantA).
					addRow(testIndexB, testTenantA)
				fp.expectQuery(activeGrantsSQL).
					withArgs(subjectID).
					willReturnRows(rows)
			},
			wantGrants: []ActiveGrant{
				{LogicalIndexID: testIndexA, TenantID: testTenantA},
				{LogicalIndexID: testIndexB, TenantID: testTenantA},
			},
		},
		{
			name:      "subject with zero grants returns non-nil empty slice",
			subjectID: testSubjectEmpty,
			setupMock: func(fp *fakePool, subjectID string) {
				emptyRows := newFakeRows(colLogicalIndexID, colTenantID)
				fp.expectQuery(activeGrantsSQL).
					withArgs(subjectID).
					willReturnRows(emptyRows)
			},
			wantGrants: []ActiveGrant{},
		},
		{
			name:      "empty string subject returns ErrMissingSubject",
			subjectID: "",
			wantErr:   domain.ErrMissingSubject,
		},
		{
			name:      "whitespace only subject returns ErrMissingSubject",
			subjectID: "   \t\n  ",
			wantErr:   domain.ErrMissingSubject,
		},
		{
			name:      "nil pool fails closed with ErrAuthLookupFailed",
			subjectID: testSubjectA,
			nilPool:   true,
			wantErr:   domain.ErrAuthLookupFailed,
		},
		{
			name:      "connection timeout fails closed with ErrAuthLookupFailed",
			subjectID: testSubjectA,
			setupMock: func(fp *fakePool, subjectID string) {
				fp.expectQuery(activeGrantsSQL).
					withArgs(subjectID).
					willReturnError(errors.New("connection timeout"))
			},
			wantErr: domain.ErrAuthLookupFailed,
		},
		{
			name:      "real context deadline cancellation fails closed",
			subjectID: testSubjectA,
			timeout:   deadlineTestTimeout,
			setupMock: func(fp *fakePool, subjectID string) {
				fp.expectQuery(activeGrantsSQL).
					withArgs(subjectID).
					withDelay(deadlineTestDelay).
					willReturnRows(newFakeRows(colLogicalIndexID, colTenantID))
			},
			wantErr: domain.ErrAuthLookupFailed,
		},
		{
			name:      "statement timeout PgError 57014",
			subjectID: testSubjectA,
			setupMock: func(fp *fakePool, subjectID string) {
				fp.expectQuery(activeGrantsSQL).
					withArgs(subjectID).
					willReturnError(new(pgconn.PgError{
						Code:    pgCodeQueryCanceled,
						Message: "canceling statement due to statement timeout",
					}))
			},
			wantErr:  domain.ErrAuthLookupFailed,
			wantCode: pgCodeQueryCanceled,
		},
		{
			name:      "admin shutdown PgError 57P01",
			subjectID: testSubjectA,
			setupMock: func(fp *fakePool, subjectID string) {
				fp.expectQuery(activeGrantsSQL).
					withArgs(subjectID).
					willReturnError(new(pgconn.PgError{
						Code:    pgCodeAdminShutdown,
						Message: "terminating connection due to administrator command",
					}))
			},
			wantErr:  domain.ErrAuthLookupFailed,
			wantCode: pgCodeAdminShutdown,
		},
		{
			name:      "scan error fails closed with ErrAuthLookupFailed",
			subjectID: testSubjectA,
			setupMock: func(fp *fakePool, subjectID string) {
				rows := newFakeRows(colLogicalIndexID, colTenantID).
					addRow(nil, testTenantA)
				fp.expectQuery(activeGrantsSQL).
					withArgs(subjectID).
					willReturnRows(rows)
			},
			wantErr: domain.ErrAuthLookupFailed,
		},
		{
			name:      "rows iteration error fails closed with ErrAuthLookupFailed",
			subjectID: testSubjectA,
			setupMock: func(fp *fakePool, subjectID string) {
				rows := newFakeRows(colLogicalIndexID, colTenantID).
					addRow(testIndexA, testTenantA).
					withCloseError(errors.New("stream interrupted"))
				fp.expectQuery(activeGrantsSQL).
					withArgs(subjectID).
					willReturnRows(rows)
			},
			wantErr: domain.ErrAuthLookupFailed,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var store *Store
			if tc.nilPool {
				store = new(Store{pool: nil})
			} else {
				timeout := tc.timeout
				if timeout <= 0 {
					timeout = defaultTestTimeout
				}
				fp := newFakePool(t)
				store = newWithPool(fp, timeout)
				if tc.setupMock != nil {
					tc.setupMock(fp, tc.subjectID)
				}
			}

			grants, err := store.GetActiveGrants(t.Context(), tc.subjectID)
			if tc.wantErr != nil {
				assertPgError(t, err, tc.wantErr, tc.wantCode)
				if grants != nil {
					t.Fatalf("expected nil grants on error, got: %v", grants)
				}
				return
			}

			if err != nil {
				t.Fatalf("expected nil error, got: %v", err)
			}
			if grants == nil {
				t.Fatalf("expected non-nil grants slice, got nil")
			}
			if !slices.Equal(grants, tc.wantGrants) {
				t.Fatalf("grants = %+v, want %+v", grants, tc.wantGrants)
			}
		})
	}
}

func TestPing(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		wantErr   error
		setupMock func(fp *fakePool)
		name      string
		wantCode  string
		timeout   time.Duration
		nilPool   bool
	}{
		{
			name: "ping success",
			setupMock: func(fp *fakePool) {
				fp.expectPing()
			},
		},
		{
			name: "ping failure wraps ErrAuthLookupFailed",
			setupMock: func(fp *fakePool) {
				fp.expectPing().willReturnError(errors.New("connection refused"))
			},
			wantErr: domain.ErrAuthLookupFailed,
		},
		{
			name:    "real ping deadline cancellation wraps ErrAuthLookupFailed",
			timeout: deadlineTestTimeout,
			setupMock: func(fp *fakePool) {
				fp.expectPing().withDelay(deadlineTestDelay)
			},
			wantErr: domain.ErrAuthLookupFailed,
		},
		{
			name: "ping failure with PgError",
			setupMock: func(fp *fakePool) {
				fp.expectPing().willReturnError(new(pgconn.PgError{
					Code:    pgCodeConnFailure,
					Message: "connection failure",
				}))
			},
			wantErr:  domain.ErrAuthLookupFailed,
			wantCode: pgCodeConnFailure,
		},
		{
			name:    "nil pool ping returns error",
			nilPool: true,
			wantErr: domain.ErrAuthLookupFailed,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var store *Store
			if tc.nilPool {
				store = new(Store{pool: nil})
			} else {
				timeout := tc.timeout
				if timeout <= 0 {
					timeout = defaultTestTimeout
				}
				fp := newFakePool(t)
				store = newWithPool(fp, timeout)
				tc.setupMock(fp)
			}

			err := store.Ping(t.Context())
			if tc.wantErr != nil {
				assertPgError(t, err, tc.wantErr, tc.wantCode)
				return
			}
			if err != nil {
				t.Fatalf("expected nil error on ping, got: %v", err)
			}
		})
	}
}

func TestPing_RequireMigration(t *testing.T) {
	t.Parallel()

	migBytes, err := os.ReadFile(filepath.Join("..", "..", "..", "migrations", "000001_init_auth_schema.up.sql"))
	if err != nil {
		t.Fatalf("read embedded migration file: %v", err)
	}
	migSQL := string(migBytes)

	t.Run("serializes concurrent pings and migrates exactly once", func(t *testing.T) {
		t.Parallel()
		store, fp := newMockStore(t)
		store.SetRequireMigration(true)

		fp.pingHandler = func(context.Context) error { return nil }
		expectMigrationPreamble(fp)
		expectMigrationFile(fp, "000001_init_auth_schema.up.sql", migSQL)
		fp.expectCommit()

		ctx, cancel := context.WithTimeout(t.Context(), defaultTestTimeout)
		defer cancel()

		errCh := make(chan error, concurrentTestGoroutines)
		for range concurrentTestGoroutines {
			go func() {
				errCh <- store.Ping(ctx)
			}()
		}
		for range concurrentTestGoroutines {
			if pingErr := <-errCh; pingErr != nil {
				t.Errorf("concurrent Ping() unexpected error: %v", pingErr)
			}
		}

		if pingErr := store.Ping(t.Context()); pingErr != nil {
			t.Fatalf("subsequent Ping() unexpected error: %v", pingErr)
		}
	})

	t.Run("failed migration prevents reporting healthy and allows retry", func(t *testing.T) {
		t.Parallel()
		store, fp := newMockStore(t)
		store.SetRequireMigration(true)

		fp.expectPing()
		fp.expectBegin().willReturnError(errors.New("lock timeout"))

		if pingErr := store.Ping(t.Context()); !errors.Is(pingErr, domain.ErrAuthLookupFailed) {
			t.Fatalf("expected ErrAuthLookupFailed when migration fails, got: %v", pingErr)
		}
		if store.migrated.Load() {
			t.Fatal("expected migrated flag to remain false after failure")
		}

		fp.expectPing()
		expectMigrationPreamble(fp, "000001_init_auth_schema.up.sql")
		fp.expectCommit()

		if pingErr := store.Ping(t.Context()); pingErr != nil {
			t.Fatalf("retry Ping() unexpected error: %v", pingErr)
		}
		if !store.migrated.Load() {
			t.Fatal("expected migrated flag to be true after recovery")
		}
	})
}

func TestClose(t *testing.T) {
	t.Parallel()

	t.Run("valid pool closed cleanly and rejects subsequent pool calls", func(t *testing.T) {
		t.Parallel()
		store, fp := newMockStore(t)
		fp.expectClose()
		store.Close()
		store.mu.RLock()
		poolIsNil := store.pool == nil
		store.mu.RUnlock()
		if !poolIsNil {
			t.Fatalf("expected store.pool to be nil after Close()")
		}
		if err := fp.Ping(t.Context()); !errors.Is(err, pgconn.ErrConnClosed) {
			t.Fatalf("expected pgconn.ErrConnClosed on closed fakePool, got: %v", err)
		}
	})

	t.Run("nil pool close does not panic", func(t *testing.T) {
		t.Parallel()
		store := new(Store{pool: nil})
		store.Close()
	})
}

func TestMigrateFS(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		fsys            fs.FS
		wantErrSentinel error
		setupMock       func(fp *fakePool)
		name            string
		dir             string
		wantErrContains string
		nilPool         bool
		useMigrateDir   bool
		wantErr         bool
	}{
		{
			name: "executes unapplied migrations in alphabetical order and skips applied",
			fsys: fstest.MapFS{
				testMigration1Up:   {Data: []byte(testDDLCreateT1)},
				testMigration2Up:   {Data: []byte(testDDLCreateT2)},
				testMigration1Down: {Data: []byte(testDDLDropT1)},
			},
			dir: migrationRootDir,
			setupMock: func(fp *fakePool) {
				expectMigrationPreamble(fp, testMigration1Up)
				expectMigrationFile(fp, testMigration2Up, testDDLCreateT2)
				fp.expectCommit()
			},
		},
		{
			name: "migration execution error rolls back and returns error",
			fsys: fstest.MapFS{
				testMigration1Up: {Data: []byte(testDDLInvalid)},
			},
			dir: migrationRootDir,
			setupMock: func(fp *fakePool) {
				expectMigrationPreamble(fp)
				fp.expectExec(testDDLInvalid).willReturnError(errors.New("syntax error at or near INVALID"))
			},
			wantErr: true,
		},
		{
			name: "migration execution error with PgError",
			fsys: fstest.MapFS{
				testMigration1Up: {Data: []byte(testDDLInvalid)},
			},
			dir: migrationRootDir,
			setupMock: func(fp *fakePool) {
				expectMigrationPreamble(fp)
				fp.expectExec(testDDLInvalid).willReturnError(new(pgconn.PgError{
					Code:    pgCodeSyntaxError,
					Message: "syntax error at or near INVALID",
				}))
			},
			wantErr:         true,
			wantErrContains: pgCodeSyntaxError,
		},
		{
			name: "migration commit error returns error",
			fsys: fstest.MapFS{
				testMigration1Up: {Data: []byte(testDDLCreateT1)},
			},
			dir: migrationRootDir,
			setupMock: func(fp *fakePool) {
				expectMigrationPreamble(fp)
				expectMigrationFile(fp, testMigration1Up, testDDLCreateT1)
				fp.expectCommit().willReturnError(errors.New("commit failed"))
			},
			wantErr:         true,
			wantErrContains: "commit",
		},
		{
			name:    "non-existent directory returns error",
			fsys:    fstest.MapFS{},
			dir:     "tok_missing/path",
			wantErr: true,
		},
		{
			name:    "empty directory returns error",
			fsys:    fstest.MapFS{},
			dir:     migrationRootDir,
			wantErr: true,
		},
		{
			name:            "nil pool migration returns ErrInternal",
			dir:             "tok_dummy_dir",
			nilPool:         true,
			useMigrateDir:   true,
			wantErr:         true,
			wantErrSentinel: domain.ErrInternal,
		},
		{
			name: "direct typed-nil PgError does not panic",
			fsys: fstest.MapFS{
				testMigration1Up: {Data: []byte(testDDLCreateT1)},
			},
			dir: migrationRootDir,
			setupMock: func(fp *fakePool) {
				expectMigrationPreamble(fp)
				fp.expectExec(testDDLCreateT1).willReturnError((*pgconn.PgError)(nil))
			},
			wantErr:         true,
			wantErrContains: testMigration1Up,
		},
		{
			name: "wrapped typed-nil PgError does not panic",
			fsys: fstest.MapFS{
				testMigration1Up: {Data: []byte(testDDLCreateT1)},
			},
			dir: migrationRootDir,
			setupMock: func(fp *fakePool) {
				expectMigrationPreamble(fp)
				fp.expectExec(testDDLCreateT1).willReturnError(fmt.Errorf("wrap: %w", (*pgconn.PgError)(nil)))
			},
			wantErr:         true,
			wantErrContains: testMigration1Up,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var store *Store
			if tc.nilPool {
				store = new(Store{pool: nil})
			} else {
				var fp *fakePool
				store, fp = newMockStore(t)
				if tc.setupMock != nil {
					tc.setupMock(fp)
				}
			}

			var err error
			if tc.useMigrateDir {
				err = migrateDir(t.Context(), store, tc.dir)
			} else {
				err = store.migrateFS(t.Context(), tc.fsys, tc.dir)
			}

			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if tc.wantErrSentinel != nil && !errors.Is(err, tc.wantErrSentinel) {
					t.Fatalf("expected %v, got: %v", tc.wantErrSentinel, err)
				}
				if tc.wantErrContains != "" && !strings.Contains(err.Error(), tc.wantErrContains) {
					t.Errorf("expected error containing %q, got: %v", tc.wantErrContains, err)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestMigrate_OpenRootDirectoryAndSymlinkContainment(t *testing.T) {
	t.Parallel()

	t.Run("executes migration files from real directory via os.OpenRoot", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, testMigration1Up), []byte(testDDLCreateT1), 0o600); err != nil {
			t.Fatalf("write migration: %v", err)
		}

		store, fp := newMockStore(t)
		expectMigrationPreamble(fp)
		expectMigrationFile(fp, testMigration1Up, testDDLCreateT1)
		fp.expectCommit()

		if err := migrateDir(t.Context(), store, dir); err != nil {
			t.Fatalf("migrateDir failed: %v", err)
		}
	})

	t.Run("rejects symlink escaping migrations directory", func(t *testing.T) {
		t.Parallel()
		outsideDir := t.TempDir()
		outsideFile := filepath.Join(outsideDir, "tok_outside.sql")
		if err := os.WriteFile(outsideFile, []byte(testDDLCreateT1), 0o600); err != nil {
			t.Fatalf("write outside file: %v", err)
		}
		migDir := t.TempDir()
		if err := os.Symlink(outsideFile, filepath.Join(migDir, testMigration1Up)); err != nil {
			t.Fatalf("create symlink: %v", err)
		}

		store, fp := newMockStore(t)
		expectMigrationPreamble(fp)
		if err := migrateDir(t.Context(), store, migDir); err == nil {
			t.Fatal("expected symlink escape error from os.OpenRoot, got nil")
		}
	})
}

func TestValidateIngestAccess(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		wantErr        error
		setupMock      func(fp *fakePool, tenantID, logicalIndexID, subjectID string)
		name           string
		subjectID      string
		tenantID       string
		logicalIndexID string
		wantCode       string
		timeout        time.Duration
		nilPool        bool
	}{
		{
			name:           "authorized subject and active matching index returns nil",
			subjectID:      testSubjectA,
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				rows := newFakeRows(colSubjectAuthorized, colIndexValid).addRow(true, true)
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnRows(rows)
			},
		},
		{
			name:           "empty subject returns ErrForbidden without querying DB",
			subjectID:      "",
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			wantErr:        domain.ErrForbidden,
		},
		{
			name:           "whitespace subject returns ErrForbidden without querying DB",
			subjectID:      "  \t ",
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			wantErr:        domain.ErrForbidden,
		},
		{
			name:           "unauthorized subject returns ErrForbidden even when index is invalid (no oracle)",
			subjectID:      testSubjectEmpty,
			tenantID:       testTenantA,
			logicalIndexID: testIndexUnknown,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				rows := newFakeRows(colSubjectAuthorized, colIndexValid).addRow(false, false)
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnRows(rows)
			},
			wantErr: domain.ErrForbidden,
		},
		{
			name:           "unauthorized subject returns ErrForbidden when index is valid",
			subjectID:      testSubjectEmpty,
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				rows := newFakeRows(colSubjectAuthorized, colIndexValid).addRow(false, true)
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnRows(rows)
			},
			wantErr: domain.ErrForbidden,
		},
		{
			name:           "authorized subject with invalid or mismatched index returns ErrIndexMismatch",
			subjectID:      testSubjectA,
			tenantID:       testTenantA,
			logicalIndexID: testIndexUnknown,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				rows := newFakeRows(colSubjectAuthorized, colIndexValid).addRow(true, false)
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnRows(rows)
			},
			wantErr: domain.ErrIndexMismatch,
		},
		{
			name:           "authorized subject with blank tenant returns ErrIndexMismatch",
			subjectID:      testSubjectA,
			tenantID:       "",
			logicalIndexID: testIndexA,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				rows := newFakeRows(colSubjectAuthorized, colIndexValid).addRow(true, false)
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnRows(rows)
			},
			wantErr: domain.ErrIndexMismatch,
		},
		{
			name:           "nil pool returns ErrStorageUnavailable",
			subjectID:      testSubjectA,
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			nilPool:        true,
			wantErr:        domain.ErrStorageUnavailable,
		},
		{
			name:           "database connection failure returns ErrStorageUnavailable",
			subjectID:      testSubjectA,
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnError(errors.New("db connection failure"))
			},
			wantErr: domain.ErrStorageUnavailable,
		},
		{
			name:           "real context deadline cancellation returns ErrStorageUnavailable",
			subjectID:      testSubjectA,
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			timeout:        deadlineTestTimeout,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					withDelay(deadlineTestDelay).
					willReturnRows(newFakeRows(colSubjectAuthorized, colIndexValid).addRow(true, true))
			},
			wantErr: domain.ErrStorageUnavailable,
		},
		{
			name:           "statement timeout 57014 returns ErrStorageUnavailable",
			subjectID:      testSubjectA,
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnError(new(pgconn.PgError{
						Code:    pgCodeQueryCanceled,
						Message: "canceling statement due to statement timeout",
					}))
			},
			wantErr:  domain.ErrStorageUnavailable,
			wantCode: pgCodeQueryCanceled,
		},
		{
			name:           "rows pg error 57P01 returns ErrStorageUnavailable",
			subjectID:      testSubjectA,
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				rows := newFakeRows(colSubjectAuthorized, colIndexValid).
					withRowError(0, new(pgconn.PgError{
						Code:    pgCodeAdminShutdown,
						Message: "admin shutdown",
					}))
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnRows(rows)
			},
			wantErr:  domain.ErrStorageUnavailable,
			wantCode: pgCodeAdminShutdown,
		},
		{
			name:           "post-close rows error fails closed",
			subjectID:      testSubjectA,
			tenantID:       testTenantA,
			logicalIndexID: testIndexA,
			setupMock: func(fp *fakePool, tenantID, logicalIndexID, subjectID string) {
				rows := newFakeRows(colSubjectAuthorized, colIndexValid).
					addRow(true, true).
					withCloseError(errors.New("protocol desync on close"))
				fp.expectQuery(ingestAccessSQL).
					withArgs(tenantID, logicalIndexID, subjectID).
					willReturnRows(rows)
			},
			wantErr: domain.ErrStorageUnavailable,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var store *Store
			if tc.nilPool {
				store = new(Store{pool: nil, statementTimeout: defaultTestTimeout})
			} else {
				timeout := tc.timeout
				if timeout <= 0 {
					timeout = defaultTestTimeout
				}
				fp := newFakePool(t)
				store = newWithPool(fp, timeout)
				if tc.setupMock != nil {
					tc.setupMock(fp, tc.tenantID, tc.logicalIndexID, tc.subjectID)
				}
			}

			err := store.ValidateIngestAccess(t.Context(), tc.subjectID, tc.tenantID, tc.logicalIndexID)
			if tc.wantErr != nil {
				assertPgError(t, err, tc.wantErr, tc.wantCode)
				return
			}
			if err != nil {
				t.Fatalf("expected nil error, got %v", err)
			}
		})
	}
}

func TestNewWithPool_DefaultTimeout(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		name               string
		input, wantTimeout time.Duration
	}{
		{
			name:        "zero timeout defaults to 500ms",
			input:       0,
			wantTimeout: defaultTestTimeout,
		},
		{
			name:        "negative timeout defaults to 500ms",
			input:       -10 * time.Millisecond,
			wantTimeout: defaultTestTimeout,
		},
		{
			name:        "explicit positive timeout preserved",
			input:       customTestTimeout,
			wantTimeout: customTestTimeout,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fp := newFakePool(t)
			store := newWithPool(fp, tc.input)
			if store.statementTimeout != tc.wantTimeout {
				t.Errorf("expected %v statementTimeout, got %v", tc.wantTimeout, store.statementTimeout)
			}
		})
	}
}

func TestStore_ConcurrentConnectAndPing_DataRace(t *testing.T) {
	t.Parallel()

	fp := newFakePool(t)
	fp.expectPing().times(concurrentTestGoroutines)
	store := newWithPool(fp, shortTestTimeout)

	ctx, cancel := context.WithTimeout(t.Context(), defaultTestTimeout)
	defer cancel()

	errCh := make(chan error, concurrentTestGoroutines*2)
	for range concurrentTestGoroutines {
		go func() {
			errCh <- store.Ping(ctx)
		}()
		go func() {
			errCh <- store.Connect(ctx)
		}()
	}

	for range concurrentTestGoroutines * 2 {
		if err := <-errCh; err != nil {
			t.Errorf("unexpected error in concurrent op: %v", err)
		}
	}
}

func TestClassifyPgError_PreservesTypedPgErrorInUnwrapChain(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		baseErr error
		pgErr   *pgconn.PgError
		name    string
		wantSQL string
	}{
		{
			name:    "preserves 57014 statement_timeout in unwrap chain",
			baseErr: domain.ErrAuthLookupFailed,
			pgErr:   new(pgconn.PgError{Code: pgCodeQueryCanceled, Message: "canceling statement due to statement timeout"}),
			wantSQL: pgCodeQueryCanceled,
		},
		{
			name:    "preserves 57P01 admin_shutdown in unwrap chain",
			baseErr: domain.ErrStorageUnavailable,
			pgErr:   new(pgconn.PgError{Code: pgCodeAdminShutdown, Message: "terminating connection due to administrator command"}),
			wantSQL: pgCodeAdminShutdown,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			classified := classifyPgError(tc.baseErr, tc.pgErr)
			assertPgError(t, classified, tc.baseErr, tc.wantSQL)
		})
	}
}

func TestClassifyPgError_TypedNilErrors(t *testing.T) {
	t.Parallel()

	tests := [...]struct {
		baseErr, err error
		name         string
	}{
		{
			name:    "typed-nil Error preserves baseErr",
			baseErr: domain.ErrAuthLookupFailed,
			err:     (*domain.Error)(nil),
		},
		{
			name:    "wrapped typed-nil Error preserves baseErr",
			baseErr: domain.ErrStorageUnavailable,
			err:     fmt.Errorf("wrap: %w", (*domain.Error)(nil)),
		},
		{
			name:    "typed-nil PgError does not panic and preserves baseErr",
			baseErr: domain.ErrAuthLookupFailed,
			err:     (*pgconn.PgError)(nil),
		},
		{
			name:    "wrapped typed-nil PgError does not panic and preserves baseErr",
			baseErr: domain.ErrAuthLookupFailed,
			err:     fmt.Errorf("wrap: %w", (*pgconn.PgError)(nil)),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			classified := classifyPgError(tc.baseErr, tc.err)
			if classified == nil {
				t.Fatalf("classifyPgError returned nil, want error wrapping %v", tc.baseErr)
			}
			if domErr, ok := errors.AsType[*domain.Error](classified); !ok || domErr == nil {
				t.Fatalf("expected non-nil *domain.Error, got ok=%v domErr=%v", ok, domErr)
			}
			if !errors.Is(classified, tc.baseErr) {
				t.Errorf("errors.Is(classified, %v) = false, want true (got: %v)", tc.baseErr, classified)
			}
		})
	}
}

func TestStore_LazyReconnect_Healing(t *testing.T) {
	t.Parallel()

	store, err := NewLazy(config.Postgres{DSN: testDSNUnreachable})
	if err != nil {
		t.Fatalf("NewLazy failed: %v", err)
	}
	t.Cleanup(store.Close)

	ctx, cancel := context.WithTimeout(t.Context(), healingTestTimeout)
	defer cancel()

	pingErr := store.Ping(ctx)
	if pingErr == nil {
		t.Fatalf("expected ping error on unconnectable host, got nil")
	}
	if strings.Contains(pingErr.Error(), errPoolNotInitialized.Error()) {
		t.Errorf("expected pool to attempt lazy connection, but got: %v", pingErr)
	}
	store.mu.RLock()
	hasPool := store.pool != nil
	store.mu.RUnlock()
	if !hasPool {
		t.Errorf("expected pool to be created on lazy ping attempt")
	}
}
