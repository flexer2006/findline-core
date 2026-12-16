package postgres

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/flexer2006/findline-core/internal/config"
	"github.com/flexer2006/findline-core/internal/domain"
	"github.com/flexer2006/findline-core/migrations"
)

const (
	defaultConnLifetimeJitter = 2 * time.Minute
	defaultPingTimeout        = 100 * time.Millisecond
	pingTimeoutDivisor        = 2
	minPingTimeout            = time.Millisecond

	pgParamStatementTimeout = "statement_timeout"
	statementTimeoutUnit    = "ms"
	decimalBase             = 10

	migrationUpSuffix          = ".up.sql"
	migrationRootDir           = "."
	migrationAdvisoryLockID    = int64(74839201)
	sqlAdvisoryXactLock        = "SELECT pg_advisory_xact_lock($1)"
	sqlCreateAuthSchema        = "CREATE SCHEMA IF NOT EXISTS findline_auth"
	sqlCreateSchemaMigrations  = "CREATE TABLE IF NOT EXISTS findline_auth.schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"
	sqlSelectAppliedMigrations = "SELECT version FROM findline_auth.schema_migrations"
	sqlInsertMigration         = "INSERT INTO findline_auth.schema_migrations (version) VALUES ($1) ON CONFLICT (version) DO NOTHING"
)

var (
	//go:embed sql/active_grants.sql
	activeGrantsSQL string

	//go:embed sql/ingest_access.sql
	ingestAccessSQL string

	errPoolNotInitialized = errors.New("postgres pool is not initialized")
	errPoolConfigNil      = errors.New("cannot connect: pool configuration is nil")
)

type ActiveGrant = domain.ActiveGrant

type pgPool interface {
	Ping(ctx context.Context) error
	Close()
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Begin(ctx context.Context) (pgx.Tx, error)
}

type Store struct {
	pool             pgPool
	poolCfg          *pgxpool.Config
	statementTimeout time.Duration
	mu               sync.RWMutex
	migrateMu        sync.Mutex
	requireMigration atomic.Bool
	migrated         atomic.Bool
}

func classifyPgError(baseErr, err error) error {
	if err == nil {
		return nil
	}
	if domErr, ok := errors.AsType[*domain.Error](err); ok && domErr != nil {
		return domErr
	}
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr != nil {
		domErr := domain.NewError(
			baseErr,
			fmt.Sprintf("postgres error (code %s): %s", pgErr.Code, pgErr.Message),
		)
		domErr.Err = fmt.Errorf("%w: %w", baseErr, pgErr)
		return domErr
	}
	domErr := domain.NewError(
		baseErr,
		fmt.Sprintf("database error: %v", err),
	)
	domErr.Err = fmt.Errorf("%w: %w", baseErr, err)
	return domErr
}

func scanActiveGrant(row pgx.CollectableRow) (ActiveGrant, error) {
	var grant ActiveGrant
	if err := row.Scan(&grant.LogicalIndexID, &grant.TenantID); err != nil {
		return ActiveGrant{}, err
	}
	return grant, nil
}

func scanIngestAccess(row pgx.CollectableRow) ([2]bool, error) {
	var res [2]bool
	if err := row.Scan(&res[0], &res[1]); err != nil {
		return [2]bool{}, err
	}
	return res, nil
}

func NewLazy(cfg config.Postgres) (*Store, error) {
	cfg = cfg.WithDefaults()
	poolCfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("invalid postgres dsn: %w", err)
	}

	poolCfg.MaxConns = cfg.MaxConns
	if cfg.MinConns >= 0 {
		poolCfg.MinConns = cfg.MinConns
	}
	poolCfg.MaxConnLifetime = cfg.MaxConnLifetime
	poolCfg.MaxConnIdleTime = cfg.MaxConnIdleTime
	poolCfg.MaxConnLifetimeJitter = defaultConnLifetimeJitter
	poolCfg.ConnConfig.ConnectTimeout = cfg.DialTimeout

	stmtTimeout := cfg.StatementTimeout
	poolCfg.PingTimeout = min(defaultPingTimeout, max(stmtTimeout/pingTimeoutDivisor, minPingTimeout))

	timeoutStr := strconv.FormatInt(stmtTimeout.Milliseconds(), decimalBase) + statementTimeoutUnit
	poolCfg.ConnConfig.RuntimeParams[pgParamStatementTimeout] = timeoutStr

	return new(Store{
		poolCfg:          poolCfg,
		statementTimeout: stmtTimeout,
	}), nil
}

func (s *Store) ensurePool(ctx context.Context) (pgPool, error) {
	s.mu.RLock()
	p := s.pool
	s.mu.RUnlock()
	if p != nil {
		return p, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pool != nil {
		return s.pool, nil
	}
	if s.poolCfg == nil {
		return nil, errPoolNotInitialized
	}
	pool, err := pgxpool.NewWithConfig(ctx, s.poolCfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create postgres connection pool: %w", err)
	}
	s.pool = pool
	return s.pool, nil
}

func (s *Store) Connect(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.pool != nil {
		return nil
	}
	if s.poolCfg == nil {
		return errPoolConfigNil
	}
	pool, err := pgxpool.NewWithConfig(ctx, s.poolCfg)
	if err != nil {
		return fmt.Errorf("failed to create postgres connection pool: %w", err)
	}
	s.pool = pool
	return nil
}

func (s *Store) SetRequireMigration(req bool) {
	s.requireMigration.Store(req)
}

func (s *Store) Ping(ctx context.Context) error {
	pool, err := s.ensurePool(ctx)
	if err != nil {
		return domain.NewError(domain.ErrAuthLookupFailed, err.Error())
	}

	pingCtx, cancel := context.WithTimeout(ctx, s.statementTimeout)
	defer cancel()

	if pingErr := pool.Ping(pingCtx); pingErr != nil {
		return classifyPgError(domain.ErrAuthLookupFailed, pingErr)
	}
	if s.requireMigration.Load() && !s.migrated.Load() {
		s.migrateMu.Lock()
		defer s.migrateMu.Unlock()
		if !s.migrated.Load() {
			if migErr := s.MigrateEmbedded(ctx); migErr != nil {
				return classifyPgError(domain.ErrAuthLookupFailed, migErr)
			}
		}
	}
	return nil
}

func (s *Store) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pool != nil {
		s.pool.Close()
		s.pool = nil
	}
}

func (s *Store) GetActiveGrants(ctx context.Context, subjectID string) ([]ActiveGrant, error) {
	if strings.TrimSpace(subjectID) == "" {
		return nil, domain.ErrMissingSubject
	}

	pool, err := s.ensurePool(ctx)
	if err != nil {
		return nil, domain.NewError(domain.ErrAuthLookupFailed, err.Error())
	}

	queryCtx, cancel := context.WithTimeout(ctx, s.statementTimeout)
	defer cancel()

	rows, err := pool.Query(queryCtx, activeGrantsSQL, subjectID)
	if err != nil {
		return nil, classifyPgError(domain.ErrAuthLookupFailed, err)
	}

	grants, err := pgx.CollectRows(rows, scanActiveGrant)
	if err != nil {
		return nil, classifyPgError(domain.ErrAuthLookupFailed, err)
	}

	return grants, nil
}

func (s *Store) ValidateIngestAccess(ctx context.Context, subjectID, tenantID, logicalIndexID string) error {
	if strings.TrimSpace(subjectID) == "" {
		return domain.ErrForbidden
	}

	pool, err := s.ensurePool(ctx)
	if err != nil {
		return domain.NewError(domain.ErrStorageUnavailable, err.Error())
	}

	queryCtx, cancel := context.WithTimeout(ctx, s.statementTimeout)
	defer cancel()

	rows, err := pool.Query(queryCtx, ingestAccessSQL, tenantID, logicalIndexID, subjectID)
	if err != nil {
		return classifyPgError(domain.ErrStorageUnavailable, err)
	}

	res, collectErr := pgx.CollectOneRow(rows, scanIngestAccess)
	if collectErr != nil {
		return classifyPgError(domain.ErrStorageUnavailable, collectErr)
	}
	if !res[0] {
		return domain.ErrForbidden
	}
	if strings.TrimSpace(tenantID) == "" || strings.TrimSpace(logicalIndexID) == "" || !res[1] {
		return domain.ErrIndexMismatch
	}
	return nil
}

func collectUpMigrations(fsys fs.FS, dir string) ([]string, error) {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read migrations directory %q: %w", dir, err)
	}
	var upFiles []string
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), migrationUpSuffix) {
			upFiles = append(upFiles, entry.Name())
		}
	}
	if len(upFiles) == 0 {
		return nil, fmt.Errorf("no %s migration files found in %q", migrationUpSuffix, dir)
	}
	slices.Sort(upFiles)
	return upFiles, nil
}

func formatMigrationExecError(action string, err error) error {
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr != nil {
		return fmt.Errorf("failed to %s: postgres error (code %s): %s", action, pgErr.Code, pgErr.Message)
	}
	return fmt.Errorf("failed to %s: %w", action, err)
}

func loadAppliedMigrations(ctx context.Context, tx pgx.Tx) (map[string]struct{}, error) {
	rows, err := tx.Query(ctx, sqlSelectAppliedMigrations)
	if err != nil {
		return nil, formatMigrationExecError("query schema_migrations", err)
	}
	versions, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, formatMigrationExecError("read schema_migrations", err)
	}
	applied := make(map[string]struct{}, len(versions))
	for _, v := range versions {
		applied[v] = struct{}{}
	}
	return applied, nil
}

func applyMigrationFile(ctx context.Context, tx pgx.Tx, fsys fs.FS, dir, fileName string) error {
	filePath := path.Join(dir, fileName)
	content, readErr := fs.ReadFile(fsys, filePath)
	if readErr != nil {
		return fmt.Errorf("failed to read migration file %q: %w", filePath, readErr)
	}
	if _, execErr := tx.Exec(ctx, string(content)); execErr != nil {
		return formatMigrationExecError(fmt.Sprintf("execute migration %q", fileName), execErr)
	}
	if _, insErr := tx.Exec(ctx, sqlInsertMigration, fileName); insErr != nil {
		return formatMigrationExecError(fmt.Sprintf("record migration %q", fileName), insErr)
	}
	return nil
}

func (s *Store) migrateFS(ctx context.Context, fsys fs.FS, dir string) (retErr error) {
	pool, err := s.ensurePool(ctx)
	if err != nil {
		return domain.NewError(domain.ErrInternal, err.Error())
	}

	upFiles, err := collectUpMigrations(fsys, dir)
	if err != nil {
		return err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return formatMigrationExecError("begin migration transaction", err)
	}
	defer func() {
		if rbErr := tx.Rollback(ctx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			retErr = errors.Join(retErr, fmt.Errorf("rollback migration transaction: %w", rbErr))
		}
	}()

	for _, stmt := range [...]struct {
		desc string
		sql  string
		args []any
	}{
		{desc: "acquire migration advisory lock", sql: sqlAdvisoryXactLock, args: []any{migrationAdvisoryLockID}},
		{desc: "create auth schema", sql: sqlCreateAuthSchema},
		{desc: "create schema_migrations table", sql: sqlCreateSchemaMigrations},
	} {
		if _, execErr := tx.Exec(ctx, stmt.sql, stmt.args...); execErr != nil {
			return formatMigrationExecError(stmt.desc, execErr)
		}
	}

	applied, err := loadAppliedMigrations(ctx, tx)
	if err != nil {
		return err
	}

	for _, fileName := range upFiles {
		if _, exists := applied[fileName]; exists {
			continue
		}
		if applyErr := applyMigrationFile(ctx, tx, fsys, dir, fileName); applyErr != nil {
			return applyErr
		}
	}

	if commitErr := tx.Commit(ctx); commitErr != nil {
		return formatMigrationExecError("commit migration transaction", commitErr)
	}
	return nil
}

func (s *Store) MigrateEmbedded(ctx context.Context) error {
	if err := s.migrateFS(ctx, migrations.UpFS, migrationRootDir); err != nil {
		return err
	}
	s.migrated.Store(true)
	return nil
}
