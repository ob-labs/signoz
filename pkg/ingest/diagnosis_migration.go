package ingest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"
)

const sameSpanKey = "b.org_id=o.org_id AND b.space_id=o.space_id AND b.trace_id=o.trace_id AND b.span_id=o.span_id"
const migrationDDL = `CREATE TABLE IF NOT EXISTS %s (
 id TINYINT NOT NULL PRIMARY KEY, run_id CHAR(32) NOT NULL, installation_id CHAR(32) NOT NULL,
 plan CHAR(64) NOT NULL, stage VARCHAR(16) NOT NULL, managed BOOLEAN NOT NULL,
 completed BIGINT NOT NULL DEFAULT 0, updated_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
 ) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`

type migrationReport struct {
	managed       bool
	State         string           `json:"state"`
	ID            string           `json:"installation_id,omitempty"`
	Plan          string           `json:"plan,omitempty"`
	Run           string           `json:"run_id,omitempty"`
	Stage         string           `json:"stage,omitempty"`
	Code          string           `json:"code,omitempty"`
	Reason        string           `json:"reason,omitempty"`
	Completed     int64            `json:"completed,omitempty"`
	Blocked       int64            `json:"blocked"`
	RequiredBytes int64            `json:"required_bytes"`
	Counts        map[string]int64 `json:"counts,omitempty"`
}

type storageMigration struct {
	manifest  *json.Encoder
	lock      *sql.Conn
	db        *sql.DB
	prefix    string
	managed   bool
	run, plan string
	// Unit and integration tests can stop at each persistent boundary.
	checkpoint func(string) error
}

func (m *storageMigration) table(suffix string) string { return tableName(m.prefix, suffix) }
func (m *storageMigration) journal() string            { return m.table("diagnosis_migration") }
func (m *storageMigration) control() string            { return m.table("diagnosis_storage") }
func (m *storageMigration) stop(stage string) error {
	if m.checkpoint != nil {
		return m.checkpoint(stage)
	}
	return nil
}

// RunDiagnosisMigration is an offline entry point. Never start server workers,
// telemetry or schema initialization to inspect an old installation.
func RunDiagnosisMigration(ctx context.Context, args []string, out io.Writer) int {
	flags := flag.NewFlagSet("migrate diagnosis-storage", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var m storageMigration
	flags.StringVar(&m.prefix, "prefix", defaultTablePrefix, "telemetry table prefix")
	flags.StringVar(&m.run, "run-id", "", "operator journal ID")
	flags.StringVar(&m.plan, "plan", "", "confirmed inventory digest")
	flags.BoolVar(&m.managed, "managed", false, "inspect the adjacent application schemas")
	path := flags.String("report", "", "new private file for the scan manifest")
	action := flags.String("action", "probe", "probe, scan, apply, resume, verify or rollback")
	dsn := os.Getenv("OCEANBASE_DSN")
	if dsn == "" {
		dsn = os.Getenv("SIGNOZ_TELEMETRYSTORE_OCEANBASE_DSN")
	}
	var report migrationReport
	err := flags.Parse(args)
	if err == nil && (flags.NArg() != 0 || dsn == "") {
		err = errors.New("missing migration configuration")
	}
	var file *os.File
	if err == nil && *path != "" {
		if *action != "scan" {
			err = errors.New("reports are only supported for scans")
		} else {
			file, err = os.OpenFile(*path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err == nil {
				m.manifest = json.NewEncoder(file)
			}
		}
		if err != nil {
			report.Reason = "scan reports require a new writable file"
		}
	}
	if err == nil {
		m.db, err = sql.Open("mysql", dsn)
		if err == nil {
			defer m.db.Close()
			m.db.SetMaxOpenConns(5)
			report, err = m.execute(ctx, *action)
		}
	}
	if file != nil {
		if err == nil {
			err = m.manifest.Encode(map[string]any{"summary": report})
		}
		if err = errors.Join(err, file.Close()); err != nil {
			_ = os.Remove(*path)
		}
	}
	if err != nil {
		// Driver errors can embed the credential, payload or full query.
		if report.State == "" {
			report.State = "inconsistent"
		}
		if report.Reason == "" {
			report.Reason = "diagnosis storage operation failed; check database connectivity, schema, permissions and capacity"
		}
		_ = json.NewEncoder(out).Encode(report)
		return 1
	}
	if json.NewEncoder(out).Encode(report) != nil {
		return 1
	}
	return 0
}

func (m *storageMigration) execute(ctx context.Context, action string) (migrationReport, error) {
	if !tablePrefixPattern.MatchString(m.prefix) {
		return migrationReport{}, errors.New("invalid prefix")
	}
	switch action {
	case "probe", "scan", "verify":
	case "apply", "resume", "rollback":
		if !installationIDPattern.MatchString(m.run) || (action != "rollback" && len(m.plan) != 64) {
			return migrationReport{}, errors.New("invalid run ID or plan")
		}
		// GET_LOCK is connection scoped and survives implicit commits around DDL.
		// A second operator cannot resume concurrently, even on another host.
		conn, err := m.db.Conn(ctx)
		if err != nil {
			return migrationReport{}, err
		}
		defer conn.Close()
		var acquired int
		lock := "diagnosis:" + m.prefix
		if err = conn.QueryRowContext(ctx, "SELECT GET_LOCK(?,0)", lock).Scan(&acquired); err != nil || acquired != 1 {
			code := "lock_unavailable"
			// A recent restart can leave the name unowned but unavailable.
			// This is diagnostic only. GET_LOCK must grant ownership.
			if err == nil && acquired == 0 {
				var free int
				if conn.QueryRowContext(ctx, "SELECT IS_FREE_LOCK(?)", lock).Scan(&free) == nil && free == 1 {
					code = "lock_unowned"
				}
			}
			return migrationReport{Code: code, Reason: "migration is already locked or advisory locking unavailable"}, errors.New("cannot acquire lock")
		}
		m.lock = conn
		defer func() {
			m.lock = nil
			unlock, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var released int
			if err := conn.QueryRowContext(unlock, "SELECT RELEASE_LOCK(?)", lock).Scan(&released); err != nil || released != 1 {
				// Never put a session with uncertain lock ownership back in the pool.
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}()
		if err = m.checkLock(ctx); err != nil {
			return migrationReport{Code: "lock_unavailable"}, err
		}
	default:
		return migrationReport{}, errors.New("unknown migration action")
	}
	r, err := m.probe(ctx)
	if err != nil || action == "probe" {
		return r, err
	}
	if action == "verify" {
		if r.State != "ready" || m.run != "" && r.Run != m.run {
			return r, errors.New("installation is not ready")
		}
		return r, m.verifyLocations(ctx, true)
	}
	if action == "rollback" {
		if r.Run != m.run || r.State == "inconsistent" {
			return r, errors.New("rollback target mismatch")
		}
		if r.Stage == "reverted" {
			return r, nil
		}
		if err := m.rollback(ctx, &r); err != nil {
			return r, err
		}
		return m.probe(ctx)
	}
	if r.State == "ready" {
		if action == "scan" && m.managed {
			err := m.checkRollback(ctx, &r)
			return r, err
		}
		if action != "scan" && (r.Run != m.run || r.Plan != m.plan) {
			return r, errors.New("unrelated completed run")
		}
		return r, nil
	}
	if action == "scan" && r.State != "legacy" {
		return r, nil
	}
	if r.State == "interrupted" {
		if action != "resume" || r.Run != m.run || r.Plan != m.plan || r.Stage == "reversing" || r.Stage == "reverting" {
			r.Reason = "resume the matching interrupted operation"
			return r, errors.New(r.Reason)
		}
	} else if r.State != "legacy" {
		return r, errors.New("migration requires a verified old installation")
	}
	v, err := m.inventory(ctx, r.Stage == "cleaning")
	if err != nil {
		return r, err
	}
	r.Counts, r.RequiredBytes, r.Blocked, r.Plan = v.counts, v.requiredBytes, v.blocked, v.plan
	if action == "scan" {
		return r, nil
	}
	if v.blocked != 0 || m.plan != v.plan {
		r.Reason = "inventory has changed or contains unresolved records"
		return r, errors.New(r.Reason)
	}
	if err = m.checkLock(ctx); err != nil {
		return r, err
	}
	if r.State == "legacy" {
		if err = m.reserve(ctx, &r); err != nil {
			return r, err
		}
	}
	if err = m.forward(ctx, &r, v); err != nil {
		return r, err
	}
	return m.probe(ctx)
}

func (m *storageMigration) exists(ctx context.Context, suffix string) (bool, error) {
	return schemaObjectExists(ctx, m.db, "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_TYPE='BASE TABLE' AND TABLE_NAME=?", m.prefix+"_"+suffix)
}

func (m *storageMigration) probe(ctx context.Context) (migrationReport, error) {
	r := migrationReport{State: "inconsistent"}
	journal, err := m.exists(ctx, "diagnosis_migration")
	if err != nil {
		return r, err
	}
	if journal {
		err = m.db.QueryRowContext(ctx, "SELECT run_id,installation_id,plan,stage,managed,completed FROM "+m.journal()+" WHERE id=1").Scan(&r.Run, &r.ID, &r.Plan, &r.Stage, &r.managed, &r.Completed)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return r, err
		}
		if err == nil && (!installationIDPattern.MatchString(r.Run) || !installationIDPattern.MatchString(r.ID) || len(r.Plan) != 64 || r.Stage == "" || r.Completed < 0) {
			r.Reason = "invalid migration journal"
			return r, nil
		}
		if r.Stage != "" && r.Stage != "done" && r.Stage != "reverted" {
			if m.plan != "" && r.managed != m.managed {
				r.Reason = "deployment profile mismatch"
				return r, nil
			}
			switch r.Stage {
			case "reserved":
				// The only stage that can precede creation of the control row.
			case "copying", "cleaning", "reversing", "reverting":
				var mode string
				if err := m.db.QueryRowContext(ctx, "SELECT storage_mode FROM "+m.control()+" WHERE id=1 AND ready=FALSE AND schema_version=? AND installation_id=?", diagnosisSchemaVersion, r.ID).Scan(&mode); err != nil {
					r.Reason = "lost migration fence or installation mismatch"
					return r, err
				}
				if mode != diagnosisLegacy && (mode != diagnosisSplit || r.Stage != "reversing" && r.Stage != "reverting") {
					r.Reason = "unexpected fenced storage mode"
					return r, nil
				}
				if r.Stage != "reverting" {
					if err := splitStorage(m.prefix).validate(ctx, m.db); err != nil {
						return r, err
					}
				}
			default:
				r.Reason = "unknown migration stage"
				return r, nil
			}
			r.State = "interrupted"
			return r, nil
		}
	}
	s := splitStorage(m.prefix)
	control, err := m.exists(ctx, "diagnosis_storage")
	if err != nil {
		return r, err
	}
	var mode string
	if control {
		var id string
		var version int
		var ready bool
		err = m.db.QueryRowContext(ctx, "SELECT storage_mode,schema_version,ready,installation_id FROM "+m.control()+" WHERE id=1").Scan(&mode, &version, &ready, &id)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return r, err
		}
		if !ready || version != diagnosisSchemaVersion || !installationIDPattern.MatchString(id) || r.ID != "" && id != r.ID {
			r.Reason = "incomplete or incompatible storage marker"
			return r, nil
		}
		r.ID = id
		if mode == diagnosisSplit {
			if journal && r.Stage != "done" {
				return r, nil
			}
			if err := s.validateLayout(ctx, m.db, r.Stage == ""); err != nil {
				return r, err
			}
			r.State = "ready"
			return r, nil
		}
		if mode != diagnosisLegacy || r.Stage == "done" {
			return r, nil
		}
	} else if r.Stage != "" {
		r.Reason = "storage marker missing"
		return r, nil
	}
	for _, name := range []string{"diagnosis_outputs", "diagnosis_mixed"} {
		exists, err := m.exists(ctx, name)
		if err != nil {
			return r, err
		}
		if exists {
			r.Reason = "unexpected result storage"
			return r, nil
		}
	}
	traces, err := m.exists(ctx, "traces")
	if err != nil {
		return r, err
	}
	if !traces {
		if control || journal || s.checkTables(ctx, m.db, true, false) != nil {
			r.Reason = "partial telemetry namespace"
			return r, nil
		}
		r.State = "fresh"
		return r, nil
	}
	// Only old installations with the complete, known withdrawal contract
	// qualify for unattended conversion. Never invent missing deletion state.
	for _, name := range []string{"logs", "metric_samples", "trace_media", "trace_media_quota", "trace_media_original", agentDeletionTable, writerDeletionTable, ownershipDeletionTable, commandDeletionTable, markerDeletionTable, evidenceDeletionTable, evidenceMediaDeletionTable} {
		ok, err := m.exists(ctx, name)
		if err != nil {
			return r, err
		}
		if !ok {
			r.Reason = "unsupported historical schema or incomplete backup"
			return r, nil
		}
	}
	var pk sql.NullString
	err = m.db.QueryRowContext(ctx, "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION) FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND CONSTRAINT_NAME='PRIMARY'", s.BusinessTable).Scan(&pk)
	if err != nil {
		return r, err
	}
	if pk.String != "org_id,space_id,trace_id,span_id" {
		r.Reason = "invalid historical physical key"
		return r, nil
	}
	r.State = "legacy"
	return r, nil
}

func (m *storageMigration) reserve(ctx context.Context, r *migrationReport) error {
	if r.ID == "" {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
			return err
		}
		r.ID = hex.EncodeToString(b[:])
	}
	if _, err := m.db.ExecContext(ctx, fmt.Sprintf(migrationDDL, m.journal())); err != nil {
		return err
	}
	if r.Stage == "reverted" {
		if _, err := m.db.ExecContext(ctx, "DELETE FROM "+m.journal()+" WHERE id=1 AND stage='reverted'"); err != nil {
			return err
		}
	}
	if _, err := m.db.ExecContext(ctx, "INSERT INTO "+m.journal()+" (id,run_id,installation_id,plan,stage,managed) VALUES (1,?,?,?,'reserved',?)", m.run, r.ID, m.plan, m.managed); err != nil {
		return err
	}
	r.State, r.Run, r.Stage = "interrupted", m.run, "reserved"
	return m.stop("reserved")
}

func (m *storageMigration) advance(ctx context.Context, r *migrationReport, stage string) error {
	result, err := m.db.ExecContext(ctx, "UPDATE "+m.journal()+" SET stage=?,completed=0 WHERE id=1 AND run_id=? AND installation_id=? AND stage=?", stage, m.run, r.ID, r.Stage)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.New("migration stage changed")
	}
	r.Stage, r.Completed = stage, 0
	return m.stop(stage)
}

func (m *storageMigration) prepare(ctx context.Context, r *migrationReport) error {
	if _, err := m.db.ExecContext(ctx, fmt.Sprintf(controlDDL, m.control())); err != nil {
		return err
	}
	_, err := m.db.ExecContext(ctx, "INSERT INTO "+m.control()+" (id,storage_mode,installation_id,schema_version,ready) VALUES (1,?,?,?,FALSE) ON DUPLICATE KEY UPDATE ready=IF(installation_id=? AND storage_mode=? AND schema_version=?,FALSE,ready)", diagnosisLegacy, r.ID, diagnosisSchemaVersion, r.ID, diagnosisLegacy, diagnosisSchemaVersion)
	if err != nil {
		return err
	}
	var id string
	if err = m.db.QueryRowContext(ctx, "SELECT installation_id FROM "+m.control()+" WHERE id=1 AND storage_mode='legacy' AND schema_version=1 AND ready=FALSE").Scan(&id); err != nil || id != r.ID {
		return errors.New("source storage changed")
	}
	if err = m.stop("fenced"); err != nil {
		return err
	}
	s := splitStorage(m.prefix)
	if err = s.ensureLocations(ctx, m.db); err != nil {
		return err
	}
	exists, err := m.exists(ctx, "diagnosis_outputs")
	if err != nil {
		return err
	}
	if !exists {
		if _, err = m.db.ExecContext(ctx, fmt.Sprintf(diagnosisTableDDL, diagnosisOutputsTable(m.prefix))); err != nil {
			return err
		}
	}
	if err = m.stop("schema"); err != nil {
		return err
	}
	if err = s.validate(ctx, m.db); err != nil {
		return err
	}
	return m.advance(ctx, r, "copying")
}

func (m *storageMigration) publish(ctx context.Context, r *migrationReport, mode, stage string, links []legacyEvidenceLink) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, "UPDATE "+m.control()+" SET ready=TRUE,storage_mode=? WHERE id=1 AND installation_id=? AND schema_version=? AND ready=FALSE", mode, r.ID, diagnosisSchemaVersion)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.New("storage fence lost")
	}
	result, err = tx.ExecContext(ctx, "UPDATE "+m.journal()+" SET stage=? WHERE id=1 AND run_id=? AND stage=?", stage, m.run, r.Stage)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil || n != 1 {
		return errors.New("journal changed")
	}
	// Keep the original inventory intact until cutover commits. A failed
	// publication can then resume with exactly the same confirmed plan.
	if len(links) > 0 {
		if err := m.removeDeletedLinks(ctx, tx, links); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// The advisory lock uses a dedicated session so implicit DDL commits cannot
// release it. Check that session again after long scans and between batches.
func (m *storageMigration) checkLock(ctx context.Context) error {
	var held int
	if m.lock == nil {
		return errors.New("migration requires exclusive ownership")
	}
	if err := m.lock.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?)=CONNECTION_ID()", "diagnosis:"+m.prefix).Scan(&held); err != nil || held != 1 {
		return errors.New("migration session lost")
	}
	return nil
}
