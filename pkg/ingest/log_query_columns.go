package ingest

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"github.com/SigNoz/signoz/pkg/errors"
)

// Dashboard and event queries parse only the normalized attributes. Storing
// them without the large raw event copy keeps both legacy and new rows fast.
const LogQueryAttributesColumn = "query_attributes_v1"

const LogQueryAttributesExpression = `JSON_REMOVE(attributes,'$."pilot.raw_event"')`

const logQueryAttributesStoredExpression = `JSON_REMOVE(` + "`attributes`" + `,'$.\"pilot.raw_event\"')`

func logQueryAttributesDefinition(ctx context.Context, db statisticsSchemaReader, prefix string) (bool, bool, error) {
	if !tablePrefixPattern.MatchString(prefix) {
		return false, false, errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid table prefix")
	}
	var kind, extra string
	var expression sql.NullString
	err := db.QueryRowContext(ctx, "SELECT COLUMN_TYPE,EXTRA,GENERATION_EXPRESSION FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND COLUMN_NAME=?", prefix+"_logs", LogQueryAttributesColumn).Scan(&kind, &extra, &expression)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, err
	}
	exact := expression.Valid && (SessionTokenGeneratedExpressionMatches(expression.String, LogQueryAttributesExpression) || SessionTokenGeneratedExpressionMatches(expression.String, logQueryAttributesStoredExpression))
	return strings.EqualFold(kind, "longtext") && strings.ToUpper(strings.Join(strings.Fields(extra), " ")) == "STORED GENERATED" && exact, true, nil
}

// One-time additive startup migration. A large table can take minutes to
// rewrite, so the session timeout covers the full backfill instead of failing
// halfway and leaving the compact column missing.
func InitializeLogQueryAttributes(ctx context.Context, db *sql.DB, prefix string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	ready, exists, err := logQueryAttributesDefinition(ctx, db, prefix)
	if err != nil || ready {
		return err
	}
	if exists {
		return errors.NewInternalf(errors.CodeInternal, "incompatible log query attributes column")
	}
	return withProjectionMigrationTimeout(ctx, db, 10*time.Minute, func(conn *sql.Conn) error {
		ready, exists, err := logQueryAttributesDefinition(ctx, conn, prefix)
		if err != nil || ready {
			return err
		}
		if exists {
			return errors.NewInternalf(errors.CodeInternal, "incompatible log query attributes column")
		}
		if _, err := conn.ExecContext(ctx, "ALTER TABLE "+tableName(prefix, "logs")+" ADD COLUMN "+LogQueryAttributesColumn+" LONGTEXT GENERATED ALWAYS AS ("+LogQueryAttributesExpression+") STORED"); err != nil {
			return err
		}
		ready, _, err = logQueryAttributesDefinition(ctx, conn, prefix)
		if err != nil {
			return err
		}
		if !ready {
			return errors.NewInternalf(errors.CodeInternal, "log query attributes column read-back failed")
		}
		return nil
	})
}
