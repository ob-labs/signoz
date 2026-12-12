package ingest

import (
	"context"
	"database/sql"

	"github.com/SigNoz/signoz/pkg/errors"
)

// InitializeTraceListPreparationSchema only creates new bounded-cache tables.
// It does not rebuild canonical projections or alter their maintenance fence.
func InitializeTraceListPreparationSchema(ctx context.Context, db *sql.DB, prefix string) error {
	if !tablePrefixPattern.MatchString(prefix) {
		return errors.NewInvalidInputf(errors.CodeInvalidInput, "invalid table prefix")
	}
	for _, query := range []string{
		"CREATE TABLE IF NOT EXISTS " + tableName(prefix, "trace_list_jobs") + ` (
 org_id VARCHAR(255) NOT NULL, space_id VARCHAR(255) NOT NULL, query_id CHAR(64) NOT NULL,
 projection_context CHAR(64) NOT NULL, request_json LONGTEXT NOT NULL,
 state VARCHAR(16) NOT NULL, reason VARCHAR(255) NOT NULL DEFAULT '', failure_code INT NOT NULL DEFAULT 0,
 maintenance_generation BIGINT NOT NULL, candidate_count INT NOT NULL DEFAULT 0,
 prepared_count INT NOT NULL DEFAULT 0, cache_bytes BIGINT NOT NULL DEFAULT 0,
 worker_id VARCHAR(255) NOT NULL DEFAULT '', lease_token CHAR(64) NOT NULL DEFAULT '',
 lease_until BIGINT NOT NULL DEFAULT 0, created_at BIGINT NOT NULL, expires_at BIGINT NOT NULL,
 PRIMARY KEY(org_id,space_id,query_id), KEY idx_prepared_work(org_id,space_id,projection_context,state,created_at)
 ) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,
		"CREATE TABLE IF NOT EXISTS " + tableName(prefix, "trace_list_rows") + ` (
 org_id VARCHAR(255) NOT NULL, space_id VARCHAR(255) NOT NULL, query_id CHAR(64) NOT NULL,
 trace_id VARCHAR(32) NOT NULL, source_revision BIGINT NOT NULL,
 prepared BOOLEAN NOT NULL DEFAULT FALSE, eligible BOOLEAN NOT NULL DEFAULT FALSE,
 matches_query BOOLEAN NOT NULL DEFAULT FALSE, sort_key VARBINARY(2048) NULL,
 row_json LONGTEXT NULL, facets_json LONGTEXT NULL, encoded_bytes BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(org_id,space_id,query_id,trace_id),
 KEY idx_prepared_page(org_id,space_id,query_id,matches_query,sort_key(512)),
 KEY idx_prepared_pending(org_id,space_id,query_id,prepared,trace_id)
 ) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin`,
	} {
		if _, err := db.ExecContext(ctx, query); err != nil {
			return errors.WrapInternalf(err, errors.CodeInternal, "ensure prepared list schema")
		}
	}
	return nil
}
