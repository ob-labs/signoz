package ingest

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

// Compare the batch predicate against the existing single-Trace locking
// read. Use just the marker table, in an isolated test-only namespace.
func TestProjectionBatchMarkerCollation(t *testing.T) {
	for _, env := range []string{"SIGNOZ_TEST_OCEANBASE_DSN", "SIGNOZ_TEST_SEEKDB_DSN"} {
		t.Run(env, func(t *testing.T) {
			dsn := os.Getenv(env)
			if dsn == "" {
				t.Skip("set a dedicated real engine DSN")
			}
			for _, interpolate := range []bool{false, true} {
				t.Run(fmt.Sprintf("interpolate=%t", interpolate), func(t *testing.T) {
					cfg, err := mysql.ParseDSN(dsn)
					require.NoError(t, err)
					cfg.InterpolateParams = interpolate
					connector, err := mysql.NewConnector(cfg)
					require.NoError(t, err)
					db := sql.OpenDB(connector)
					defer db.Close()
					for _, binary := range []bool{true, false} {
						t.Run(fmt.Sprintf("binary=%t", binary), func(t *testing.T) {
							s := traceDeletionStore{prefix: fmt.Sprintf("pubmark_%x", time.Now().UnixNano())}
							table := s.table(markerDeletionTable)
							column := "VARBINARY(255)"
							if !binary {
								column = "VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci"
							}
							_, err := db.Exec("CREATE TABLE " + table + " (org_id VARBINARY(255) NOT NULL,space_id VARBINARY(255) NOT NULL,trace_id VARBINARY(32) NOT NULL,agent_id " + column + " NOT NULL,PRIMARY KEY(org_id,space_id,trace_id,agent_id))")
							require.NoError(t, err)
							t.Cleanup(func() {
								_, err := db.Exec("DROP TABLE " + table)
								require.NoError(t, err)
							})
							a, b := strings.Repeat("a", 32), strings.Repeat("b", 32)
							_, err = db.Exec("INSERT INTO "+table+" (org_id,space_id,trace_id,agent_id) VALUES (?,?,?,?),(?,?,?,?)", "org", "s", a, "Agent", "org", "s", b, "agent")
							require.NoError(t, err)
							tx, err := db.Begin()
							require.NoError(t, err)
							defer tx.Rollback()
							targets := []TraceProjectionTarget{{"s", "Agent", a}, {"s", "agent", a}, {"s", "other", a}, {"other", "Agent", a}, {"s", "agent", b}}
							marked, err := s.projectionMarkers(t.Context(), tx, "org", targets)
							require.NoError(t, err)
							require.Equal(t, []bool{true, !binary, false, false, true}, marked)
							for i, target := range targets {
								single, err := s.marked(t.Context(), tx, traceSourceKey{"org", target.SpaceID, target.TraceID}, target.AgentID)
								require.NoError(t, err)
								require.Equal(t, single, marked[i])
							}
							t.Logf("same markers as single locked reads: %v", marked)
						})
					}
				})
			}
		})
	}
}
