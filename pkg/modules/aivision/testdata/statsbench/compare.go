package aivision

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/SigNoz/signoz/pkg/types/authtypes"
	"github.com/go-sql-driver/mysql"
	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

type countedConnector struct{ driver.Connector }
type countedConn struct{ driver.Conn }

var statements, writes int

func (c countedConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, e := c.Connector.Connect(ctx)
	if e != nil {
		return nil, e
	}
	return countedConn{conn}, nil
}
func (c countedConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}
func (c countedConn) ExecContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Result, error) {
	statements++
	if strings.Contains(q, "_statistics`") {
		writes++
	}
	return c.Conn.(driver.ExecerContext).ExecContext(ctx, q, a)
}
func (c countedConn) QueryContext(ctx context.Context, q string, a []driver.NamedValue) (driver.Rows, error) {
	statements++
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, q, a)
}

var original bool
var stage time.Duration
var started time.Time

func stageStart() { started = time.Now() }
func stageStop()  { stage += time.Since(started) }
func TestCompareStatistics(t *testing.T) {
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	cfg, err := mysql.ParseDSN(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(cfg.DBName, "stats_ff7807_"))
	ctx := context.Background()
	connector, err := mysql.NewConnector(cfg)
	require.NoError(t, err)
	db := sql.OpenDB(countedConnector{connector})
	defer db.Close()
	db.SetMaxOpenConns(1)
	var tablesBefore int
	require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE()").Scan(&tablesBefore))
	require.Zero(t, tablesBefore, "use a new empty benchmark database")
	const org = "11111111-1111-4111-8111-111111111111"
	const prefix = "sb"
	require.NoError(t, ingest.AddToRouter(mux.NewRouter(), ingest.Config{DSN: dsn, TablePrefix: prefix, OrgID: org, InternalKey: "synthetic"}, slog.New(slog.NewTextHandler(io.Discard, nil))))
	require.NoError(t, ingest.InitializeTraceStatistics(ctx, db, prefix))
	var generation int64
	require.NoError(t, db.QueryRow("SELECT generation FROM sb_projection_maintenance WHERE enabled=TRUE AND id=1").Scan(&generation))
	s := &oceanBaseStore{db: db, cfg: config{TablePrefix: prefix}}
	publish := func(items []traceProjection) (any, error) { return s.publishTraceBatch(ctx, org, items) }
	if os.Getenv("STATS_BENCH_HTTP") == "1" {
		h := &handler{backend: s, cfg: config{Enabled: true, TablePrefix: prefix, QueryTimeout: 2 * time.Minute}, logger: slog.New(slog.DiscardHandler)}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ReadModel(w, r.WithContext(authtypes.NewContextWithClaims(r.Context(), authtypes.Claims{OrgID: org})))
		}))
		defer server.Close()
		client := server.Client()
		publish = func(items []traceProjection) (any, error) {
			payload, err := json.Marshal(map[string]any{"projections": items})
			if err != nil {
				return nil, err
			}
			res, err := client.Post(server.URL+"/api/v1/ai-vision/traces/read-model/batch-publish", "application/json", bytes.NewReader(payload))
			if err != nil {
				return nil, err
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil {
				return nil, err
			}
			if res.StatusCode != http.StatusOK {
				return nil, fmt.Errorf("HTTP %d: %s", res.StatusCode, body)
			}
			var result struct {
				Data struct {
					Receipts []struct {
						Published bool `json:"published"`
					} `json:"data"`
				} `json:"data"`
			}
			if err = json.Unmarshal(body, &result); err != nil {
				return nil, err
			}
			if len(result.Data.Receipts) != len(items) {
				return nil, fmt.Errorf("unexpected receipts: %s", body)
			}
			for _, row := range result.Data.Receipts {
				if !row.Published {
					return nil, fmt.Errorf("unpublished: %s", body)
				}
			}
			return body, nil
		}
	}
	exec := func(q string, args ...any) { _, e := db.Exec(q, args...); require.NoError(t, e) }
	tables := []string{"call_statistics", "trace_statistics", "trace_projections", "trace_sources"}
	for _, n := range []int{1, 10, 25, 50} {
		items := publicationItems(n)
		args := []any{}
		for i := range items {
			p := statisticsFixture()
			p.MaintenanceGeneration = generation
			p.Row = []byte(strings.ReplaceAll(string(p.Row), p.TraceID, items[i].TraceID))
			p.TraceID = items[i].TraceID
			p.UserID = "owner"
			p.AgentProduct = "product"
			items[i] = p
			args = append(args, org, p.SpaceID, p.TraceID)
		}
		exec("DELETE FROM sb_trace_sources")
		exec("INSERT INTO sb_trace_sources (org_id,space_id,trace_id,source_revision,user_id,agent_product,scope_valid,min_timestamp,max_timestamp) VALUES "+strings.TrimSuffix(strings.Repeat("(?,?,?,1,'owner','product',TRUE,0,0),", n), ","), args...)
		for round := -1; round < 5; round++ {
			var expected [2][]any
			for run := 0; run < 2; run++ {
				original = (round+run)%2 == 0
				for _, table := range tables[:3] {
					exec("DELETE FROM sb_" + table)
				}
				for phase := 0; phase < 2; phase++ {
					exec("UPDATE sb_trace_sources SET dirty=TRUE,source_revision=?", phase+1)
					for i := range items {
						p := &items[i]
						p.SourceRevision = int64(phase + 1)
						p.Row = []byte(strings.ReplaceAll(string(p.Row), fmt.Sprintf(`"id":"g%d"`, 1-phase), `"id":"g"`))
						p.Row = []byte(strings.ReplaceAll(string(p.Row), `"id":"g"`, fmt.Sprintf(`"id":"g%d"`, phase)))
					}
					stage = 0
					statements, writes = 0, 0
					start := time.Now()
					result, e := publish(items)
					elapsed := time.Since(start)
					q, w := statements, writes
					require.NoError(t, e)
					actual := []any{result}
					for j, table := range tables {
						order := " ORDER BY org_id,space_id,trace_id"
						want := n
						if j == 0 {
							order += ",observation_id"
							want *= 2
						}
						rows, e := db.Query("SELECT * FROM sb_" + table + order)
						require.NoError(t, e)
						cols, e := rows.Columns()
						require.NoError(t, e)
						count := 0
						for rows.Next() {
							row := make([]any, len(cols))
							dest := make([]any, len(cols))
							for k := range row {
								dest[k] = &row[k]
							}
							require.NoError(t, rows.Scan(dest...))
							actual = append(actual, row)
							count++
						}
						require.NoError(t, rows.Err())
						rows.Close()
						require.Equal(t, want, count)
					}
					if run == 0 {
						expected[phase] = actual
					} else {
						require.Equal(t, expected[phase], actual)
					}
					fmt.Printf("SAMPLE %d %d %d %t %.3f %.3f %d %d\n", n, phase, round, original, elapsed.Seconds()*1000, stage.Seconds()*1000, q, w)
				}
			}
		}
	}
}
