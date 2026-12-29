package aivision

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	cmock "github.com/SigNoz/clickhouse-go-mock"
	"github.com/SigNoz/signoz/pkg/telemetrystore"
	"github.com/stretchr/testify/require"
)

func TestIsolatedSpanGuard(t *testing.T) {
	p := nativeListParams{From: 1, To: 2, SpaceID: "space", User: "user", AgentProduct: "product", TraceID: "trace", SpanIDs: []string{"span"},
		Filters: []nativeFilter{{Field: "resource.attributes.aivision.agent.id", Op: "=", Value: "agent"}}}
	for _, tc := range []struct {
		name, route string
		resized     int
	}{
		{"missing or foreign", "", 0},
		{"direct", "direct", 0},
		{"over budget", "reject", 0},
		{"invalid marker", "unknown", 0},
		{"grew after first statement", "large", bodyTrialFieldLimit + 1},
		{"deleted after first statement", "large", -1},
		{"exact boundary needs body permit", "large", bodyTrialFieldLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			var queries int
			gate := &bodyAdmission{writing: func() bool { return true }}
			var active, lease bodyLease
			require.True(t, gate.try(&active))
			defer active.release()
			s := &oceanBaseStore{db: db, isolatedSQL: true, bodyReads: gate, cfg: config{TablePrefix: "test", MaxLimit: 10}, telemetryStore: nativeJSONTestStore{
				selectRows: func(q string, args []any) telemetrystore.Rows {
					queries++
					require.Contains(t, q, "OCTET_LENGTH(attributes)>? OR OCTET_LENGTH(payload)>? OR "+nativeSpanSourceBytesSQL()+">?")
					require.Contains(t, q, nativeSpanRevision)
					require.Contains(t, q, "CASE WHEN body_route='direct' THEN CASE WHEN scoped_span.status_code = 0")
					require.Contains(t, q, "evidence.org_id = scoped_span.org_id")
					require.Contains(t, q, "FROM (SELECT org_id,trace_id,")
					require.Contains(t, q, "timestamp >= ? AND timestamp < ?")
					require.Contains(t, q, "BINARY org_id=BINARY ? AND BINARY space_id=BINARY ? AND BINARY trace_id=BINARY ? AND BINARY span_id=BINARY ?")
					for _, field := range []string{"status_message", "resource_attributes", "attributes", "events", "links", "payload"} {
						require.Contains(t, q, "CASE WHEN body_route='direct' THEN "+field+" END AS "+field)
					}
					require.Equal(t, []any{bodyTrialFieldLimit, bodyTrialFieldLimit, traceSpanSourceByteLimit, bodyTrialThreshold, bodyTrialThreshold,
						"org", int64(1000000), int64(2000000), "user", "space", "product", "trace", "span", "agent", "org", "space", "trace", "span"}, args)
					cols := []cmock.ColumnType{{Name: "body_route", Type: "String"}, {Name: "source_row_revision", Type: "String"}, {Name: "attributes", Type: "String"}}
					var values [][]any
					if tc.route != "" {
						values = [][]any{{tc.route, "9876543210000000001", `{"n":9007199254740993}`}}
					}
					return telemetrystore.AdaptClickHouseRows(telemetrystore.WrapRows(cmock.NewRows(cols, values)), nil)
				},
			}}
			if tc.route == "large" {
				mock.ExpectBegin()
				r := sqlmock.NewRows([]string{"attr_size", "payload_size", "source_size"})
				if tc.resized > 0 {
					r.AddRow(tc.resized, 2, tc.resized+10000)
				}
				mock.ExpectQuery("SELECT OCTET_LENGTH.*BINARY span_id=BINARY .*LIMIT 2").WithArgs("org", int64(1000000), int64(2000000), "user", "space", "product", "trace", "span", "agent", "org", "space", "trace", "span").WillReturnRows(r)
				mock.ExpectRollback()
			}
			out, e := s.readSpanBatch(t.Context(), "org", p, &lease)
			require.Equal(t, 1, queries)
			require.Nil(t, lease.gate)
			require.NoError(t, mock.ExpectationsWereMet())
			switch {
			case tc.route == "direct":
				require.NoError(t, e)
				require.Len(t, out.Spans, 1)
				require.NotContains(t, out.Spans[0], "body_route")
				require.Equal(t, "9876543210000000001", out.Spans[0]["source_row_revision"])
				require.Equal(t, map[string]any{"n": json.Number("9007199254740993")}, out.Spans[0]["attributes"])
			case tc.route == "reject" || tc.resized > bodyTrialFieldLimit:
				require.ErrorIs(t, e, errSpanBodyLimit)
				w := httptest.NewRecorder()
				(&handler{}).writeBackendError(w, e)
				require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
				require.Less(t, w.Body.Len(), 512)
			case tc.route == "unknown":
				require.ErrorContains(t, e, "unexpected Span body route")
			case tc.resized == bodyTrialFieldLimit:
				require.ErrorIs(t, e, errBodyReadBusy)
			default:
				require.NoError(t, e)
				require.NotNil(t, out.Spans)
				require.Empty(t, out.Spans)
			}
		})
	}
}
