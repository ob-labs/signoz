package aivision

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestPartialStatisticsOptIn(t *testing.T) {
	h := handler{cfg: config{MaxQueryRange: time.Hour}}
	prefix := "/?from=100&to=200&space_id=space&agent_product=product&agent_uuid=agent&projection_context=" + strings.Repeat("a", 64)
	for _, tt := range []struct {
		suffix           string
		partial, invalid bool
	}{
		{"", false, false}, {"&allow_partial=false", false, false}, {"&allow_partial=true", true, false},
		{"&allow_partial=true&allow_partial=true", false, true}, {"&allow_partial=1", false, true}, {"&allow_partial=", false, true},
	} {
		t.Run(tt.suffix, func(t *testing.T) {
			p, _, _, e := h.statisticsParams(httptest.NewRequest("GET", prefix+"&bucket=hour&group_by=model"+tt.suffix, nil))
			require.Equal(t, tt.invalid, e != nil)
			require.Equal(t, tt.partial, p.AllowPartialStatistics)
			p, _, e = h.operationPageParams(httptest.NewRequest("GET", prefix+"&include_facts=true"+tt.suffix, nil))
			require.Equal(t, tt.invalid, e != nil)
			require.Equal(t, tt.partial, p.AllowPartialStatistics)
		})
	}
	_, _, e := h.traceWindowParams(httptest.NewRequest("GET", prefix+"&raw=true&allow_partial=true", nil))
	require.Error(t, e)
}

func TestPartialStatisticsRequiresEveryCurrentReceipt(t *testing.T) {
	for _, tc := range []string{"personal", "business", "wrong_stamp", "wrong_source_scope", "extra_span", "lost_span", "wrong_id", "stale", "strict", "keys_only", "empty", "conflict", "old_schema", "read_failure"} {
		t.Run(tc, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			s := oceanBaseStore{db: db, cfg: config{TablePrefix: "test"}}
			p := windowTestParams()
			p.AllowPartialStatistics = tc != "strict"
			p.OperationFacts = tc != "keys_only"
			selected := int64(1)
			if tc == "empty" {
				selected = 0
			}
			expectOperationReadGate(mock, 1, selected, 7)
			stamp := strings.Replace(foreignStamp, "foreign", "agent", 1)
			rows := ownerProbeRows()
			if tc == "business" || tc == "wrong_stamp" {
				p.User = ""
				if tc == "wrong_stamp" {
					stamp = strings.TrimSuffix(stamp, "}") + `,"aivision.user.id":"other"}`
				}
				rows = sqlmock.NewRows([]string{"trace_id", "span_count", "span_id", "start", "attrs", "previous", "user_id"}).
					AddRow("abc", 2, "s1", 100000000, stamp, nil, "owner").AddRow("abc", 2, "s2", 100000001, stamp, nil, "owner")
			} else {
				prev := "agent"
				if tc == "conflict" {
					prev = "foreign"
				}
				rows.AddRow("abc", 2, "s1", 100000000, stamp, prev).AddRow("abc", 2, "s2", 100000001, stamp, prev)
			}
			mock.ExpectQuery("SELECT i.trace_id,i.span_count").WillReturnRows(rows)
			switch tc {
			case "strict", "keys_only", "empty", "conflict", "wrong_stamp":
			default:
				schema := sqlmock.NewRows([]string{"type", "nullable", "default", "extra", "expression"})
				if tc != "old_schema" {
					schema.AddRow("varchar(96)", "YES", nil, "", "")
				}
				mock.ExpectQuery("SELECT COLUMN_TYPE,IS_NULLABLE").WithArgs("test_trace_sources", "summary_limit_v1").WillReturnRows(schema)
				if tc != "old_schema" {
					probe := mock.ExpectQuery("SELECT s.trace_id,CASE WHEN BINARY x.user_id.*s.scope_valid=TRUE AND s.dirty=TRUE.*BINARY s.summary_limit_v1=BINARY CONCAT.*LIMIT").
						WithArgs("org", "space", "org", "space", "product", 100000000, 200000000, 7, "abc", 3)
					result := sqlmock.NewRows([]string{"trace_id", "valid"})
					switch tc {
					case "extra_span":
						result.AddRow("abc", 1).AddRow("abc", 1).AddRow("abc", 1)
					case "lost_span":
						result.AddRow("abc", 1)
					case "wrong_id":
						result.AddRow("xyz", 1).AddRow("xyz", 1)
					case "wrong_source_scope":
						result.AddRow("abc", 1).AddRow("abc", 0)
					case "stale":
					case "read_failure":
						probe.WillReturnError(context.DeadlineExceeded)
					default:
						result.AddRow("abc", 1).AddRow("abc", 1)
					}
					if tc != "read_failure" {
						probe.WillReturnRows(result)
					}
				}
			}
			accepted := tc == "personal" || tc == "business"
			if accepted {
				expectOperationPreviewCapability(mock)
				mock.ExpectQuery("SELECT t.trace_id,c.observation_id").WillReturnRows(operationRows())
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			v, err := s.traceOperationPage(context.Background(), "org", p, 10)
			if tc == "read_failure" {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			} else {
				require.NoError(t, err)
				if accepted {
					got := v.(map[string]any)
					require.Equal(t, true, got["supported"])
					require.Equal(t, false, got["complete"])
					meta := got["meta"].(map[string]any)
					require.Equal(t, false, meta["complete"])
					require.Equal(t, &statisticsCoverage{Included: 1, Excluded: 1, Reason: "summary_limit"}, meta["coverage"])
				} else {
					require.Equal(t, readModelUnsupported("statistics_window_incomplete"), v)
				}
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
