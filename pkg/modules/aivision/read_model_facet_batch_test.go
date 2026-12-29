package aivision

import (
	"errors"
	"fmt"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestProjectionPageFacetsBatched(t *testing.T) {
	for _, variant := range []string{"ordered", "limit", "interrupted"} {
		t.Run(variant, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.Begin()
			require.NoError(t, err)
			rows := sqlmock.NewRows([]string{"facet_key", "facet_value", "facet_count"}).
				AddRow("env", []byte("Asia"), int64(1)).
				AddRow("env", []byte("asia"), int64(2)).
				AddRow("scene", []byte("测试"), int64(2))
			switch variant {
			case "limit":
				for i := 0; i < 500; i++ {
					rows.AddRow("tags", fmt.Sprintf("%03d", i), int64(1))
				}
			case "interrupted":
				rows.RowError(2, errors.New("interrupted"))
			}
			mock.ExpectQuery("SELECT 'env' AS facet_key,.* UNION ALL SELECT 'username' .* UNION ALL SELECT 'scene' .* UNION ALL SELECT 'tags' .* ORDER BY facet_key,facet_value").
				WithArgs("org", "space", "org", "space", "org", "space", "org", "space").WillReturnRows(rows).RowsWillBeClosed()
			mock.ExpectRollback()
			facets, err := projectionPageFacets(t.Context(), tx, "test_trace_projections", "p.org_id=? AND p.space_id=?", []any{"org", "space"}, true)
			switch variant {
			case "limit":
				require.EqualError(t, err, "facet_cardinality_exceeded")
			case "interrupted":
				require.EqualError(t, err, "interrupted")
			default:
				require.NoError(t, err)
				require.Equal(t, nativeFacets{"env": {{Value: "Asia", Count: 1}, {Value: "asia", Count: 2}}, "scene": {{Value: "测试", Count: 2}}, "username": {}, "tags": {}}, facets)
			}
			require.NoError(t, tx.Rollback())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
