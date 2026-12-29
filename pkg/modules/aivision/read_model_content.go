package aivision

import (
	"context"
	"database/sql"

	"github.com/SigNoz/signoz/pkg/ingest"
)

// Legacy strict readers preserve their original missing-flag semantics.
// The opt-in literal search additionally requires explicit publication proof.
func projectionIncompleteContentSQL(required bool, generated ...bool) string {
	if !required {
		// A bound FALSE inside CASE can still force LOB access during planning.
		// Metadata coverage must not reference row_json at all.
		return "0"
	}
	return projectionContentCountSQL(projectionIncompleteContentPredicate(len(generated) > 0 && generated[0]))
}

func projectionContentCountSQL(predicate string) string {
	return "COALESCE(SUM(CASE WHEN BINARY p.agent_uuid=BINARY ? AND " + predicate + " THEN 1 ELSE 0 END),0)"
}

func projectionUnprovenLiteralContent(generated bool) string {
	// The generated completeness helper treats a missing flag as complete.
	// Check the stored keys, not a full document, for old publications.
	return "(" + projectionIncompleteContentPredicate(generated) + " OR COALESCE(JSON_CONTAINS(p.row_keys_json_v1,JSON_QUOTE('_contentComplete')),0)=0)"
}

func projectionIncompleteContentPredicate(generated bool) string {
	if generated {
		return "p." + ingest.TraceContentCompleteColumn + "=0"
	}
	return "BINARY COALESCE(JSON_UNQUOTE(JSON_EXTRACT(p.metadata_json_v1,'$._contentComplete')),'true')=BINARY 'false'"
}

func (s *oceanBaseStore) contentCoverageCapability(ctx context.Context, tx *sql.Tx, required bool) (bool, string, error) {
	if !required {
		return false, "not_requested", nil
	}
	ready, err := ingest.TraceContentColumnReady(ctx, tx, s.cfg.TablePrefix)
	if err != nil {
		return false, "", err
	}
	if ready {
		return true, "generated_column", nil
	}
	return false, "json", nil
}

func readModelContentRequired(p nativeListParams) bool {
	return !p.MetadataOnly || hasLiteralContentPredicate(p)
}

func hasLiteralContentPredicate(p nativeListParams) bool {
	return p.InputKeyword != "" || p.Keyword != "" && (p.SearchType == "input" || p.SearchType == "output")
}

// Incomplete ordinary projections can still be searched by the prepared reader.
// Only a source that exceeded its own body capacity may be skipped. Test this
// before applying any literal predicate so an absent tail cannot hide a match.
func readModelUnavailableContent(ctx context.Context, tx *sql.Tx, projections, org string, p nativeListParams, generated bool) (int64, bool, error) {
	p.InputKeyword = ""
	if p.SearchType == "input" || p.SearchType == "output" {
		p.Keyword = ""
	}
	where, args, err := readModelWhere(org, p)
	if err != nil {
		return 0, false, err
	}
	// content_json_v1 retains private flags. metadata_json_v1 intentionally
	// projects only the stable list schema. Never inspect complete bodies here.
	const marker = "JSON_EXTRACT(p.content_json_v1,'$._bodyUnavailable')"
	query := "SELECT COUNT(*),COALESCE(SUM(CASE WHEN " + projectionIncompleteContentPredicate(generated) +
		" AND JSON_TYPE(" + marker + ")='BOOLEAN' AND JSON_UNQUOTE(" + marker + ")='true' THEN 1 ELSE 0 END),0)" +
		" FROM " + projections + " p WHERE " + where + " AND " + projectionUnprovenLiteralContent(generated)
	var incomplete, unavailable int64
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&incomplete, &unavailable); err != nil {
		return 0, false, err
	}
	return unavailable, unavailable == incomplete, nil
}
