package aivision

import (
	"strings"

	"github.com/SigNoz/signoz/pkg/ingest"
)

func withoutPricingInventorySQL(row string) string {
	return "JSON_REMOVE(" + row + ",'$._pricingInventoryV1')"
}

// Retained for projection-equivalence tests. Query paths read the versioned
// STORED columns after capability validation, rather than evaluating this SQL.
func readModelRowJSONSQL(metadataOnly bool) string {
	expression := ingest.TraceProjectionMetadataExpression
	if !metadataOnly {
		expression = withoutPricingInventorySQL(ingest.TraceProjectionContentExpression)
	}
	return strings.ReplaceAll(expression, "row_json", "p.row_json")
}

func readModelStoredRowJSONSQL(metadataOnly bool) string {
	if metadataOnly {
		return "p." + ingest.TraceProjectionMetadataColumn
	}
	return "p." + ingest.TraceProjectionContentColumn
}
