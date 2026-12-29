package ingest

import (
	"context"
	"database/sql"
)

// CheckPackedReceiptSchema verifies only the selected table's column and
// unique-index metadata. Unlike receiver startup it cannot create a ledger.
func CheckPackedReceiptSchema(ctx context.Context, db *sql.DB, prefix string) error {
	format, err := receiptFormat(ctx, db, prefix)
	if err != nil {
		return err
	}
	if format != 2 {
		return errReceiptFormat
	}
	return nil
}
