// Command trace-body-check compares bounded ranges in a disposable database.
// It does not register a server route or return any content.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	_ "github.com/go-sql-driver/mysql"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	var input ingest.BodyCheck
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, 32769))
	if err != nil || len(raw) > 32768 || json.Unmarshal(raw, &input) != nil {
		return fmt.Errorf("expected a JSON check specification of at most 32 KiB on stdin")
	}
	dsn := os.Getenv("SIGNOZ_TEST_OCEANBASE_DSN")
	if dsn == "" {
		return fmt.Errorf("set SIGNOZ_TEST_OCEANBASE_DSN for an isolated synthetic database")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("invalid database settings")
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	results, err := ingest.CheckTraceBodies(ctx, db, input)
	if writeErr := json.NewEncoder(os.Stdout).Encode(results); writeErr != nil {
		return writeErr
	}
	if err != nil {
		return fmt.Errorf("body comparison incomplete: %w", err)
	}
	for _, result := range results {
		if result.State != "verified" {
			return fmt.Errorf("some selections could not be verified")
		}
	}
	return nil
}
