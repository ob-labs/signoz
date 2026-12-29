// Command trace-w1-reconcile checks one bounded page of historical raw Spans.
// It is deliberately separate from service startup and the online write path.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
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
	var o ingest.W1ReconcileOptions
	flag.StringVar(&o.Prefix, "prefix", "", "SigNoz table prefix")
	flag.StringVar(&o.Org, "org", "", "exact organization ID")
	flag.StringVar(&o.Space, "space", "", "exact Space ID")
	flag.StringVar(&o.After, "after", "", "exclusive page cursor from nextAfter")
	flag.IntVar(&o.Limit, "limit", 20, "number of Traces, 1 through 100")
	flag.BoolVar(&o.PinnedOrg, "pinned-org", false, "allow missing org stamp only for a historically pinned organization")
	flag.BoolVar(&o.Apply, "apply", false, "publish verified balances after draining and stopping all writers")
	flag.Parse()
	dsn := os.Getenv("SIGNOZ_W1_RECONCILE_DSN")
	if dsn == "" || flag.NArg() != 0 {
		return fmt.Errorf("set SIGNOZ_W1_RECONCILE_DSN and supply only named flags")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("invalid reconciliation connection settings")
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), (20+10*time.Duration(min(max(o.Limit, 1), 100)))*time.Second)
	defer cancel()
	page, err := ingest.ReconcileW1Page(ctx, db, o)
	if writeErr := json.NewEncoder(os.Stdout).Encode(page); writeErr != nil {
		return writeErr
	}
	if err != nil {
		return fmt.Errorf("reconciliation incomplete, retry the same page after checking the database and schema (%T)", err)
	}
	return nil
}
