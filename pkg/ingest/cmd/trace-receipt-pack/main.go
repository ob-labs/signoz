// Command trace-receipt-pack maintains one explicit range of existing V2
// receipt buckets. It never registers routes or runs schema initialization.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"

	"github.com/SigNoz/signoz/pkg/ingest"
	"github.com/go-sql-driver/mysql"
)

const usage = "trace-receipt-pack -apply -prefix NAME -signal spans|logs -bucket 0..255 [-steps 1..64] [-interval 500ms] [-timeout 3s]"
const dsnEnv = "SIGNOZ_TRACE_RECEIPT_PACK_DSN"

type options struct {
	prefix, signal      string
	kind, bucket, steps int
	interval, timeout   time.Duration
}

func parse(args []string) (options, error) {
	var o options
	flags := flag.NewFlagSet("trace-receipt-pack", flag.ContinueOnError)
	// Do not echo an unknown flag or a connection string pasted on the CLI.
	flags.SetOutput(io.Discard)
	apply := flags.Bool("apply", false, "authorize receipt compaction")
	flags.StringVar(&o.prefix, "prefix", "", "existing V2 table prefix")
	flags.StringVar(&o.signal, "signal", "", "spans or logs")
	flags.IntVar(&o.bucket, "bucket", -1, "first bucket")
	flags.IntVar(&o.steps, "steps", 1, "number of consecutive buckets")
	flags.DurationVar(&o.interval, "interval", 500*time.Millisecond, "pause between transactions")
	flags.DurationVar(&o.timeout, "timeout", 3*time.Second, "timeout per transaction")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		return o, flag.ErrHelp
	} else if err != nil || flags.NArg() != 0 || !*apply {
		return o, errors.New(usage)
	}
	switch o.signal {
	case "spans":
		o.kind = 1
	case "logs":
		o.kind = 2
	default:
		return o, errors.New(usage)
	}
	if !regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,31}$`).MatchString(o.prefix) ||
		o.steps < 1 || o.steps > 64 || o.bucket < 0 || o.bucket > 256-o.steps ||
		o.interval < 100*time.Millisecond || o.interval > 5*time.Second ||
		o.timeout < 100*time.Millisecond || o.timeout > 10*time.Second {
		return o, errors.New(usage)
	}
	if os.Getenv("SIGNOZ_AIVISION_TRACE_RETRY_ENABLED") != "true" || os.Getenv("SIGNOZ_AIVISION_TRACE_RECEIPT_PACK_ENABLED") != "true" {
		return o, errors.New("explicitly enable both Trace retry and V2 receipt packing for this command")
	}
	return o, nil
}

func open(timeout time.Duration) (*sql.DB, error) {
	invalid := errors.New("set " + dsnEnv + " to a dedicated MySQL DSN with an explicit database")
	cfg, err := mysql.ParseDSN(os.Getenv(dsnEnv))
	if err != nil || cfg.DBName == "" || cfg.MultiStatements || cfg.AllowAllFiles || len(cfg.Params) != 0 {
		return nil, invalid
	}
	cfg.Timeout, cfg.ReadTimeout, cfg.WriteTimeout = timeout, timeout, timeout
	cfg.Logger = &mysql.NopLogger{}
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		return nil, invalid
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	return db, nil
}

type progress struct {
	Prefix string `json:"prefix"`
	Signal string `json:"signal"`
	Bucket int    `json:"bucket"`
	Moved  int    `json:"moved"`
	Next   int    `json:"next_bucket"`
}

func maintain(ctx context.Context, o options, out io.Writer, pack func(context.Context, byte) (int, error)) error {
	encoder := json.NewEncoder(out)
	for b := o.bucket; b < o.bucket+o.steps; b++ {
		if b > o.bucket {
			select {
			case <-ctx.Done():
			case <-time.After(o.interval):
			}
		}
		if ctx.Err() != nil {
			return fmt.Errorf("paused before bucket %d", b)
		}
		step, cancel := context.WithTimeout(ctx, o.timeout)
		n, err := pack(step, byte(b))
		cancel()
		if err != nil {
			return fmt.Errorf("packing incomplete, retry bucket %d after checking the connection and V2 prefix", b)
		}
		if err := encoder.Encode(progress{o.prefix, o.signal, b, n, (b + 1) % 256}); err != nil {
			return fmt.Errorf("progress output failed, resume from bucket %d", b)
		}
	}
	return nil
}

func run(ctx context.Context, args []string, out io.Writer) error {
	o, err := parse(args)
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(out, usage)
		return nil
	}
	if err != nil {
		return err
	}
	db, err := open(o.timeout)
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	return packRange(ctx, db, o, out)
}

func packRange(ctx context.Context, db *sql.DB, o options, out io.Writer) error {
	if err := ingest.CheckPackedReceiptSchema(ctx, db, o.prefix); err != nil {
		return errors.New("cannot verify V2 receipt schema, check the connection and prefix")
	}
	return maintain(ctx, o, out, func(step context.Context, b byte) (int, error) {
		return ingest.PackTraceReceipts(step, db, o.prefix, o.kind, b)
	})
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
