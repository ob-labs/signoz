package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestExplicitScopeAndLimits(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_RETRY_ENABLED", "true")
	t.Setenv("SIGNOZ_AIVISION_TRACE_RECEIPT_PACK_ENABLED", "true")
	valid := "-apply -prefix test_25 -signal logs -bucket 254 -steps 2"
	o, err := parse(strings.Fields(valid))
	require.NoError(t, err)
	require.Equal(t, 2, o.kind)
	for _, args := range []string{
		strings.TrimPrefix(valid, "-apply "),
		strings.Replace(valid, "test_25", "test.foo", 1),
		strings.Replace(valid, "logs", "both", 1),
		"-apply -prefix test -signal spans",
		valid + " -steps 3", valid + " -bucket -1", valid + " -bucket 0 -steps 65",
		valid + " -interval 1ms", valid + " -timeout 0s", valid + " extra",
	} {
		_, err = parse(strings.Fields(args))
		require.Error(t, err, args)
	}
	t.Setenv("SIGNOZ_AIVISION_TRACE_RECEIPT_PACK_ENABLED", "false")
	_, err = parse(strings.Fields(valid))
	require.Error(t, err)
}

func TestNoSecretInOutput(t *testing.T) {
	t.Setenv("SIGNOZ_AIVISION_TRACE_RETRY_ENABLED", "true")
	t.Setenv("SIGNOZ_AIVISION_TRACE_RECEIPT_PACK_ENABLED", "true")
	const bad = "not-a-dsn-sensitive"
	t.Setenv(dsnEnv, bad)
	argv := strings.Fields("-apply -prefix sample -signal spans -bucket 1")
	for _, args := range [][]string{argv, append(argv, "-dsn="+bad), append(argv, "-bucket="+bad)} {
		var out bytes.Buffer
		err := run(t.Context(), args, &out)
		require.Error(t, err)
		require.NotContains(t, err.Error(), bad)
		require.Empty(t, out.String())
	}
}

func TestResumeAndCancel(t *testing.T) {
	o := options{prefix: "sample", signal: "spans", kind: 1, bucket: 254, steps: 2, timeout: time.Second}
	var out bytes.Buffer
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := maintain(ctx, o, &out, func(step context.Context, b byte) (int, error) {
		_, bounded := step.Deadline()
		require.True(t, bounded)
		require.Equal(t, byte(254), b)
		cancel()
		return 128, nil
	})
	require.ErrorContains(t, err, "255")
	require.JSONEq(t, `{"prefix":"sample","signal":"spans","bucket":254,"moved":128,"next_bucket":255}`, out.String())
	o.bucket, o.steps = 255, 1
	out.Reset()
	err = maintain(t.Context(), o, &out, func(_ context.Context, b byte) (int, error) {
		require.Equal(t, byte(255), b)
		return 0, nil
	})
	require.NoError(t, err)
	require.Contains(t, out.String(), `"next_bucket":0`)
}

func TestFailureStopsAtCurrentBucket(t *testing.T) {
	o := options{bucket: 13, steps: 2, timeout: time.Second}
	for _, fail := range []bool{false, true} {
		var calls int
		err := maintain(t.Context(), o, brokenOutput{}, func(context.Context, byte) (int, error) {
			calls++
			if fail {
				return 0, errors.New("sensitive")
			}
			return 1, nil
		})
		require.ErrorContains(t, err, "13")
		require.NotContains(t, err.Error(), "sensitive")
		require.Equal(t, 1, calls)
	}
}

type brokenOutput struct{}

func (brokenOutput) Write([]byte) (int, error) {
	return 0, fmt.Errorf("sensitive: %w", io.ErrShortWrite)
}

func TestSchemaDriftPreventsMaintenance(t *testing.T) {
	for _, tc := range []struct {
		name, kind, nullable string
		width                int
	}{
		{"truncated", "varbinary", "NO", 4001},
		{"wrong_type", "varchar", "NO", 4002},
		{"nullable", "varbinary", "YES", 4002},
		{"wrong_index", "varbinary", "NO", 4002},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			rows := sqlmock.NewRows([]string{"name", "type", "width", "nullable"}).
				AddRow("signal_type", "tinyint", 0, "NO").
				AddRow("receipt_key", "varbinary", 32, "NO").
				AddRow("packed", tc.kind, tc.width, tc.nullable)
			mock.ExpectQuery("FROM information_schema.COLUMNS").WithArgs("sample_otlp_applied_versions").WillReturnRows(rows)
			if tc.name == "wrong_index" {
				mock.ExpectQuery("FROM information_schema.STATISTICS").WithArgs("receipt_key", "sample_otlp_applied_versions").WillReturnRows(sqlmock.NewRows([]string{"n", "valid"}).AddRow(2, 1))
			}
			var out bytes.Buffer
			err = packRange(t.Context(), db, options{prefix: "sample", kind: 1, steps: 1, timeout: time.Second}, &out)
			require.ErrorContains(t, err, "cannot verify V2 receipt schema")
			require.Empty(t, out.String())
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
