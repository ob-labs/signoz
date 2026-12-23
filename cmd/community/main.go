package main

import (
	"context"
	"github.com/SigNoz/signoz/pkg/ingest"
	"log/slog"
	"os"

	"github.com/SigNoz/signoz/cmd"
	"github.com/SigNoz/signoz/pkg/instrumentation"
)

func main() {
	if len(os.Args) >= 3 && os.Args[1] == "migrate" && os.Args[2] == "diagnosis-storage" {
		os.Exit(ingest.RunDiagnosisMigration(context.Background(), os.Args[3:], os.Stdout))
	}
	// initialize logger for logging in the cmd/ package. This logger is different from the logger used in the application.
	logger := instrumentation.NewLogger(instrumentation.Config{Logs: instrumentation.LogsConfig{Level: slog.LevelInfo}})

	// register a list of commands to the root command
	registerServer(cmd.RootCmd, logger)
	cmd.RegisterGenerate(cmd.RootCmd, logger)
	cmd.RegisterMetastore(cmd.RootCmd, logger, sqlstoreProviderFactories, sqlschemaProviderFactories)

	cmd.Execute(logger)
}
