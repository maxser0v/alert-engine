// Package cmd holds the engine's run modes as cobra commands.
package cmd

import (
	"log/slog"
	"os"

	"github.com/spf13/cobra"
)

// Execute runs the command line.
func Execute() {
	root := &cobra.Command{
		Use:           "alertengine",
		Short:         "Market alert engine on Twelve Data",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.AddCommand(newServeCommand())
	if err := root.Execute(); err != nil {
		slog.Error("command failed", "err", err)
		os.Exit(1)
	}
}

// env returns the environment variable or def when it is unset.
func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}
