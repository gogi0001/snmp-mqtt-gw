package logging

import (
	"context"
	"log/slog"
	"testing"
)

func TestSetupLevel(t *testing.T) {
	t.Cleanup(func() { Setup(false) })

	Setup(false)
	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("debug level must be disabled without -debug")
	}
	if !slog.Default().Enabled(context.Background(), slog.LevelInfo) {
		t.Fatal("info level must always be enabled")
	}

	Setup(true)
	if !slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		t.Fatal("debug level must be enabled by -debug")
	}
}
