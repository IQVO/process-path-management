package architecture

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Every binary sets up telemetry and logs through the trace-aware handler
// (ADR 0048).
func TestEveryBinarySetsUpTelemetry(t *testing.T) {
	dirs, err := filepath.Glob("../../cmd/*")
	if err != nil || len(dirs) == 0 {
		t.Fatalf("no cmd/ directories: %v", err)
	}
	for _, dir := range dirs {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		var source strings.Builder
		for _, file := range files {
			if strings.HasSuffix(file, "_test.go") {
				continue
			}
			content, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			source.Write(content)
		}
		for _, call := range []string{"telemetry.Setup(", "telemetry.NewTraceHandler("} {
			if !strings.Contains(source.String(), call) {
				t.Errorf("%s does not call %s", dir, call)
			}
		}
	}
}
