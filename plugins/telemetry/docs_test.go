package telemetry

import (
	"os"
	"strings"
	"testing"
)

// localRequestFamilies are the fork-local Bifrost request and timing metric
// families added for local-AI observability (contract: plan
// local-ai-observability, B section). They are the subject of README.md.
var localRequestFamilies = []string{
	"ai_bifrost_local_requests_total",
	"ai_bifrost_local_request_terminals_total",
	"ai_bifrost_request_duration_seconds",
	"ai_bifrost_local_ttft_seconds",
	"ai_bifrost_process_start_seconds",
}

// missingFamilies reports which of localRequestFamilies do not appear in content.
// The five names are pairwise non-substrings of each other, so a substring match
// is unambiguous.
func missingFamilies(content string) []string {
	var missing []string
	for _, name := range localRequestFamilies {
		if !strings.Contains(content, name) {
			missing = append(missing, name)
		}
	}
	return missing
}

// TestTelemetryReadmeListsLocalFamilies is the deterministic docs check: the
// telemetry README must list every fork-local request and timing family by its
// exact metric name. It reads README.md from the package directory (the same
// pattern parity_test.go uses for main.go).
func TestTelemetryReadmeListsLocalFamilies(t *testing.T) {
	src, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatalf("read README.md: %v", err)
	}
	if missing := missingFamilies(string(src)); len(missing) > 0 {
		t.Errorf("README.md is missing local request/timing families: %v", missing)
	}
}

// TestLocalFamilyDetectorRejectsIncompleteDoc is the deliberate negative control
// for the check above. A doc that omits any family must be flagged; if the
// detector returned no missing families here, TestTelemetryReadmeListsLocalFamilies
// would pass on an incomplete README and be vacuous.
func TestLocalFamilyDetectorRejectsIncompleteDoc(t *testing.T) {
	doc := "this doc only mentions ai_bifrost_local_requests_total and ai_bifrost_request_duration_seconds"
	wantMissing := map[string]bool{
		"ai_bifrost_local_request_terminals_total": true,
		"ai_bifrost_local_ttft_seconds":            true,
		"ai_bifrost_process_start_seconds":         true,
	}
	missing := missingFamilies(doc)
	if len(missing) != len(wantMissing) {
		t.Fatalf("detector reported %d missing (%v), want %d", len(missing), missing, len(wantMissing))
	}
	for _, name := range localRequestFamilies {
		actuallyMissing := !strings.Contains(doc, name)
		if actuallyMissing != wantMissing[name] {
			t.Errorf("detector disagrees on %q: contains=%v, expected missing=%v", name, !actuallyMissing, wantMissing[name])
		}
	}
}
