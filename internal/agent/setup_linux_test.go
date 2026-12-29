package agent

import (
	"strings"
	"testing"
)

func TestServiceUnitOOMPolicy(t *testing.T) {
	unit := serviceUnit()
	if !strings.Contains(unit, "\nOOMScoreAdjust=-900\n") {
		t.Fatalf("serviceUnit() missing OOMScoreAdjust=-900:\n%s", unit)
	}
	if !strings.Contains(unit, "\nOOMPolicy=continue\n") {
		t.Fatalf("serviceUnit() missing OOMPolicy=continue:\n%s", unit)
	}
}
