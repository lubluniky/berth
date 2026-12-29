package client

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lubluniky/berth/internal/api"
)

func TestMemoryReport(t *testing.T) {
	d := doneOf(t, `{"id":"test","mem_mb":2176,"files":"memory","mem_grows":1,"mem_max_mb":2720,"mem_largest_mb":2720,"mem_files_mb":1152}`)
	if s := said(t, func() { report(d, false) }); !strings.Contains(s, "asked for 1024 MB, granted up to 1568 MB") || strings.Count(s, "\n") != 1 {
		t.Error(s)
	}
	var b api.Box
	if err := json.Unmarshal([]byte(`{"id":"test","mem_mb":1024,"mem_used_mb":1500,"mem_grows":1,"mem_max_mb":2720,"mem_largest_mb":2720,"mem_files_mb":1152}`), &b); err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	Print(&out, &api.Snapshot{Boxes: []api.Box{b}}, 0)
	if !strings.Contains(out.String(), "1500 of 1568 MB") {
		t.Error(out.String())
	}
}
