package client

import (
	"encoding/json"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/lubluniky/berth/internal/api"
)

// said catches what f prints for people.
func said(t *testing.T, f func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stderr
	os.Stderr = w
	f()
	os.Stderr = old
	w.Close()
	b, _ := io.ReadAll(r)
	return string(b)
}

func doneOf(t *testing.T, s string) *api.Done {
	t.Helper()
	d := &api.Done{}
	if err := json.Unmarshal([]byte(s), d); err != nil {
		t.Fatal(err)
	}
	return d
}

func TestACrashIsNotCalledAFailedTest(t *testing.T) {
	const line = `{"id":"bear-abcdef","result":"failed","exit_code":1,"duration_ms":1000,"finished_ms":1`
	for in, want := range map[string][]string{
		line + `}`:                          {},
		line + `,"crash":"node: SIGTRAP"}`:  {"crashed (node: SIGTRAP)", "may not be a failed test", "--no-wasm-code-gc"},
		line + `,"crash":"parse: SIGSEGV"}`: {"crashed (parse: SIGSEGV)", "may not be a failed test"},
		line + `,"crash":"` + strings.Repeat("long", 15) + `: SIGTRAP"}`: {"…: SIGTRAP)", "may not be a failed test"},
		line + `,"crash":"a\u001b[2J: SIGX"}`:                            {"2J: SIGX)"},
	} {
		d := doneOf(t, in)
		end := said(t, func() { report(d, false) })
		for _, w := range want {
			if !strings.Contains(end, w) {
				t.Errorf("the end of %s: %q lacks %q", in, end, w)
			}
		}
		if !strings.Contains(end, "exit 1") || strings.Contains(end, "crashed") != (len(want) > 0) || strings.Contains(end, "wasm") != (len(want) == 3) {
			t.Errorf("the end of %s: %q", in, end)
		}
		var table strings.Builder
		Print(&table, &api.Snapshot{TimeMS: 2, History: []api.Done{*d}}, 10)
		if s := table.String(); len(want) > 0 && !strings.Contains(s, want[0]) || len(want) == 0 && !strings.Contains(s, "failed") || strings.Contains(s, "\x1b") {
			t.Errorf("the table for %s:\n%s", in, s)
		}
	}
	b, _ := json.Marshal(doneOf(t, line+`,"crash":"node: SIGTRAP"}`))
	if !strings.Contains(string(b), `"crash":"node: SIGTRAP"`) || !strings.Contains(string(b), `"result":"failed"`) {
		t.Errorf("status --json: %s", b)
	}
	if b, _ = json.Marshal(doneOf(t, line+`}`)); strings.Contains(string(b), "crash") {
		t.Errorf("no crash: %s", b)
	}
}
