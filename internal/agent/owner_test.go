package agent

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// A kept box has the only copy of the files in it. Its former client may still be alive, and
// says in its own name all that a client can say. This is the answer in every state of the
// command, whatever somebody else has to do with the box. Without a name it is a person with
// berth stop, who may always remove it.
func TestWhoMayRemoveAKeptBox(t *testing.T) {
	const ok, taken, gone = http.StatusOK, http.StatusConflict, http.StatusNotFound
	acts := map[string]string{
		"renews it":     "POST /v1/box/ID/renew?exec=ID",
		"leaves":        "POST /v1/box/ID/leave?exec=ID",
		"cancels it":    "DELETE /v1/box/ID/exec/ID",
		"takes files":   "GET /v1/box/ID/tree?path=dist",
		"cleans up":     "DELETE /v1/box/ID",
		"says goodbye":  "DELETE /v1/box/ID?done=1",
		"gives it back": "DELETE /v1/box/ID?failed=x",
	}
	removes := func(act string) bool { return strings.HasPrefix(acts[act], "DELETE /v1/box/ID") && act != "cancels it" }
	for other, want := range map[string]struct{ itsCommand, theBox int }{
		"nobody else":                 {ok, ok},
		"somebody has fetched it":     {taken, taken},
		"somebody fetched it at last": {taken, taken},
		"somebody ran another there":  {ok, taken},
	} {
		for _, state := range []string{"it waits for cores", "it runs", "it has ended", "its box is gone"} {
			for act, req := range acts {
				t.Run(strings.Join([]string{state, other, "the former client " + act}, ", "), func(t *testing.T) {
					atHome(t, func(h *home) {
						if state == "it waits for cores" {
							h.task("one 50m")
							h.task("two 50m")
						}
						r := late("x", 2)
						r.Keep, r.HoldS = true, 7200
						id := h.box(r)
						start := func(who, command string) {
							if code, m, _ := h.ask(who, "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": command, "command": command, "queue": true, "wait_s": 3600, "survive": true, "timeout_s": 7200}); code != 200 {
								h.yard.Fatal(m)
							}
						}
						fetch := func() {
							if code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); code != 200 || m["live"] != true {
								h.yard.Fatal(code, m)
							}
						}
						start("mac", "x 1m")
						time.Sleep(10 * time.Second)
						switch other {
						case "somebody has fetched it":
							fetch()
						case "somebody ran another there":
							start("new", "y 1s")
						}
						if state == "it has ended" || state == "its box is gone" {
							time.Sleep(80 * time.Second)
							if h.result(id) != "ok" {
								h.yard.Fatal(h.result(id))
							}
						}
						if other == "somebody fetched it at last" {
							fetch()
						}
						person := func() {
							if code, m, _ := h.ask("", "DELETE", "/v1/box/"+id, nil); code != 200 {
								h.yard.Errorf("berth stop: %d %v", code, m)
							}
							// The answer comes when its processes are gone, the box itself a moment later.
							if code, m, _ := h.ask("mac", "GET", "/v1/box/"+id, nil); code != http.StatusNotFound {
								h.yard.Errorf("it is still there after berth stop: %d %v", code, m)
							}
							time.Sleep(time.Second)
						}
						code := want.itsCommand
						switch {
						case state == "its box is gone":
							person()
							code = gone
						case act == "takes files": // to read them harms nobody
							code = ok
						case removes(act):
							code = want.theBox
						}
						method, path, _ := strings.Cut(strings.ReplaceAll(req, "ID", id), " ")
						if got, m, _ := h.ask("mac", method, path, nil); got != code {
							h.yard.Errorf("%d instead of %d: %v", got, code, m)
						}
						time.Sleep(10 * time.Second)
						there := state != "its box is gone" && !(removes(act) && code == ok)
						if h.has(id) != there {
							h.yard.Errorf("the box is there: %v", !there)
						}
						if there = h.has(id); there && code == taken && want.itsCommand == taken {
							if got, m, _ := h.ask("new", "POST", "/v1/box/"+id+"/renew?exec="+id, nil); got != ok {
								h.yard.Errorf("the new client: %d %v", got, m)
							}
						}
						if there {
							person()
						}
					})
				})
			}
		}
	}
}

// A box can take minutes to remove. It is gone for everybody from the start of that: nobody
// is told that somebody else has it, and only its own client waits for the end.
func TestABoxThatIsBeingRemovedIsGone(t *testing.T) {
	for act, req := range map[string]string{
		"renews its command": "POST /v1/box/ID/renew?exec=ID",
		"renews the box":     "POST /v1/box/ID/renew",
		"cancels":            "DELETE /v1/box/ID/exec/ID",
		"takes files":        "GET /v1/box/ID/tree?path=dist",
		"cleans up":          "DELETE /v1/box/ID",
		"says goodbye":       "DELETE /v1/box/ID?done=1",
		"gives it back":      "DELETE /v1/box/ID?failed=x",
	} {
		t.Run("the former client "+act, func(t *testing.T) {
			atHome(t, func(h *home) {
				h.rt.take = time.Minute
				r := late("x", 2)
				r.Keep, r.HoldS = true, 7200
				id := h.box(r)
				if code, m, _ := h.ask("mac", "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": "x", "command": "x 1m", "queue": true, "wait_s": 3600, "survive": true}); code != 200 {
					h.yard.Fatal(m)
				}
				time.Sleep(10 * time.Second)
				if code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); code != 200 {
					h.yard.Fatal(code, m)
				}
				method, path, _ := strings.Cut(strings.ReplaceAll(req, "ID", id), " ")
				if code, m, _ := h.ask("mac", method, path, nil); code != http.StatusConflict && act != "takes files" && act != "renews the box" {
					h.yard.Errorf("before: %d %v", code, m)
				}
				go h.ask("", "DELETE", "/v1/box/"+id, nil)
				time.Sleep(10 * time.Second)
				if !h.has(id) {
					h.yard.Fatal("it is removed already, this shows nothing")
				}
				if code, m, _ := h.ask("mac", method, path, nil); code != http.StatusNotFound {
					h.yard.Errorf("while it is removed: %d %v", code, m)
				}
			})
		})
	}
}

// An old client removes its box without a name that could be refused: when it is interrupted
// while the box is made ready, or while it reads the output or the files after the command. So
// nothing in such a box is handed over, whoever ran it there, for as long as the box is there.
func TestNothingIsHandedOverThatAnOldClientMayRemove(t *testing.T) {
	for _, c := range []struct {
		box      string // who made it, "" is an old client
		commands []string
		ended    bool
		want     int
		and      string
	}{
		{"", []string{""}, false, http.StatusConflict, "its command runs"},
		{"", []string{""}, true, http.StatusConflict, "its command has ended"},
		{"", []string{"", "mac"}, true, http.StatusConflict, "another ran there after it"},
		{"", []string{"mac", ""}, true, http.StatusConflict, "another ran there before it"},
		{"", []string{"mac"}, true, http.StatusConflict, "only others ran there"},
		{"", []string{"mac"}, false, http.StatusConflict, "another runs there"},
		{"mac", []string{""}, false, http.StatusConflict, "a new client made it, an old one runs there"},
		{"mac", []string{""}, true, http.StatusOK, "a new client made it, an old one ran there"},
		{"mac", []string{"mac", ""}, true, http.StatusOK, "a new client made it, both ran there"},
	} {
		t.Run(c.and, func(t *testing.T) {
			atHome(t, func(h *home) {
				r := late("x", 2)
				r.Keep, r.HoldS, r.Named = true, 7200, c.box != ""
				id := h.box(r)
				var ids []string
				for i, who := range c.commands {
					if code, m, _ := h.ask(who, "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": strconv.Itoa(i), "command": "x 1m", "queue": true, "wait_s": 3600, "survive": who != ""}); code != 200 {
						h.yard.Fatal(m)
					}
					ids = append(ids, id+[]string{"", ".2"}[i])
				}
				time.Sleep(10 * time.Second)
				if c.ended {
					time.Sleep(200 * time.Second)
				}
				for i, who := range c.commands { // who has it already only asks for it again
					if who != "" {
						if code, m, _ := h.ask(who, "POST", "/v1/fetch/"+ids[i]+"?mine=1", nil); code != 200 {
							h.yard.Errorf("its own client: %d %v", code, m)
						}
					}
				}
				for _, id := range ids {
					if code, m, _ := h.ask("new", "POST", "/v1/fetch/"+id, nil); code != c.want {
						h.yard.Errorf("%s: %d %v", id, code, m)
					}
				}
			})
		})
	}
}

// Without the number of a command a person gets the last one. A client that asks for what is
// its own does not: that may be the command of somebody else.
func TestWhatIsMineIsNotTheLastOne(t *testing.T) {
	atHome(t, func(h *home) {
		r := late("x", 2)
		r.Keep, r.HoldS = true, 7200
		id := h.box(r)
		for _, who := range []string{"one", "two"} {
			h.ask(who, "POST", "/v1/box/"+id+"/exec", map[string]any{"request_id": who, "command": "x 1m", "queue": true, "wait_s": 3600, "survive": true})
		}
		for range 3 { // the first runs, the second runs, both have ended
			time.Sleep(50 * time.Second)
			if code, m, _ := h.ask("one", "POST", "/v1/fetch/"+id+"?mine=1", nil); code != 200 || m["id"] != id {
				h.yard.Errorf("%d %v", code, m)
			}
			if code, m, _ := h.ask("one", "POST", "/v1/fetch/"+id+".2?mine=1", nil); code != http.StatusConflict {
				h.yard.Errorf("the command of another: %d %v", code, m)
			}
			if code, m, _ := h.ask("two", "POST", "/v1/box/"+id+"/renew?exec="+id+".2", nil); code != 200 {
				h.yard.Errorf("the other client: %d %v", code, m)
			}
		}
	})
}
