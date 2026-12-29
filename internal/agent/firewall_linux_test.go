package agent

import (
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

// A request that looked at the wall a moment ago must not answer for the heartbeat.
func TestWallIsLookedAtOnEveryTick(t *testing.T) {
	now := time.Now()
	f := &Firewall{at: now}
	if !f.trusted(now.Add(100 * time.Millisecond)) {
		t.Error("requests that come together each look at the rules")
	}
	if f.Distrust(); f.trusted(now.Add(100 * time.Millisecond)) {
		t.Error("the answer of a request is taken for the heartbeat")
	}
	src, err := os.ReadFile("main_linux.go")
	if err != nil {
		t.Fatal(err)
	}
	if n := regexp.MustCompile(`fw\.Distrust\(\)\s+a\.Tick\(\)`).FindAll(src, -1); len(n) != 1 {
		t.Error("the heartbeat does not look for itself")
	}
}

// The places that hand out what belongs to the server stay closed for tasks.
func TestWallClosesTheCloudsOwnAddresses(t *testing.T) {
	f := &Firewall{Cfg: &Config{Subnet: "10.233.0.0/16"}}
	set := regexp.MustCompile(`set private \{.*`).FindString(f.rules(hostNets(), []string{"eth0"}))
	for _, a := range []string{"168.63.129.16/32", "169.254.0.0/16", "100.64.0.0/10"} {
		if !strings.Contains(set, a) {
			t.Errorf("%s is open: %s", a, set)
		}
	}
}
