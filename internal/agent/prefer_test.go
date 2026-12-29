package agent_test

import (
	"net"
	"testing"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/client"
)

// An unreachable second server must not let younger commands overtake a
// preference. Check the real agent's queue while every core is occupied.
func TestSoftOnPlaceInLine(t *testing.T) {
	s := agent.Serve(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dead := l.Addr().String()
	l.Close()
	ask := func(command string, prefer ...string) <-chan ending {
		cfg := &client.Config{Client: "mac", Servers: []client.Server{{Name: "t", Addr: s.Addr}, {Name: "down", Addr: dead}}}
		o := &client.RunOptions{Command: command, CPU: 4, MemMB: 512, DiskGB: 1, Image: "base", NoTree: true, Boat: "never", Wait: time.Minute, Timeout: time.Hour, As: command[:1], Prefer: prefer}
		c := make(chan ending, 1)
		go func() { c <- ended(client.Run(t.Context(), cfg, o)) }()
		return c
	}
	first := ask("x 1m")
	id := s.Began(t, "x")
	queued := func(who string, inside bool) {
		t.Helper()
		until := time.Now().Add(2 * time.Second)
		for time.Now().Before(until) {
			for _, w := range s.Status().Queue {
				if w.Agent == who && (!inside || w.Box != "") {
					return
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("%s did not queue as expected: %+v", who, s.Status().Queue)
	}
	a := ask("a 100ms", "t")
	queued("a", true)
	b := ask("b 200ms")
	queued("b", false)
	if f := s.Stop(id, "stopped", "release the cores"); f != nil {
		t.Fatal(f)
	}
	within(t, first)
	select {
	case e := <-a:
		if e.code != 0 {
			t.Fatal(e)
		}
	case <-b:
		t.Fatal("younger command went first")
	case <-time.After(3 * time.Second):
		t.Fatal("no command started")
	}
	if e := within(t, b); e.code != 0 {
		t.Fatal(e)
	}
}
