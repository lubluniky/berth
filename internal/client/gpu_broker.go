package client

import (
	"bufio"
	"cmp"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/lubluniky/berth/internal/api"
	"github.com/lubluniky/berth/internal/house"
)

// The broker is the half of `berth gpu` that knows the key of the account. It reads one
// request from in and answers with one JSON object per line, the last of which has Done.
// It is always a process of its own, so it cleans up even when its caller is killed. On the
// Mac with the key berth starts it itself; another one reaches it through house.ReachMac,
// which is ssh between the owner's Macs and tells it who is calling. No port is opened.

type gpuRequest struct {
	Op     string `json:"op"` // types, list, up, keep, rm
	Client string `json:"client"`
	Agent  string `json:"agent"`
	Human  bool   `json:"human,omitempty"`
	ID     string `json:"id,omitempty"`
	ForS   int64  `json:"for_s,omitempty"`
	Fresh  bool   `json:"fresh,omitempty"`

	Type   string `json:"type,omitempty"`
	Cloud  string `json:"cloud,omitempty"`
	Count  int    `json:"count,omitempty"`
	DiskGB int    `json:"disk_gb,omitempty"`
	Image  string `json:"image,omitempty"`
	IdleS  int64  `json:"idle_s,omitempty"`
	WaitS  int64  `json:"wait_s,omitempty"`
	Pubkey string `json:"pubkey,omitempty"`
}

type gpuReply struct {
	Note     string           `json:"note,omitempty"`
	Ready    *gpuDoor         `json:"ready,omitempty"` // answer with a line "ok" once ssh works
	Done     bool             `json:"done,omitempty"`
	Error    string           `json:"error,omitempty"`
	Code     int              `json:"code,omitempty"`
	GPUs     []api.GPU        `json:"gpus,omitempty"`
	Types    []GPUType        `json:"types,omitempty"`
	Warnings []api.GPUWarning `json:"warnings,omitempty"`
}

// gpuDoor is the way into a new machine.
type gpuDoor struct {
	Host    string `json:"host"`
	Port    int    `json:"port"`
	HostKey string `json:"host_key"` // read through Runpod, so the first ssh needs no trust
	Nvidia  bool   `json:"nvidia"`
}

//go:embed gpu_guard.sh
var gpuGuard string

const (
	gpuImage     = "runpod/pytorch:1.0.2-cu1281-torch280-ubuntu2404" // lies ready on most hosts
	gpuImageCUDA = "12.8"
)

var (
	gpuAgentRe  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,60}$`)
	gpuImageRe  = regexp.MustCompile(`^[a-z0-9][a-zA-Z0-9._/:-]{0,250}(@sha256:[0-9a-f]{64})?$`)
	gpuPubkeyRe = regexp.MustCompile(`^ssh-ed25519 [A-Za-z0-9+/]{68}$`)
	gpuHostRe   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.-]{0,200}$`)
)

// GPUBroker serves one request. from is the machine of the caller.
func GPUBroker(ctx context.Context, from string, in io.Reader, out io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	enc := json.NewEncoder(out)
	r := bufio.NewReader(io.LimitReader(in, 1<<16))
	line, err := r.ReadBytes('\n')
	var q gpuRequest
	if err != nil || json.Unmarshal(line, &q) != nil {
		return errors.New("this command is for berth itself: it wants a request on stdin")
	}
	q.Client = from
	said := make(chan struct{}, 1)
	go func() { // the caller goes on listening, or it is gone
		if s, _ := r.ReadString('\n'); s == "ok\n" {
			said <- struct{}{}
			_, _ = r.ReadString('\n')
		}
		cancel()
	}()
	b := &gpuDesk{q: q, say: func(p gpuReply) { _ = enc.Encode(p) }, ok: said}
	reply, err := b.serve(ctx)
	reply.Done = true
	if err != nil {
		reply.Error, reply.Code = err.Error(), ExitBerth
		var x *ExitError
		if errors.As(err, &x) {
			reply.Code = x.Code
		}
	}
	_ = enc.Encode(reply)
	return nil
}

type gpuDesk struct {
	*runpod
	q   gpuRequest
	say func(gpuReply)
	ok  chan struct{}
}

func (d *gpuDesk) note(format string, a ...any) { d.say(gpuReply{Note: fmt.Sprintf(format, a...)}) }

func (d *gpuDesk) serve(ctx context.Context) (rep gpuReply, err error) {
	if !api.NameRe.MatchString(d.q.Client) {
		return rep, exitf(ExitUsage, "bad name of the calling machine")
	}
	if d.runpod, err = openRunpod(); err != nil {
		return rep, err
	}
	switch d.q.Op {
	case "types":
		if d.q.Count < 1 {
			return rep, exitf(ExitUsage, "--count must be positive")
		}
		rep.Types, err = d.types(ctx, d.q.Count)
		return rep, err
	case "list":
		fresh := gpuLook
		if d.q.Fresh {
			fresh = 3 * time.Second
		}
		err = d.look(ctx, fresh)
		return d.answer("", err)
	case "up":
		return d.up(ctx)
	case "keep":
		return d.keep(ctx)
	case "rm":
		if _, err := d.mine(); err != nil {
			return rep, err
		}
		if err := d.remove(context.WithoutCancel(ctx), d.q.ID, "deleted by "+d.who()); err != nil {
			return rep, err
		}
		b, err := readBook()
		if p := b.pod(d.q.ID); p != nil {
			d.note("%s is deleted with its disk; it cost about $%.2f", p.ID, p.spent(0, p.Ended))
		}
		return rep, err
	}
	return rep, exitf(ExitUsage, "this berth does not know the request %q: update it on both Macs", d.q.Op)
}

// answer is the picture of one machine, or of all, with the warnings.
func (d *gpuDesk) answer(id string, trouble error) (rep gpuReply, err error) {
	b, err := readBook()
	if err != nil {
		return rep, err
	}
	for _, g := range withCards(b.views()) {
		if id == "" || g.ID == id {
			rep.GPUs = append(rep.GPUs, g)
		}
	}
	rep.Warnings = b.warnings()
	if trouble != nil && !slices.ContainsFunc(rep.Warnings, func(w api.GPUWarning) bool { return w.Code == "trouble" }) {
		rep.Warnings = append(rep.Warnings, api.GPUWarning{Code: "trouble", Text: "the numbers may be old: " + plain(trouble.Error())})
	}
	return rep, nil
}

// who names the caller for the journal.
func (d *gpuDesk) who() string {
	if d.q.Human {
		return "a person at " + d.q.Client + " (--human)"
	}
	return d.q.Agent + "@" + d.q.Client
}

// mine finds a machine of the caller. A person may name any machine of the book; machines
// outside the book are nobody's here.
func (d *gpuDesk) mine() (*gpuPod, error) {
	if !gpuIDRe.MatchString(d.q.ID) {
		return nil, exitf(ExitUsage, "%q is not a GPU machine of berth (berth gpu list shows them); berth touches no others", short(d.q.ID, 40))
	}
	if !d.q.Human && !gpuAgentRe.MatchString(d.q.Agent) {
		return nil, exitf(ExitUsage, "say who you are: --as project-task")
	}
	b, err := readBook()
	if err != nil {
		return nil, err
	}
	p := b.pod(d.q.ID)
	if p == nil {
		return nil, exitf(ExitUsage, "berth has not made %s; it touches only its own machines", d.q.ID)
	}
	if p.Ended > 0 {
		return nil, fmt.Errorf("%s is gone already: %s", p.ID, p.Why)
	}
	if !d.q.Human && (p.Agent != d.q.Agent || p.Client != d.q.Client) {
		return nil, exitf(ExitUsage, "%s belongs to %s@%s, and you are %s@%s: only the owner may do this (a person can, at a terminal: --human)", p.ID, p.Agent, p.Client, d.q.Agent, d.q.Client)
	}
	return p, nil
}

func (d *gpuDesk) keep(ctx context.Context) (rep gpuReply, err error) {
	if d.q.ForS < 0 || d.q.ForS > int64(gpuKeepMax/time.Second) {
		return rep, exitf(ExitUsage, "--for takes up to 4h at a time (ask again later for more), or 0 to end it")
	}
	p, err := d.mine()
	if err != nil {
		return rep, err
	}
	if p.Deadline > 0 {
		return rep, fmt.Errorf("%s is still starting", p.ID)
	}
	out, err := d.exec(ctx, p.Pod, fmt.Sprintf(`read -r u _ </proc/uptime; echo $((${u%%.*} + %d)) >/run/berth/keep && %s`, d.q.ForS, guardAsk))
	if err != nil {
		return rep, fmt.Errorf("%s was not told: %w", p.ID, err)
	}
	w, ok := parseGuard(out)
	until := time.Now().Add(time.Duration(d.q.ForS) * time.Second)
	if err := withBook(func(b *gpuBook) error {
		if x := b.pod(p.ID); x != nil {
			x.Keep = until.UnixMilli()
			if d.q.ForS == 0 {
				x.Keep = 0
			}
		}
		return nil
	}); err != nil {
		return rep, err
	}
	if d.q.Human {
		journal("%s of %s@%s: kept for %s by %s", p.ID, p.Agent, p.Client, time.Duration(d.q.ForS)*time.Second, d.who())
	}
	if !ok || w.age > gpuSilent {
		d.note("the guard inside %s is silent: only the second layer keeps the time now", p.ID)
	}
	if d.q.ForS == 0 {
		d.note("%s is no longer kept: without work it is deleted %s after the last work", p.ID, time.Duration(p.IdleS)*time.Second)
	} else {
		d.note("%s is kept until %s", p.ID, until.Format("15:04"))
	}
	return d.answer(p.ID, d.moveCap(ctx, p, gpuCap))
}

// pick finds the card somebody means: its full name, or a part that only one name has.
func pick(types []GPUType, want string) (*GPUType, error) {
	bare := func(s string) string {
		return strings.Map(func(r rune) rune {
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				return unicode.ToLower(r)
			}
			return -1
		}, s)
	}
	w := bare(want)
	if w == "" {
		return nil, exitf(ExitUsage, "say which card: --type 'RTX 4090' (berth gpu types)")
	}
	var some []*GPUType
	for i := range types {
		t := &types[i]
		if w == bare(t.ID) || w == bare(t.Name) {
			return t, nil
		}
		if strings.Contains(bare(t.Name), w) || strings.Contains(bare(t.ID), w) {
			some = append(some, t)
		}
	}
	if len(some) == 1 {
		return some[0], nil
	}
	if len(some) == 0 {
		return nil, exitf(ExitUsage, "Runpod has no card %q (berth gpu types --all)", short(want, 40))
	}
	var names []string
	for _, t := range some {
		names = append(names, t.Name)
	}
	return nil, exitf(ExitUsage, "%q can be: %s", short(want, 40), strings.Join(names, ", "))
}

func (q *gpuRequest) check() error {
	switch {
	case !gpuIDRe.MatchString(q.ID) || !gpuPubkeyRe.MatchString(q.Pubkey):
		return exitf(ExitUsage, "bad request")
	case !gpuAgentRe.MatchString(q.Agent):
		return exitf(ExitUsage, "say who you are: --as project-task")
	case q.Count < 1 || q.Count > 64:
		return exitf(ExitUsage, "--count must be positive")
	case q.DiskGB < 5 || q.DiskGB > 4000:
		return exitf(ExitUsage, "--disk takes 5 to 4000 GB")
	case !gpuImageRe.MatchString(q.Image):
		return exitf(ExitUsage, "bad --image")
	case q.IdleS < 120 || q.IdleS > int64(gpuIdle/time.Second):
		return exitf(ExitUsage, "--idle takes 2m to 30m; to live longer: berth gpu keep")
	case q.WaitS < 60 || q.WaitS > 3000: // Runpod's own first limit is an hour
		return exitf(ExitUsage, "--wait takes 1m to 50m")
	case q.Cloud != "auto" && q.Cloud != "secure" && q.Cloud != "community":
		return exitf(ExitUsage, "--cloud takes auto, secure or community")
	}
	return nil
}

func (d *gpuDesk) up(ctx context.Context) (rep gpuReply, err error) {
	q := &d.q
	if err := q.check(); err != nil {
		return rep, err
	}
	types, err := d.types(ctx, q.Count)
	if err != nil {
		return rep, err
	}
	t, err := pick(types, q.Type)
	if err != nil {
		return rep, err
	}
	deals := map[string]GPUDeal{"SECURE": t.Secure, "COMMUNITY": t.Community}
	clouds := []string{"SECURE", "COMMUNITY"}
	if q.Cloud != "auto" {
		clouds = []string{strings.ToUpper(q.Cloud)}
	}
	most := 0
	for _, c := range clouds {
		most = max(most, deals[c].Max)
	}
	if most > 0 && q.Count > most {
		return rep, exitf(ExitUsage, "one machine has %d cards of the type %s at most", most, t.Name)
	}
	clouds = slices.DeleteFunc(clouds, func(c string) bool { return deals[c].Stock == "NONE" })
	if len(clouds) == 0 {
		return rep, exitf(ExitNoRoom, "no %d × %s to be had now (berth gpu types)", q.Count, t.Name)
	}
	left, err := d.balance(ctx)
	if err != nil {
		return rep, err
	}
	if price := deals[clouds[0]].Price * float64(q.Count); left < price {
		return rep, fmt.Errorf("$%.2f are left on the account, and an hour costs $%.2f", left, price)
	}
	now := time.Now()
	p := gpuPod{ID: q.ID, Agent: q.Agent, Client: q.Client, Type: t.Name, Count: q.Count, Image: q.Image, DiskGB: q.DiskGB,
		Cost: deals[clouds[0]].Price * float64(q.Count), IdleS: q.IdleS, Created: now.UnixMilli(), Work: now.UnixMilli(), Status: "PROVISIONING",
		Deadline: now.Add(time.Duration(q.WaitS)*time.Second + 2*time.Minute).UnixMilli()}
	// The book comes first: whatever breaks from here on, the second layer finds the machine.
	if err := withBook(func(b *gpuBook) error {
		if b.pod(p.ID) != nil {
			return errors.New("this ID is taken")
		}
		b.Balance, b.BalanceMS = &left, now.UnixMilli()
		if len(b.live()) == 0 { // nobody had to look until now
			b.Good = now.UnixMilli()
		}
		b.Pods = append(b.Pods, &p)
		return nil
	}); err != nil {
		return rep, err
	}
	journal("%s: %s@%s wants %d × %s", p.ID, p.Agent, p.Client, p.Count, p.Type)
	door, err := d.start(ctx, &p, t, clouds)
	if err == nil { // the time to try ssh is not part of --wait
		err = p.update(func(x *gpuPod) { x.Deadline = time.Now().Add(6 * time.Minute).UnixMilli() })
	}
	if err == nil {
		d.say(gpuReply{Ready: door})
		select {
		case <-d.ok:
		case <-ctx.Done():
			err = exitf(130, "interrupted")
		case <-time.After(5 * time.Minute):
			err = errors.New("nobody said that ssh works")
		}
	}
	var capErr error
	if err == nil {
		if capErr = d.moveCap(context.WithoutCancel(ctx), &p, gpuCap); capErr != nil {
			capErr = fmt.Errorf("Runpod will stop the machine at %s: %w", time.UnixMilli(p.StopAt).Format("15:04"), capErr)
		}
		err = p.update(func(x *gpuPod) {
			now := time.Now().UnixMilli()
			x.Deadline, x.StopAt, x.Status, x.Seen, x.Guard, x.Work = 0, p.StopAt, "RUNNING", now, now, now
		})
	}
	if err != nil {
		if refused(err) && p.Pod == "" { // Runpod made nothing
			return rep, errors.Join(err, withBook(func(b *gpuBook) error {
				b.Pods = slices.DeleteFunc(b.Pods, func(x *gpuPod) bool { return x.ID == p.ID })
				return nil
			}))
		}
		clean, cancel := context.WithTimeout(context.WithoutCancel(ctx), 150*time.Second)
		defer cancel()
		if e := d.remove(clean, p.ID, "it did not start: "+err.Error()); e != nil {
			return rep, fmt.Errorf("%w\n%w\nit still costs money! Try: berth gpu rm %s --as %s; the second layer tries too, and Runpod stops it within an hour", err, e, p.ID, p.Agent)
		}
		d.note("%s is deleted again, nothing goes on costing money", p.ID)
		return rep, err
	}
	journal("%s of %s@%s is ready: %d × %s, $%.2f an hour", p.ID, p.Agent, p.Client, p.Count, p.Type, p.Cost)
	return d.answer(p.ID, capErr)
}

// update changes the record of a new machine, unless the second layer has given it up.
func (p *gpuPod) update(f func(*gpuPod)) error {
	return withBook(func(b *gpuBook) error {
		x := b.pod(p.ID)
		if x == nil || x.Ended > 0 || x.Why != "" {
			return errors.New("the machine was given up meanwhile: it was not ready in time")
		}
		f(x)
		return nil
	})
}

// start rents the machine and waits until sshd and the guard inside work.
func (d *gpuDesk) start(ctx context.Context, p *gpuPod, t *GPUType, clouds []string) (*gpuDoor, error) {
	stop := time.Now().Add(gpuFirstCap)
	gpu := map[string]any{"id": t.ID, "count": p.Count}
	if p.Image == gpuImage && t.Maker == "NVIDIA" {
		gpu["minCudaVersion"] = gpuImageCUDA
	}
	body := map[string]any{
		"name": p.name(), "image": p.Image, "disk": p.DiskGB, "gpu": gpu, "ports": []string{"22/tcp"},
		"entrypoint": []string{"/bin/sh", "-c"}, "cmd": []string{gpuGuard, "berth", fmt.Sprint(p.IdleS)},
		"env":    map[string]string{"PUBLIC_KEY": d.q.Pubkey, "BERTH_GPU": p.ID},
		"stopAt": stop.UTC().Format(time.RFC3339),
		// The end of the guard is the end of the machine, disk included.
		"restarts": map[string]any{"policy": "NEVER", "terminateOnExit": true},
	}
	var s rpPod
	var err error
	for _, c := range clouds {
		body["cloud"] = c
		// Not cut off by Ctrl-C: we want to know the ID of what we rent.
		if err = d.call(context.WithoutCancel(ctx), "POST", "/pods", body, &s); err == nil {
			d.note("%s starts: %d × %s, %d GB of video memory each, %s cloud, $%.2f an hour", p.ID, p.Count, t.Name, t.MemoryGB, strings.ToLower(c), s.Cost)
			break
		}
		if !soldOut(err) {
			break
		}
	}
	if err != nil {
		if soldOut(err) {
			return nil, &ExitError{Code: ExitNoRoom, Err: fmt.Errorf("no %d × %s with these wishes to be had now: %w", p.Count, t.Name, err)}
		}
		return nil, err
	}
	p.Pod, p.Cost, p.Status, p.StopAt = s.ID, s.Cost, s.Status, stop.UnixMilli()
	if err := p.update(func(x *gpuPod) { x.Pod, x.Cost, x.Status, x.StopAt = p.Pod, p.Cost, p.Status, p.StopAt }); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(d.q.WaitS)*time.Second)
	defer cancel()
	told := time.Now()
	for why := "Runpod has not started the image"; ; {
		pause := gpuPause
		if d.low.Load() {
			pause *= 4
		}
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return nil, fmt.Errorf("not ready within %s: %s", time.Duration(d.q.WaitS)*time.Second, why)
			}
			return nil, exitf(130, "interrupted")
		case <-time.After(pause):
		}
		if time.Since(told) > time.Minute {
			d.note("still waiting: %s", why)
			told = time.Now()
		}
		s, err := d.pod(ctx, p.Pod)
		if gone(err) { // a fault of theirs, unless the list says so too
			if all, e := d.pods(ctx); e != nil || p.find(all) != nil {
				continue
			}
		}
		if gone(err) || err == nil && slices.Contains([]string{"EXITED", "ERROR", "TERMINATED"}, s.Status) {
			return nil, errors.New("the machine ended while it was starting: does the image have a shell and run as root?")
		}
		if err != nil || s.SSH.Direct == nil || s.Runtime == nil {
			continue
		}
		out, err := d.exec(ctx, p.Pod, guardAsk+`; echo; cat /etc/ssh/ssh_host_ed25519_key.pub`)
		if err != nil {
			why = "the image runs, and sshd is not there yet"
			continue
		}
		words, key, _ := strings.Cut(out, "ssh-ed25519 ")
		key, _, _ = strings.Cut(strings.TrimSpace(key), " ")
		key = "ssh-ed25519 " + strings.TrimSpace(key)
		if w, ok := parseGuard(words); !ok || w.age > gpuSilent || !gpuPubkeyRe.MatchString(key) || !gpuHostRe.MatchString(s.SSH.Direct.Host) {
			why = "the guard inside does not work yet"
			continue
		}
		return &gpuDoor{Host: s.SSH.Direct.Host, Port: s.SSH.Direct.Port, HostKey: key, Nvidia: t.Maker == "NVIDIA"}, nil
	}
}

// BrokerCaller names the machine a broker command comes from: house.ReachMac sets it from the ssh key
// that was used, so another Mac cannot pass for this one by mistake.
func BrokerCaller(cfg *Config) string { return cmp.Or(os.Getenv(house.CallerEnv), cfg.Client) }
