package client

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// runpod talks to https://docs.runpod.io/api-reference-v2/overview.md. The key of the
// account is read here and goes into the Authorization header, nowhere else.
type runpod struct {
	base, key string
	hc        *http.Client
	low       atomic.Bool // little is left of what the account may ask in a minute, an hour or a day
}

var runpodBase = "https://api.runpod.io/v2"

func runpodKeyPath() string {
	h, _ := os.UserHomeDir()
	return filepath.Join(h, ".config", "runpod", "key")
}

// gpuHome says whether this is the machine with the key of the account.
func gpuHome() bool {
	_, err := os.Stat(runpodKeyPath())
	return err == nil
}

func openRunpod() (*runpod, error) {
	p := runpodKeyPath()
	st, err := os.Stat(p)
	if err != nil {
		return nil, errors.New("the key of the Runpod account is not on this machine")
	}
	if st.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("others can read the key of the Runpod account: chmod 600 %s", p)
	}
	b, err := os.ReadFile(p)
	key := strings.TrimSpace(string(b))
	if err != nil || key == "" || strings.ContainsAny(key, " \r\n\t") {
		return nil, fmt.Errorf("%s does not hold one key", p)
	}
	return &runpod{base: runpodBase, key: key, hc: &http.Client{Timeout: 40 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

// runpodError is a clear answer. Any other error of a call means that nobody knows whether
// it was carried out.
type runpodError struct {
	Status int
	Detail string
}

func (e *runpodError) Error() string { return fmt.Sprintf("Runpod: %s (%d)", e.Detail, e.Status) }

func refused(err error) bool {
	var e *runpodError
	return errors.As(err, &e) && e.Status >= 400 && e.Status < 500 && e.Status != 408
}

func gone(err error) bool {
	var e *runpodError
	return errors.As(err, &e) && e.Status == 404
}

// soldOut is a refusal for want of machines, which has no code of its own.
func soldOut(err error) bool {
	var e *runpodError
	return errors.As(err, &e) && strings.Contains(strings.ToLower(e.Detail), "instances available")
}

func (r *runpod) call(ctx context.Context, method, path string, in, out any) error {
	if strings.HasSuffix(path, "/") || strings.Contains(path, "//") {
		return errors.New("berth lost the ID of a machine") // never ask about all of them instead
	}
	for try := 0; ; try++ {
		wait, err := r.once(ctx, method, path, in, out)
		var e *runpodError
		// A 429 was not carried out, so every request may be sent again.
		if try >= 3 || !errors.As(err, &e) || e.Status != 429 {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}
	}
}

func (r *runpod) once(ctx context.Context, method, path string, in, out any) (time.Duration, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	q, err := http.NewRequestWithContext(ctx, method, r.base+path, body)
	if err != nil {
		return 0, err
	}
	q.Header.Set("Authorization", "Bearer "+r.key)
	q.Header.Set("User-Agent", "berth")
	if in != nil {
		q.Header.Set("Content-Type", "application/json")
	}
	res, err := r.hc.Do(q)
	if err != nil {
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, fmt.Errorf("Runpod does not answer: %w", err)
	}
	defer res.Body.Close()
	r.low.Store(scarce(res.Header))
	b, err := io.ReadAll(io.LimitReader(res.Body, 16<<20))
	if err != nil {
		return 0, fmt.Errorf("Runpod does not answer: %w", err)
	}
	if res.StatusCode/100 != 2 {
		var p struct {
			Title, Detail string
			Errors        []string
		}
		_ = json.Unmarshal(b, &p)
		s := strings.Join(append([]string{cmp.Or(p.Detail, p.Title, http.StatusText(res.StatusCode))}, p.Errors...), "; ")
		after, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		return time.Duration(min(max(after, 2), 20)) * time.Second, &runpodError{res.StatusCode, short(runpodKeyRe.ReplaceAllString(strings.ReplaceAll(s, r.key, "<key>"), "<key>"), 300)}
	}
	if out == nil {
		return 0, nil
	}
	if err := json.Unmarshal(b, out); err != nil {
		return 0, fmt.Errorf("Runpod gave an unreadable answer: %w", err)
	}
	return 0, nil
}

var (
	runpodKeyRe  = regexp.MustCompile(`rpa_[A-Za-z0-9]+`)
	runpodLeftRe = regexp.MustCompile(`"(\w+)";[rq]=(\d+)`)
)

// scarce says whether less than a fifth is left of any limit. The headers look like
// "minute";r=178;t=41, "hour";r=6680;t=341 and, for the whole, "minute";q=180;w=60.
func scarce(h http.Header) bool {
	whole := map[string]int{}
	for _, m := range runpodLeftRe.FindAllStringSubmatch(h.Get("RateLimit-Policy"), -1) {
		whole[m[1]], _ = strconv.Atoi(m[2])
	}
	for _, m := range runpodLeftRe.FindAllStringSubmatch(h.Get("RateLimit"), -1) {
		if left, err := strconv.Atoi(m[2]); err == nil && left*5 < whole[m[1]] {
			return true
		}
	}
	return false
}

// rpPod is what we read of a Runpod machine ("pod").
type rpPod struct {
	ID     string  `json:"id"`
	Name   string  `json:"name"`
	Status string  `json:"status"`
	Cost   float64 `json:"cost"`
	StopAt string  `json:"stopAt"`
	SSH    struct {
		Direct *struct {
			Host string `json:"host"`
			Port int    `json:"port"`
		} `json:"direct"`
	} `json:"ssh"`
	Runtime *struct {
		GPUs []struct {
			Util int `json:"util"`
		} `json:"gpus"`
		CPU struct {
			Util int `json:"util"`
		} `json:"cpu"`
	} `json:"runtime"`
}

func (r *runpod) pod(ctx context.Context, id string) (*rpPod, error) {
	p := &rpPod{}
	return p, r.call(ctx, "GET", "/pods/"+url.PathEscape(id), nil, p)
}

// pods lists every machine of the account. The list has no SSH.Direct and no Runtime.
func (r *runpod) pods(ctx context.Context) (all []rpPod, err error) {
	for path := "/pods?limit=1000"; ; {
		var l struct {
			Pods       []rpPod
			Pagination struct {
				HasNextPage bool
				NextCursor  string
			}
		}
		if err := r.call(ctx, "GET", path, nil, &l); err != nil {
			return nil, err
		}
		all = append(all, l.Pods...)
		if !l.Pagination.HasNextPage || l.Pagination.NextCursor == "" { // an empty cursor is refused
			return all, nil
		}
		path = "/pods?limit=1000&cursor=" + url.QueryEscape(l.Pagination.NextCursor)
	}
}

// find picks a machine of the book from the list: by its ID, or by its name when the ID was lost.
func (p *gpuPod) find(all []rpPod) *rpPod {
	i := slices.IndexFunc(all, func(s rpPod) bool { return s.ID == p.Pod || p.Pod == "" && s.Name == p.name() })
	if i < 0 {
		return nil
	}
	return &all[i]
}

// exec runs a command in the machine, through Runpod and without ssh.
func (r *runpod) exec(ctx context.Context, id, script string) (string, error) {
	var out struct {
		Stdout   string
		ExitCode *int
	}
	err := r.call(ctx, "POST", "/pods/"+url.PathEscape(id)+"/exec", map[string]any{"command": []string{"/bin/sh", "-c", script}, "timeoutSeconds": 15}, &out)
	if err == nil && (out.ExitCode == nil || *out.ExitCode != 0) {
		err = errors.New("the command inside the machine failed")
	}
	return out.Stdout, err
}

func (r *runpod) balance(ctx context.Context) (float64, error) {
	var b struct{ BalanceAmount float64 }
	return b.BalanceAmount, r.call(ctx, "GET", "/billing/balance", nil, &b)
}

// GPUType is one line of `berth gpu types`.
type GPUType struct {
	ID        string  `json:"id"`
	Name      string  `json:"name"`
	Maker     string  `json:"maker"`
	MemoryGB  int     `json:"memory_gb"`
	Secure    GPUDeal `json:"secure"`
	Community GPUDeal `json:"community"`
}

// GPUDeal is what one of the two clouds asks for a card and how many it has.
type GPUDeal struct {
	Price float64 `json:"price"` // for one card, an hour
	Stock string  `json:"stock"` // NONE, LOW, MEDIUM, HIGH
	Max   int     `json:"max"`   // cards in one machine
}

func (r *runpod) types(ctx context.Context, count int) ([]GPUType, error) {
	type gpu struct {
		ID, Name, Manufacturer, Availability string
		Memory                               int
		Secure, Community                    bool
		Price                                struct{ Secure, Community float64 }
		MaxCount                             struct{ Secure, Community int }
	}
	type list struct{ Gpus []gpu }
	ask := func(cloud string) (l list, err error) {
		return l, r.call(ctx, "GET", fmt.Sprintf("/catalog/gpus?include=AVAILABILITY&product=POD&count=%d&cloud=%s", count, cloud), nil, &l)
	}
	secure, err := ask("SECURE")
	if err != nil {
		return nil, err
	}
	community, err := ask("COMMUNITY")
	if err != nil {
		return nil, err
	}
	stock := map[string]string{}
	for _, g := range community.Gpus {
		stock[g.ID] = g.Availability
	}
	var out []GPUType
	for _, g := range secure.Gpus {
		t := GPUType{ID: g.ID, Name: g.Name, Maker: g.Manufacturer, MemoryGB: g.Memory, Secure: GPUDeal{Stock: "NONE"}, Community: GPUDeal{Stock: "NONE"}}
		if g.Secure {
			t.Secure = GPUDeal{g.Price.Secure, cmp.Or(g.Availability, "NONE"), g.MaxCount.Secure}
		}
		if g.Community {
			t.Community = GPUDeal{g.Price.Community, cmp.Or(stock[g.ID], "NONE"), g.MaxCount.Community}
		}
		if g.Memory > 0 && (g.Secure || g.Community) {
			out = append(out, t)
		}
	}
	return out, nil
}
