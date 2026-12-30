package client

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"net/url"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/api"
)

// Conn talks to one server's agent.
type Conn struct {
	Server   Server
	Client   string
	hc       *http.Client
	holder   string             // in whose name it asks, see api.HolderHeader
	gone     context.Context    // ends with Close
	stop     context.CancelFunc // gives up the dials, and no new one begins
	dials    *sync.WaitGroup
	eofPause time.Duration // before following an empty stream again
}

func Dial(s Server, client string) *Conn {
	gone, stop := context.WithCancel(context.Background())
	var mu sync.Mutex // a dial begins before the end or not at all: Add must not meet Wait
	dials := &sync.WaitGroup{}
	dial := dialShell
	t := &http.Transport{MaxIdleConnsPerHost: 4, IdleConnTimeout: 60 * time.Second, ExpectContinueTimeout: time.Minute, DisableCompression: true, Proxy: nil}
	if s.Addr != "" && !(s.UseShell && len(s.Shell) > 0) {
		d := net.Dialer{Timeout: 5 * time.Second, KeepAliveConfig: net.KeepAliveConfig{Enable: true, Idle: 10 * time.Second, Interval: 5 * time.Second, Count: 4}}
		dial = func(ctx context.Context, _ []string) (net.Conn, error) {
			own, err := tailnetOf(ctx, s.Addr)
			if err != nil {
				return nil, fmt.Errorf("%w: nothing was sent", err)
			}
			c, err := d.DialContext(ctx, "tcp", s.Addr)
			if err == nil && own != nil && !leavesFrom(c, own) { // Tailscale went off in between
				c.Close()
				return nil, errors.New("the connection did not go through Tailscale: nothing was sent")
			}
			return c, err
		}
	}
	t.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
		mu.Lock()
		if gone.Err() != nil {
			mu.Unlock()
			return nil, errors.New("the connection is closed")
		}
		// The transport goes on with a dial that nobody waits for any more.
		dials.Add(1)
		mu.Unlock()
		defer dials.Done()
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(gone, cancel)()
		return dial(ctx, s.Shell)
	}
	end := func() { mu.Lock(); defer mu.Unlock(); stop() }
	return &Conn{Server: s, Client: client, hc: &http.Client{Transport: t}, gone: gone, stop: end, dials: dials, eofPause: 500 * time.Millisecond}
}

// Both are replaced by tests.
var (
	askTailscale = tailscaleStatus
	thisVery     = netip.Addr.IsLoopback // needs no Tailscale
)

// question is one question to the Tailscale of this machine.
type question struct {
	done chan struct{}
	at   time.Time
	st   *tsStatus
	err  error
}

var lastAsked struct {
	sync.Mutex
	q *question
}

// tailscaleNow is what the Tailscale of this machine says, at most a second old. All who ask
// at the same time share one question and its answer, a failure too; nobody gets a failure
// from before. The question goes on when somebody gives up waiting for it.
func tailscaleNow(ctx context.Context) (*tsStatus, error) {
	lastAsked.Lock()
	q := lastAsked.q
	if q != nil {
		select {
		case <-q.done:
			if age := time.Since(q.at); q.err != nil || age < 0 || age > time.Second {
				q = nil
			}
		default:
		}
	}
	if q == nil {
		q = &question{done: make(chan struct{})}
		lastAsked.q = q
		ask := askTailscale
		go func() {
			q.st, q.err = ask(context.WithoutCancel(ctx))
			q.at = time.Now().Round(0) // the other clock of a Mac stands still while it sleeps
			close(q.done)
		}()
	}
	lastAsked.Unlock()
	select {
	case <-q.done:
		return q.st, q.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// tailnetOf makes sure that the Tailscale of this machine is connected and knows a machine with
// the address of a server, and returns the addresses it has given to this one. The range
// 100.64.0.0/10 is not Tailscale's alone: while it is off, such an address goes to the router
// like any other, some networks hand out addresses of the same range, and whoever answers
// there could take the tree and say "exit 0". Nothing for an address of this very machine.
func tailnetOf(ctx context.Context, addr string) ([]netip.Addr, error) {
	to, err := netip.ParseAddrPort(addr)
	if err != nil {
		return nil, fmt.Errorf("%q is no address of a server", addr)
	}
	ip := to.Addr().Unmap()
	if thisVery(ip) {
		return nil, nil
	}
	st, err := tailscaleNow(ctx)
	if err != nil {
		return nil, fmt.Errorf("cannot ask Tailscale on this machine who has the address %s (%w)", ip, err)
	}
	if st.BackendState != "Running" || st.Self == nil || len(st.Self.TailscaleIPs) == 0 {
		return nil, errors.New("Tailscale is not connected on this machine")
	}
	for _, n := range st.Peer {
		if n != nil && slices.Contains(n.TailscaleIPs, ip) {
			return st.Self.TailscaleIPs, nil
		}
	}
	if slices.Contains(st.Self.TailscaleIPs, ip) {
		return st.Self.TailscaleIPs, nil
	}
	return nil, fmt.Errorf("the tailnet of this machine has nobody with the address %s", ip)
}

// leavesFrom says whether a connection starts at one of these addresses of this machine.
func leavesFrom(c net.Conn, own []netip.Addr) bool {
	from, ok := c.LocalAddr().(*net.TCPAddr)
	return ok && slices.Contains(own, from.AddrPort().Addr().Unmap())
}

// as is the same connection for requests in the name of a holder.
func (c *Conn) as(holder string) *Conn {
	n := *c
	n.holder = holder
	return &n
}

// Close also gives up a connection that is still being made.
func (c *Conn) Close() {
	c.stop()
	done := make(chan struct{})
	go func() { c.dials.Wait(); close(done) }()
	select { // so that no ssh outlives this process
	case <-done:
	case <-time.After(500 * time.Millisecond):
	}
	c.hc.CloseIdleConnections()
}

// ErrLink wraps every failure to reach the agent, as opposed to an answer from it.
var ErrLink = errors.New("no link")

// whenAsked is a func() in the context of a request. Its body goes off when the server begins to
// read it, and the func is called then. That is the way of HTTP for "Expect: 100-continue"; a
// server of Go says it by itself.
type whenAsked struct{}

func (c *Conn) do(ctx context.Context, method, path string, body io.Reader) (*http.Response, error) {
	asked, _ := ctx.Value(whenAsked{}).(func())
	if asked != nil {
		ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{Got100Continue: asked})
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+c.Server.Name+path, body)
	if err != nil {
		return nil, err
	}
	if asked != nil {
		req.Header.Set("Expect", "100-continue")
	}
	req.Header.Set(api.Header, "1")
	req.Header.Set(api.ClientHeader, c.Client)
	if c.holder != "" {
		req.Header.Set(api.HolderHeader, c.holder)
	}
	res, err := c.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil && errors.Is(ctx.Err(), context.Canceled) {
			return nil, ctx.Err()
		}
		var op *net.OpError
		msg := err.Error()
		var ue *url.Error
		if errors.As(err, &op) && op.Err != nil {
			msg = op.Err.Error()
		} else if errors.As(err, &ue) {
			msg = ue.Err.Error()
		}
		return nil, fmt.Errorf("%w to %s: %s", ErrLink, c.Server.Name, msg)
	}
	if res.StatusCode != 200 {
		defer res.Body.Close()
		f := &api.Fail{}
		if json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(f) != nil || f.Msg == "" {
			if res.StatusCode == http.StatusNotFound { // the agent has no such path
				return nil, api.Failf("unsupported", "the agent on %s is too old for this: berth server add %s --update", c.Server.Name, c.Server.Name)
			}
			return nil, fmt.Errorf("%s answered %s", c.Server.Name, res.Status)
		}
		return nil, f
	}
	return res, nil
}

// Call sends one JSON request. timeout covers the whole exchange.
func (c *Conn) Call(ctx context.Context, timeout time.Duration, method, path string, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	res, err := c.do(ctx, method, path, body)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if out == nil {
		_, err = io.Copy(io.Discard, res.Body)
		return err
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 32<<20)).Decode(out); err != nil {
		return fmt.Errorf("%w to %s: %v", ErrLink, c.Server.Name, err)
	}
	return nil
}

func (c *Conn) bye(ctx context.Context, timeout time.Duration, path string) error {
	return c.insist(ctx, timeout, "DELETE", path, nil)
}

// insist is for what may be said twice. The server closes a connection that was opened and not
// used. What is sent over it at that moment gets no answer, and the transport reports that.
func (c *Conn) insist(ctx context.Context, timeout time.Duration, method, path string, out any) error {
	for try := 1; ; try++ {
		at := time.Now()
		err := c.Call(ctx, timeout, method, path, nil, out)
		if try == 3 || !errors.Is(err, ErrLink) || ctx.Err() != nil || time.Since(at) > 2*time.Second {
			return err
		}
	}
}

func (c *Conn) Status(ctx context.Context, timeout time.Duration, cacheKey string) (*api.ServerStatus, error) {
	s := &api.ServerStatus{}
	return s, c.Call(ctx, timeout, "GET", "/v1/status?cache="+cacheKey, nil, s)
}

// StatusSince also brings the record of the load after the moment that an earlier answer
// named in TracksNext, or all of it. An old agent leaves it out.
func (c *Conn) StatusSince(ctx context.Context, timeout time.Duration, moment string) (*api.ServerStatus, error) {
	s := &api.ServerStatus{}
	return s, c.Call(ctx, timeout, "GET", "/v1/status?tracks="+url.QueryEscape(cmp.Or(moment, "all")), nil, s)
}

// ---- connection through a command such as ssh ----

type pipeConn struct {
	io.Reader
	io.WriteCloser
	cmd  *exec.Cmd
	once sync.Once
	errb *bytes.Buffer
}

const gateCommand = "if [ \"$(id -u)\" = 0 ]; then exec /usr/local/bin/berth gate; else exec sudo -n /usr/local/bin/berth gate; fi"

func dialShell(ctx context.Context, shell []string) (net.Conn, error) {
	cmd := exec.Command(shell[0], append(append([]string{}, shell[1:]...), gateCommand)...)
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	p := &pipeConn{Reader: out, WriteCloser: in, cmd: cmd, errb: &bytes.Buffer{}}
	cmd.Stderr = &limited{b: p.errb}
	// A Ctrl-C in the terminal goes to everybody in the group of the foreground. It must not
	// end the connection through which we still have to say what we want ended.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 500 * time.Millisecond // a child of ssh may hold the pipes for long
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	br := bufio.NewReader(out)
	p.Reader = br
	t := time.AfterFunc(12*time.Second, func() { _ = cmd.Process.Kill() })
	defer t.Stop()
	defer context.AfterFunc(ctx, func() { _ = cmd.Process.Kill() })()
	var said []string
	for {
		l, err := br.ReadString('\n')
		if strings.TrimSpace(l) == GateHello {
			return p, nil
		}
		if l = strings.TrimSpace(l); l != "" && len(said) < 5 {
			said = append(said, l)
		}
		if err != nil {
			p.Close()
			if s := strings.TrimSpace(p.errb.String()); s != "" {
				said = append(said, strings.ReplaceAll(s, "\n", "; "))
			}
			return nil, errors.New(short(strings.Join(said, "; "), 200))
		}
	}
}

// GateHello is the first line `berth gate` prints.
const GateHello = "BERTH-GATE-1"

func (p *pipeConn) Read(b []byte) (int, error) {
	n, err := p.Reader.Read(b)
	if err != nil && n == 0 {
		p.Close()
		if s := strings.TrimSpace(p.errb.String()); s != "" {
			err = errors.New(strings.ReplaceAll(s, "\n", "; "))
		}
	}
	return n, err
}

func (p *pipeConn) Close() error {
	p.once.Do(func() {
		p.WriteCloser.Close()
		t := time.AfterFunc(500*time.Millisecond, func() { _ = p.cmd.Process.Kill() })
		_ = p.cmd.Wait()
		t.Stop()
	})
	return nil
}

type shellAddr struct{}

func (shellAddr) Network() string { return "shell" }
func (shellAddr) String() string  { return "shell" }

func (p *pipeConn) LocalAddr() net.Addr              { return shellAddr{} }
func (p *pipeConn) RemoteAddr() net.Addr             { return shellAddr{} }
func (p *pipeConn) SetDeadline(time.Time) error      { return nil }
func (p *pipeConn) SetReadDeadline(time.Time) error  { return nil }
func (p *pipeConn) SetWriteDeadline(time.Time) error { return nil }

type limited struct{ b *bytes.Buffer }

func (l *limited) Write(p []byte) (int, error) {
	if l.b.Len() < 2000 {
		l.b.Write(p)
	}
	return len(p), nil
}

// each runs f for every server at once.
func each(servers []Server, f func(i int, s Server)) {
	var wg sync.WaitGroup
	for i, s := range servers {
		wg.Go(func() { f(i, s) })
	}
	wg.Wait()
}
