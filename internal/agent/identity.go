package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"
)

// Identifier tells who is on the other end of a connection. The rest of the agent does
// not know how: tests use a fake one, servers ask tailscaled.
type Identifier interface {
	Identify(ctx context.Context, remote string) (peer string, err error)
}

// Tailscale asks the local tailscaled which node owns an address.
type Tailscale struct {
	Socket string
	Peers  []Peer
}

const TailscaledSocket = "/var/run/tailscale/tailscaled.sock"

// TailscaleClient talks to tailscaled's local API.
func TailscaleClient(socket string) *http.Client {
	return &http.Client{Timeout: 4 * time.Second, Transport: &http.Transport{
		MaxIdleConns: 4, IdleConnTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		}}}
}

func (t *Tailscale) Identify(ctx context.Context, remote string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", "http://local-tailscaled.sock/localapi/v0/whois?addr="+url.QueryEscape(remote), nil)
	if err != nil {
		return "", err
	}
	c := TailscaleClient(t.Socket)
	defer c.CloseIdleConnections()
	res, err := c.Do(req)
	if err != nil {
		return "", errors.New("tailscaled does not answer")
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return "", fmt.Errorf("tailscaled does not know this address (%s)", res.Status)
	}
	var who struct {
		Node *struct {
			StableID string
			Name     string
			Tags     []string
		}
		UserProfile *struct{ LoginName string }
	}
	if err := json.NewDecoder(res.Body).Decode(&who); err != nil {
		return "", errors.New("tailscaled gave an unreadable answer")
	}
	if who.Node == nil || who.Node.StableID == "" || who.UserProfile == nil {
		return "", errors.New("tailscaled does not know this address")
	}
	for _, p := range t.Peers {
		// Both the machine and its owner must match; a tagged node has no owner.
		if p.Node != "" && p.Node == who.Node.StableID && len(who.Node.Tags) == 0 && p.Login != "" && p.Login == who.UserProfile.LoginName {
			return p.Name, nil
		}
	}
	return "", fmt.Errorf("machine %s (%s) is not on this server's list", who.Node.Name, who.Node.StableID)
}
