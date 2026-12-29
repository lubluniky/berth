package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/box"
	"github.com/lubluniky/berth/internal/client"
)

// serverMain handles the commands that only exist on a server.
func serverMain(cmd string, args []string) (bool, error) {
	if os.Args[0] == agent.ConmonPath {
		return true, agent.Conmon()
	}
	if strings.HasPrefix(cmd, "box-") {
		os.Exit(box.Main(append([]string{cmd}, args...)))
	}
	switch cmd {
	case "agent":
		return true, agent.Main()
	case agent.TakeCommand:
		return true, agent.CheckHandover()
	case "gate":
		return true, gate()
	case "setup":
		var o agent.SetupOptions
		f := flag.NewFlagSet("setup", flag.ExitOnError)
		f.StringVar(&o.Name, "name", "", "")
		f.StringVar(&o.Class, "class", "", "")
		f.IntVar(&o.CPU, "cpu", 0, "")
		f.Var((*memFlag)(&o.MemMB), "mem", "")
		f.IntVar(&o.Disk, "disk", 0, "")
		f.IntVar(&o.Port, "port", 0, "")
		f.BoolVar(&o.NoTailscale, "no-tailscale", false, "")
		f.BoolVar(&o.InstallTailscale, "tailscale", false, "")
		f.StringVar(&o.LoginServer, "login-server", "", "")
		f.StringVar(&o.AuthKeyFile, "auth-key-file", "", "")
		f.BoolVar(&o.Force, "force", false, "")
		f.Var((*listFlag)(&o.Images), "image", "")
		f.Func("peer", "", func(s string) error {
			p := strings.SplitN(s, "=", 3)
			if len(p) != 3 || p[0] == "" || p[1] == "" || p[2] == "" {
				return errors.New("want name=node=login")
			}
			o.Peers = append(o.Peers, agent.Peer{Name: p[0], Node: p[1], Login: p[2]})
			return nil
		})
		_ = f.Parse(args)
		res, err := agent.Setup(o)
		if err != nil {
			return true, err
		}
		return true, json.NewEncoder(os.Stdout).Encode(res)
	case "teardown":
		f := flag.NewFlagSet("teardown", flag.ExitOnError)
		force := f.Bool("force", false, "stop running tasks")
		keep := f.Bool("keep-packages", false, "leave podman and the rest installed")
		name := f.String("name", "", "refuse if the server is set up under another name")
		_ = f.Parse(args)
		if err := agent.Teardown(*name, *force, *keep); err != nil {
			return true, err
		}
		fmt.Println("everything berth put here is gone")
		return true, nil
	}
	return false, nil
}

// gate joins stdin and stdout to the agent's socket, for access through ssh.
func gate() error {
	c, err := net.Dial("unix", agent.SocketPath)
	if err != nil {
		return errors.New("the agent does not run on this server")
	}
	// Tells the client that what follows is the agent, not a login banner or an error.
	fmt.Println(client.GateHello)
	go func() {
		_, _ = io.Copy(c, os.Stdin)
		_ = c.(*net.UnixConn).CloseWrite()
	}()
	_, err = io.Copy(os.Stdout, c)
	return err
}
