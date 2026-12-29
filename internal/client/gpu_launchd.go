package client

import (
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/lubluniky/berth/internal/agent"
	"github.com/lubluniky/berth/internal/house"
)

const gpuLabel = house.Label + ".gpu-watch"

var launchctl = func(ctx context.Context, args ...string) error {
	if out, err := exec.CommandContext(ctx, "launchctl", args...).CombinedOutput(); err != nil {
		return fmt.Errorf("launchctl %s: %s", args[0], cmp.Or(short(strings.TrimSpace(string(out)), 200), err.Error()))
	}
	return nil
}

// watchPlist describes `berth gpu watch` to launchd. The key of the account is not in it: the
// program reads that itself.
func watchPlist(self string) []byte {
	home, _ := os.UserHomeDir()
	x := func(s string) string {
		var b bytes.Buffer
		_ = xml.EscapeText(&b, []byte(s))
		return "<string>" + b.String() + "</string>"
	}
	env := "<key>PATH</key>" + x(home+"/.local/bin:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin") // for on-warning
	if d := os.Getenv("BERTH_CONFIG_DIR"); d != "" {
		env += "<key>BERTH_CONFIG_DIR</key>" + x(d)
	}
	log := x(filepath.Join(gpuDir(), "watch.log"))
	return []byte(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
	<key>Label</key>` + x(gpuLabel) + `
	<key>ProgramArguments</key><array>` + x(self) + `<string>gpu</string><string>watch</string></array>
	<key>EnvironmentVariables</key><dict>` + env + `</dict>
	<key>RunAtLoad</key><true/>
	<key>KeepAlive</key><true/>
	<key>ThrottleInterval</key><integer>30</integer>
	<key>StandardOutPath</key>` + log + `
	<key>StandardErrorPath</key>` + log + `
</dict></plist>
`)
}

// watching says whether a second layer runs on this machine now.
func watching() bool {
	done, err := lockFile("watch.lock", syscall.LOCK_EX|syscall.LOCK_NB)
	if err == nil {
		done()
	}
	return errors.Is(err, syscall.EWOULDBLOCK)
}

// GPULaunchd hands the second layer over to launchd, or takes it back.
func GPULaunchd(ctx context.Context, install bool) error {
	if runtime.GOOS != "darwin" {
		return errors.New("launchd is only on a Mac")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	plist := filepath.Join(home, "Library", "LaunchAgents", gpuLabel+".plist")
	user := fmt.Sprintf("gui/%d", os.Getuid())
	if install {
		if _, err := openRunpod(); err != nil {
			return err
		}
	}
	// An old one goes first; that there is none is no error.
	_ = launchctl(ctx, "bootout", user+"/"+gpuLabel)
	until := func(on bool) bool {
		for end := time.Now().Add(10 * time.Second); watching() != on; time.Sleep(200 * time.Millisecond) {
			if time.Now().After(end) || ctx.Err() != nil {
				return false
			}
		}
		return true
	}
	if !until(false) {
		return errors.New("a berth gpu watch that launchd did not start is running: end it first")
	}
	if !install {
		if err := os.Remove(plist); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		note("the second layer is off: only the guards inside delete idle GPU machines now")
		return nil
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	if _, err := agent.WriteFileAtomic(plist, watchPlist(self), 0o600); err != nil {
		return err
	}
	// The old one has ended, but launchd forgets its name only a moment later and refuses
	// the new one until then.
	for end := time.Now().Add(15 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		if err := launchctl(ctx, "bootstrap", user, plist); err == nil {
			break
		} else if time.Now().After(end) || ctx.Err() != nil {
			return fmt.Errorf("the second layer does NOT run now, repeat this command: %w", err)
		}
	}
	if !until(true) {
		return fmt.Errorf("launchd has it, but it does not run: see %s", filepath.Join(gpuDir(), "watch.log"))
	}
	note("the second layer runs, and launchd keeps it running: %s. After an update of berth, install it again", plist)
	return nil
}
