package agent

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// A task has its own user ids. To show it the image under them, podman mounts its whole
// directory of layers inside the layer of the new container, at mapped/0, and unmounts it a
// moment later. A podman that is killed in between leaves this door open, and podman rm,
// which deletes the layer with all that is in it, goes through and deletes every image.

const storeDir = PoolDir + "/storage"

// shutDoors goes before every command that removes containers: the named ones, or all. If
// it fails nothing may be removed, garbage is better than a server without images.
func shutDoors(names ...string) error {
	layers, err := layersOf(storeDir, names...)
	if err != nil {
		return fmt.Errorf("nothing is removed, the layers of podman are not known: %w", err)
	}
	for _, l := range layers {
		dir := filepath.Join(storeDir, "overlay", l, "mapped")
		for try := 0; ; try++ {
			open, err := mountsBelow(dir)
			if err != nil {
				return fmt.Errorf("nothing is removed, the mounts are not known: %w", err)
			}
			if len(open) == 0 {
				break
			}
			if try == 3 {
				return fmt.Errorf("nothing is removed, the images are still mounted at %s", open[0])
			}
			for _, m := range slices.Backward(open) {
				log.Printf("unmounting %s, left by a podman that was cut off (%v)", m, syscall.Unmount(m, syscall.MNT_DETACH))
			}
		}
	}
	return nil
}

// layersOf reads in podman's store which layers the named containers have, or all of them.
func layersOf(store string, names ...string) (layers []string, err error) {
	for _, f := range []string{"containers.json", "volatile-containers.json"} {
		b, err := os.ReadFile(filepath.Join(store, "overlay-containers", f))
		if errors.Is(err, os.ErrNotExist) || err == nil && len(b) == 0 {
			continue
		} else if err != nil {
			return nil, err
		}
		var all []struct {
			Names []string `json:"names"`
			Layer string   `json:"layer"`
		}
		if err := json.Unmarshal(b, &all); err != nil {
			return nil, fmt.Errorf("%s: %w", f, err)
		}
		for _, c := range all {
			if c.Layer != "" && (len(names) == 0 || slices.ContainsFunc(c.Names, func(n string) bool { return slices.Contains(names, n) })) {
				layers = append(layers, c.Layer)
			}
		}
	}
	return layers, nil
}

func mountsBelow(dir string) ([]string, error) {
	b, err := os.ReadFile("/proc/self/mountinfo")
	return pointsBelow(string(b), dir), err
}

// pointsBelow looks at the fifth field only, the mount point: the options of a healthy
// container name its door too, long after it was shut.
func pointsBelow(mountinfo, dir string) (l []string) {
	for m := range strings.Lines(mountinfo) {
		if f := strings.Fields(m); len(f) > 4 && strings.HasPrefix(f[4], dir+"/") {
			l = append(l, f[4])
		}
	}
	return
}
