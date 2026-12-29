package agent

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// From a server with podman 4.9.3: a box that runs, and one whose podman was killed.
const (
	liveLayer = "d9056fe945e31473862d9a65e03cd64ab654c3e675a0c67d6b4d4e2ede5917a4"
	leftLayer = "cc9004eb3194a1193ccdb70efde1ac26eaa291b01204ad5ec5b6a1921d64450b"
	layerRoot = "/var/lib/berth/pool/storage/overlay/"
	realInfo  = `612 180 7:0 /storage/overlay /var/lib/berth/pool/storage/overlay rw,nosuid,noatime - xfs /dev/loop0 rw,inode64,logbufs=8,logbsize=256k,prjquota
2339 180 0:253 / /var/lib/berth/pool/storage/overlay-containers/bb763ec940b4d7276096b139eb17c89408f84a43b9989f80a32766093f57fd53/userdata/shm rw,nosuid,nodev,noexec,relatime shared:797 - tmpfs shm rw,size=131072k,inode64
2416 612 0:254 / ` + layerRoot + liveLayer + `/merged rw,relatime - overlay overlay rw,lowerdir=` + layerRoot + liveLayer + `/mapped/0/l/2CIVB5IBWDSSL634DBD7XDULJW:` + layerRoot + liveLayer + `/mapped/0/l/WTXMKI4HAO26YJJMFIOSL6EHEV,upperdir=` + layerRoot + liveLayer + `/diff,workdir=` + layerRoot + liveLayer + `/work,uuid=on,nouserxattr
884 280 7:0 /storage/overlay ` + layerRoot + leftLayer + `/mapped/0 rw,nosuid,noatime,idmapped - xfs /dev/loop0 rw,inode64,logbufs=8,logbsize=256k,prjquota
`
)

func TestOnlyALeftDoorIsFound(t *testing.T) {
	if got := pointsBelow(realInfo, layerRoot+liveLayer+"/mapped"); got != nil {
		t.Fatalf("a running box would lose its layers: %v", got)
	}
	if got := pointsBelow(realInfo, layerRoot+leftLayer+"/mapped"); !slices.Equal(got, []string{layerRoot + leftLayer + "/mapped/0"}) {
		t.Fatal(got)
	}
	if got := pointsBelow(realInfo, layerRoot+leftLayer[:20]); got != nil {
		t.Fatalf("part of a name: %v", got)
	}
}

func TestLayersOfContainers(t *testing.T) {
	d := t.TempDir()
	if l, err := layersOf(d); err != nil || l != nil {
		t.Fatal(l, err) // nothing was ever created
	}
	write := func(name, s string) {
		_ = os.MkdirAll(filepath.Join(d, "overlay-containers"), 0o700)
		if err := os.WriteFile(filepath.Join(d, "overlay-containers", name), []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("containers.json", `[{"id":"a","names":["berth-one"],"layer":"L1"},{"id":"b","names":["berth-one-more"],"layer":"L2"}]`)
	write("volatile-containers.json", `[{"id":"c","names":["berth-three"],"layer":"L3"}]`)
	for _, c := range []struct{ names, want []string }{{[]string{"berth-one"}, []string{"L1"}}, {[]string{"berth-three"}, []string{"L3"}}, {[]string{"berth-gone"}, nil}, {nil, []string{"L1", "L2", "L3"}}} {
		if got, err := layersOf(d, c.names...); err != nil || !slices.Equal(got, c.want) {
			t.Errorf("%v: %v %v", c.names, got, err)
		}
	}
	write("containers.json", `[{"id":`)
	if _, err := layersOf(d, "berth-three"); err == nil {
		t.Fatal("notes that cannot be read must stop the removal")
	}
}
