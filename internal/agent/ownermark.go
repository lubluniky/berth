package agent

import (
	"cmp"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/lubluniky/berth/internal/api"
)

// Each of these is a file of its own. An older version refuses a handover with a field that it
// does not know, and drops one from the state, but it leaves a strange file alone.
const (
	ownersFile = "owners"          // every owner that has been on the list
	secretFile = "owners-secret"   // goes into the names of their caches
	onlyFile   = "owners-only-for" // for whom the server is kept with drain --except
	secretSize = 32
)

// owners is what the agent knows about the people behind the machines on its list beyond the
// list itself. When somebody leaves the list, what they have left is still theirs. So once there
// was a line between owners it stays, also with one of them left.
type owners struct {
	mu      sync.Mutex // the innermost one: nothing else is locked under it
	read    bool
	ever    []string // all logins that have been on the list
	several bool     // more than one, or nobody can tell
	broken  bool     // the file says nothing, or is gone: it stays so, for root to look at
	secret  []byte
	only    reserved
	unsaved map[string][]byte // what is still to be written, by the name of the file
}

// reserved is the owner for whom a server is kept. Agent repeats the name from the state: if the
// two differ, this is about an earlier time.
type reserved struct {
	Agent string `json:"agent"`
	Login string `json:"login"`
}

// severalOwners says whether the machines on the list belong to more than one person, or did at
// any time before. Only root ends that, by removing the file and the secret.
func (a *Agent) severalOwners() bool {
	o := &a.owners
	o.mu.Lock()
	defer o.mu.Unlock()
	o.load(a.Dir)
	known := len(o.ever)
	for i := range a.Cfg.Peers {
		if l := a.Cfg.Peers[i].Login; l != "" && !slices.Contains(o.ever, l) {
			o.ever = append(o.ever, l)
		}
	}
	if len(o.ever) > known {
		o.several = o.several || len(o.ever) > 1
		if !o.broken {
			b, _ := json.Marshal(map[string][]string{"owners": o.ever})
			o.save(a.Dir, ownersFile, b)
		}
	}
	if o.several {
		o.needSecret(a.Dir) // now, not with the first cache: it also tells that the other file is gone
	}
	return o.several
}

func (o *owners) load(dir string) {
	if o.read {
		return
	}
	o.read = true
	if b, err := os.ReadFile(filepath.Join(dir, onlyFile)); err == nil && json.Unmarshal(b, &o.only) != nil {
		o.only = reserved{} // then it is kept for nobody but root
	}
	b, err := os.ReadFile(filepath.Join(dir, ownersFile))
	if errors.Is(err, fs.ErrNotExist) {
		// There is a secret only where there was a line. A server with one owner has none.
		if _, no := os.Lstat(filepath.Join(dir, secretFile)); errors.Is(no, fs.ErrNotExist) {
			return
		}
		err = fmt.Errorf("it is gone, and %s is still there", secretFile)
	}
	var f struct {
		Owners []string `json:"owners"`
	}
	if err == nil {
		err = json.Unmarshal(b, &f)
	}
	if err == nil && (len(f.Owners) == 0 || slices.Contains(f.Owners, "")) {
		err = errors.New("it names nobody")
	}
	if err != nil {
		o.several, o.broken = true, true
		log.Printf("whose machines have been on the list is not known, so what is not surely of the caller is only for root: %s: %v. If they all had one owner, stop the agent, remove %s and %s there and start it again",
			filepath.Join(dir, ownersFile), err, ownersFile, secretFile)
		return
	}
	o.ever, o.several = f.Owners, len(f.Owners) > 1
}

// save writes a file, or keeps in mind that it has to be written.
func (o *owners) save(dir, name string, b []byte) error {
	_, late := o.unsaved[name]
	err := writeSafely(filepath.Join(dir, name), b)
	switch {
	case err == nil:
		delete(o.unsaved, name)
		if late {
			log.Printf("%s is written now", name)
		}
	case !late:
		log.Printf("%s is not written, and tried again until it is: %v", name, err)
		fallthrough
	default:
		if o.unsaved == nil {
			o.unsaved = map[string][]byte{}
		}
		o.unsaved[name] = b
	}
	return err
}

// keepOwners writes what could not be written before.
func (a *Agent) keepOwners() {
	o := &a.owners
	o.mu.Lock()
	defer o.mu.Unlock()
	for name, b := range o.unsaved {
		o.save(a.Dir, name, b)
	}
}

// writeSafely is WriteFileAtomic for what has to be there after a loss of power too: half of it
// or nothing would close the server to its own people.
func writeSafely(path string, b []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".new-*") // 0600
	if err != nil {
		return err
	}
	_, err = f.Write(b)
	if err = errors.Join(err, f.Sync(), f.Close()); err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		os.Remove(f.Name())
		return err
	}
	return ownersInPlace(filepath.Dir(path))
}

var ownersInPlace = syncDir // a variable for the tests

// needSecret reads the secret of the server, or makes one.
func (o *owners) needSecret(dir string) {
	if o.secret != nil {
		return
	}
	b, err := os.ReadFile(filepath.Join(dir, secretFile))
	if err != nil || len(b) != secretSize {
		b = make([]byte, secretSize)
		_, _ = rand.Read(b)
		if err == nil || errors.Is(err, fs.ErrNotExist) {
			o.save(dir, secretFile, b)
		} else {
			log.Printf("the caches of all owners begin anew, until %s can be read: %v", filepath.Join(dir, secretFile), err)
		}
	}
	o.secret = b
}

// keyOf is the name of a cache or a shelf of one owner. The secret of the server is in it: from
// the login and the key of the project alone nobody can work it out, neither to look there nor
// to lay something out before the owner comes. Without the secret the caches begin anew.
func (a *Agent) keyOf(login, what string) string {
	o := &a.owners
	o.mu.Lock()
	defer o.mu.Unlock()
	o.needSecret(a.Dir)
	h := hmac.New(sha256.New, o.secret)
	h.Write([]byte("berth owner\x00" + login + "\x00" + what))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// ---- a server kept for one name ----

// DrainFor takes the server out of work for everybody but the tasks of one name. Names are only
// words that clients say, so it is kept for those of one owner: whose machine asks, or, if that
// is not on the list, the only one there. With one owner this makes no difference, but it is
// written down for the day when nobody can tell any more that there was only one.
func (a *Agent) DrainFor(client, only string) *api.Fail {
	if len(only) > 60 {
		return api.Failf("bad-request", "the name is longer than 60 characters")
	}
	several, now := a.severalOwners(), reserved{only, cmp.Or(a.loginOf(client), a.onlyLogin())}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !several && now.Login == "" { // no list
		return a.drainExceptLocked(only)
	}
	// First for whom, then that it is so: if the agent ends between the two, the server is not
	// open to the one for whom it was kept under this name before.
	was, err := a.keepFor(now)
	if err != nil && several {
		_, _ = a.keepFor(was)
		return api.Failf("internal", "it cannot be written down: %v", err)
	}
	f := a.drainExceptLocked(only)
	if f != nil {
		_, _ = a.keepFor(was)
	}
	return f
}

// keepFor writes down for whom the server is kept, and gives what was there before.
func (a *Agent) keepFor(now reserved) (was reserved, err error) {
	o := &a.owners
	o.mu.Lock()
	defer o.mu.Unlock()
	was, o.only = o.only, now
	b, _ := json.Marshal(now)
	return was, o.save(a.Dir, onlyFile, b)
}

// keptForNobody is for a server that is not kept any more.
func (a *Agent) keptForNobody() {
	o := &a.owners
	o.mu.Lock()
	defer o.mu.Unlock()
	o.only = reserved{}
	delete(o.unsaved, onlyFile)
	_ = os.Remove(filepath.Join(a.Dir, onlyFile))
}

// knowForWhom looks at the start whether it is written down for whom the server is kept: an
// older version does not do that. While there has only been one owner it can be nobody else.
func (a *Agent) knowForWhom() {
	if l := a.onlyLogin(); a.persist.Drain && a.persist.OnlyFor != "" && l != "" && !a.severalOwners() {
		_, _ = a.keepFor(reserved{a.persist.OnlyFor, l})
	}
}

// onlyLogin is the owner of all machines on the list, or "" if there is not exactly one.
func (a *Agent) onlyLogin() (login string) {
	for i := range a.Cfg.Peers {
		if l := a.Cfg.Peers[i].Login; l != "" && l != login {
			if login != "" {
				return ""
			}
			login = l
		}
	}
	return
}

// onlyRoot is the refusal of what concerns the whole server.
func (a *Agent) onlyRoot() *api.Fail {
	o, n := &a.owners, a.Cfg.Name
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.broken {
		return api.Failf("denied", "%s cannot tell any more whose machines have used it, %s is damaged or gone, so only root on the server may do this: berth server link %s ssh goes that way. If all of them had one owner, root repairs it: run systemctl stop berth, which ends the tasks that run, remove %s and %s there, then run systemctl start berth",
			n, filepath.Join(a.Dir, ownersFile), n, ownersFile, secretFile)
	}
	return api.Failf("denied", "machines of several owners use %s, or have used it, so only root on the server may do this: berth server link %s ssh goes that way", n, n)
}

// keptFor says whether a server that is kept for this name is so for the owner of the client.
// A client without one comes from the server itself: over the network fence has refused it.
func (a *Agent) keptFor(only, client string) bool {
	login := a.loginOf(client)
	if login == "" || !a.severalOwners() {
		return true
	}
	o := &a.owners
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.only == reserved{only, login}
}

// sameOwner is for two machines. Where the list does not say whose one is, only its name counts.
func (a *Agent) sameOwner(one, other string) bool {
	return one == other || !a.severalOwners() || cmp.Or(a.loginOf(one), "?") == a.loginOf(other)
}
