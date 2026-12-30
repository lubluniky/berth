# Set up Berth for your human

This file is for a coding agent. Your human gave it to you and wants Berth installed. Go through it from top to bottom, but leave out step 9: it takes everything off again.

Berth runs heavy commands (dependency installs, builds, test suites) on the human's own Linux server instead of their Mac. The Mac keeps the code, the keys and you. One program on the Mac, `berth`, sends the current tree to the server; a small agent there runs the command in a container and returns the output and the exit code.

The commands use two placeholders. Replace both everywhere:

- `HOST`: the address of the server, or its name in `~/.ssh/config`
- `NAME`: a short name for the server, such as `bear`: lowercase letters, digits and dashes, 31 characters at most

Every step has a command, the output to expect, and what to do when it differs. The samples come from a server with 8 cores and 16 GB. Version, IDs, times, names and sizes will be others on yours; the words around them have to match. If those differ and it is not listed here, stop and show the human the exact message. Do not improvise on the server.

## 1. Ask the human first

Send all questions in one message:

1. Which server may I use, and how do I log in: `root@HOST`, or a name from `~/.ssh/config`? The login has to work with an ssh key, without typing a password.
2. Does anything else run on that server: a site, a database, a bot, backups? If so, how bad is it if that slows down? Berth also adds two firewall tables of its own there, for its tasks only; is that all right?
3. What shall I call the server?
4. Shall Berth reach it through ssh (the tested way, needs nothing else), or do you use Tailscale and want that?
5. Which agents shall learn to use Berth: Claude Code, Codex, another one? For all projects or for one?

The answer to question 2 decides how you install:

| The server | Do |
| --- | --- |
| is there for Berth alone | normal install. Berth takes nearly all cores and memory, and reserves all of the disk but 15% at once |
| also runs things that may slow down a little | `--guest`: a quarter of the cores and memory, a fifth of the free disk, and tasks give way when the other services need the machine |
| runs something important or holds sensitive data | do not use it. Say so and ask for another one. Tasks run in containers that share the server's kernel |

If the human does not know what runs there, use step 3 to find out, show them the list and ask again.

## Never without the human's word

- Touch other services on the server: stop, restart, reconfigure, update or remove them.
- Open a port or change a firewall rule that is there. Berth needs no open port except the ssh that is there already, and adds only its own two tables.
- Change the Tailscale policy, or let a machine into the tailnet.
- Let another machine use the server. The human's own machines trust each other fully: each can read, change and stop the tasks of the others, and, as long as nobody else was ever let in, close the server for all of them. Do not offer to let in somebody else's, not even a colleague's. If the human asks for it, say first that a login over ssh as root gives away the whole server, and show them "Machines of several owners" in `docs/reference.md`.
- Install Berth without `--guest` on a server where other things run.
- Use `--force`: it ends running tasks.
- Rent a GPU machine, or let tasks go to Boat. Both cost money.

And never ask for a password, a private key or an API key in the chat. If one is needed, say where the human puts it themselves.

## 2. Check the Mac

```sh
uname -sm; go version; git --version; command -v berth
ls -d ~/.config/berth ~/berth ~/berth-try ~/.claude/skills/berth ~/.agents/skills/berth
```

Good:

```
Darwin arm64
go version go1.27.5 darwin/arm64
git version 2.x
```

- `ls` says "No such file or directory" for each and so ends with an error code, and `command -v berth` prints nothing. If `berth` or `~/.config/berth` is there, Berth is here already. Run `berth status`, show it to the human and ask before you go on. If one of the other folders is there, it belongs to somebody: do not write into it and do not delete it in step 9. Ask, or use other names below.
- Go 1.27.0 to 1.27.4 is fine: it fetches 1.27.5 by itself for this build.
- Go is missing or older than 1.27: ask whether you may install it (`brew install go`, or the package from <https://go.dev/dl/>).

## 3. Check the server

First contact. This saves the server's key on the Mac, because Berth never answers ssh's questions:

```sh
ssh-keyscan -t ed25519 HOST 2>/dev/null | ssh-keygen -lf -
```

It prints the fingerprint. If the provider's panel shows one, stop here until the human has compared the two: whoever sits in between at this moment gets everything that is sent later. If `HOST` is a name from `~/.ssh/config`, skip this command. Then:

```sh
ssh -o StrictHostKeyChecking=accept-new root@HOST id -u
```

It has to print `0`.

- `Permission denied (publickey)`: the key is not on the server. The human has to put it there. Do not ask for a password.
- Another number than `0`: that user is not root. It works too if `ssh USER@HOST sudo -n id -u` prints `0`; then write `USER@HOST` for `root@HOST` below, and `sudo -n sh -s` where it says `sh -s`.

Now the machine itself:

```sh
ssh root@HOST sh -s <<'EOF'
grep PRETTY_NAME /etc/os-release; uname -rm; ls -d /run/systemd/system
cat /sys/fs/cgroup/cgroup.controllers; nproc; free -m | sed -n 2p
df -BG --output=size,avail /var/lib; head -1 /proc/pressure/cpu
EOF
```

A server that is good enough:

```
PRETTY_NAME="Ubuntu 24.04.4 LTS"
7.0.0-44-generic x86_64
/run/systemd/system
cpuset cpu io memory hugetlb pids rdma misc dmem
8
Mem:           15987        1135       13842           1        1349       14852
1G-blocks Avail
     147G  119G
some avg10=0.00 avg60=0.06 avg300=0.15 total=2512084
```

| What | Needed |
| --- | --- |
| system | Ubuntu 24.04 or Debian 12. Others built on apt may work if they have podman 4.3 or newer; Ubuntu 22.04 does not |
| kernel | 5.19 or newer |
| processor | `x86_64`. `aarch64` is built too, but not tested |
| cores | 3 or more, 8 or more for `--guest`. With fewer it works, but Berth gives tasks a single core, and every run needs `--cpu 1` |
| `/run/systemd/system` | has to exist |
| controllers | `cpuset`, `cpu`, `io`, `memory` and `pids` are all in the line |
| memory | 8 GB or more. With 4 GB it works, but a task gets 1 GB at most, and every run needs `--mem 1`, with two cores `--cpu 1` as well. For `--guest` 20 GB or more: a task asks for 4 GB unless told otherwise, and a guest gives a quarter. With 16 GB it works, but every run needs `--mem 3` or less |
| free disk (`Avail`) | at least 20 GB plus 15% of the size. For `--guest` 115 GB or more, or every run needs a smaller `--disk` than the usual 10 |
| last line | only for `--guest`: it has to be there |

And what else runs there:

```sh
ssh root@HOST sh -s <<'EOF'
echo "# ports"; ss -Hltnup
echo "# services"; systemctl list-units --type=service --state=running --no-legend --plain
echo "# timers and cron"; systemctl list-timers --all --no-legend --plain; ls /etc/cron.d /var/spool/cron/crontabs 2>/dev/null
for e in docker podman; do
  echo "# $e"; if command -v $e >/dev/null; then $e ps -a; else echo "not installed"; fi
done
echo "# firewall"; nft list tables 2>/dev/null; systemctl is-enabled nftables; grep -s "flush ruleset" /etc/nftables.conf
echo "# data"; ls /home /srv /opt /var/lib/mysql /var/lib/postgresql 2>/dev/null; echo done
EOF
```

Only looking. A fresh server shows `ssh`, `cron`, services named `systemd-…`, the timers and cron files of the distribution (`apt-daily`, `logrotate`, `e2scrub_all` and the like) and a few services of the provider. "not installed" is fine, and so is Docker without containers. What counts is work or data that somebody relies on: `nginx`, `postgresql`, a container (a stopped one too), a backup at night, an open port that is not 22. Show that to the human and go back to the table in step 1, unless they already told you about it.

If the firewall part says `enabled` and shows a line with `flush ruleset`, tell the human: every reload of `/etc/nftables.conf` then wipes Berth's firewall as well. Berth puts it back within a few seconds, and until then tasks can reach the server's own services. Either that line goes (the human's file, the human's edit), or no code runs there that they do not trust. `disabled` is the usual state and fine.

## 4. Build

```sh
git clone https://github.com/lubluniky/berth ~/berth && cd ~/berth && ./build.sh
```

If `~/berth` exists already and is a clone of this repository, use it: `cd ~/berth && git status --short && git pull && ./build.sh`. If it is something else, clone to another path and use that one below.

The last line, after some seconds up to a few minutes the first time:

```
dist/berth 0.1.0+c9e5ab01d3
```

`go install` is no replacement: that program lacks the server part and says "this berth was built without the server part: use ./build.sh".

Put it into the path:

```sh
mkdir -p ~/.local/bin && install -m 755 ~/berth/dist/berth ~/.local/bin/berth
berth version; berth status
```

```
0.1.0+c9e5ab01d3
MACHINE  STATE   CORES FREE         MEMORY FREE  DISK FREE     LOAD       
laptop   online  only starts tasks  10 of 24 GB  49 of 460 GB  0.6 of 10  
```

Only the Mac itself is listed, no server yet. "command not found": `~/.local/bin` is not in the `PATH`. Ask before you change the human's shell profile, or call it as `~/.local/bin/berth`.

## 5. Install on the server

For a server of its own:

```sh
berth server add NAME --ssh root@HOST --no-tailscale
```

With other services beside it:

```sh
berth server add NAME --ssh root@HOST --no-tailscale --guest
```

It takes one to ten minutes, longest with `--guest`; allow the command fifteen. What it does: it installs podman and up to seven small packages from the distribution where they are missing, reserves one file for everything Berth stores, builds the container image and starts the service `berth.service`. It upgrades nothing and opens no port. It adds firewall tables of its own, both named `berth`, that fence the tasks in. To reserve less disk, add `--disk 60` (GB, 20 at least). It can grow later, not shrink.

```
berth: sending the agent (10.5 MB)
• installing podman crun netavark aardvark-dns conmon
• making a 97 GB pool for everything berth stores
• wrote /usr/local/bin/berth
  … more lines "wrote"
• building the base image (a few minutes)
• starting the agent
• self-test passed: the internet is reachable, 13 private addresses are not
berth: NAME is ready: 7 cores, 13.6 GB memory and 48 GB disk for tasks
```

The two lines that count are "self-test passed" and "is ready". The disk for tasks is about half of the pool; the rest is for package caches and images.

Note the three numbers in "is ready": that is what all tasks get together. One task may ask for all of the cores and the disk. Of the memory some has to stay free: a task can have that number less 1.5 GB, or less 15% of the memory of the server if that is more. So a server with 4 GB says 2.5 GB, and a task gets 1 GB at most. On a guest one task may have all of it. A task asks for 2 cores, 4 GB of memory and 10 GB for files unless told otherwise. If the server gives less of one of them, every `berth run` needs a smaller `--cpu`, `--mem` or `--disk`, from the first run in step 6 on. Without it Berth answers "no server can take this task" with the most that a task can get there, code 75.

If the connection broke or you were stopped, run the same command again: it goes on where it was. On a server that is finished it says "was already set up, nothing changed".

| Message | Do |
| --- | --- |
| `Host key verification failed` | the first ssh in step 3 was left out |
| `no root on the server` | log in as root, or allow that user `sudo` without a password |
| `cannot ask Tailscale on this machine` | `--no-tailscale` is missing |
| `berth needs …`, `only Debian and Ubuntu …` | the server does not fit, see step 3. Do not upgrade it on your own |
| `a pool of … GB would leave less than 15% of the disk free` | smaller `--disk`, or a server with more room. Do not delete files to make room |
| `apt would also change …` | the human has to update the server's packages first |
| `base image: …` | the server has to reach docker.io, ghcr.io and deb.debian.org. Repeat once, then show the message |
| `… MB for tasks is too little …`, `… too much …` | repeat with the `--mem` that the message names |
| `this server has … MB of memory, too little` | the server is too small for Berth, nothing was installed |
| `the server is too busy` | wait and repeat |
| `the agent works, but this machine …` | repeat the same command once |
| `self-test: …` | the server does not keep tasks apart as it should. Do not use it. Show the message, then only the server's part of step 9, with `--ssh root@HOST` |

## 6. First run

```sh
berth status
```

```
MACHINE  STATE   CORES FREE         MEMORY FREE      DISK FREE     LOAD       
bear     online  7 of 7             13.6 of 13.6 GB  48 of 48 GB   1.8 of 8   
laptop   online  only starts tasks  10 of 24 GB      49 of 460 GB  0.5 of 10  

DONE         RESULT  CODE  WHO             PROJECT  TOOK  PEAK    ENDED    COMMAND                                             
bear-8m4t1c  ok      0     self-test@root  berth    5.4s  178 MB  12s ago  set -e; test "$(nproc)" = 1; grep -q 'NoNewPrivs:…  
```

Then a small project, made for this. First its folder. If this says "File exists", take another name here and below, because the folder is deleted at the end:

```sh
mkdir ~/berth-try ~/berth-try/site
```

```sh
cd ~/berth-try/site && git init -q
cat > package.json <<'EOF'
{ "name": "site", "private": true, "type": "module", "scripts": { "test": "node --test" } }
EOF
cat > sum.test.js <<'EOF'
import test from 'node:test';
import assert from 'node:assert/strict';
test('adds two numbers', () => assert.equal(2 + 3, 5));
EOF
berth run --as docs-check -- 'npm install && npm test'; echo "exit $?"
```

Among the output of npm:

```
berth: site: 2 files, 1 KB (1 KB packed)
berth: bear-mb6s8x: 2 cores, 4.0 GB memory, 10 GB for files, on disk: there is no memory left for them
✔ adds two numbers (0.326774ms)
berth: bear-mb6s8x: exit 0 in 400ms, 0 s of CPU, peak 107.0 MB of 4.0 GB
exit 0
```

`npm warn Unknown env config "store-dir"` may appear too. It is harmless: Berth sets that for pnpm, and npm does not know it. What counts is `exit 0`.

On a guest there is one more line, "bear is a spare server: its own services come first and may stop the task". If the only server is a guest, `berth up` also needs `--only NAME`.

"on disk: there is no memory left for them" is no error. On a server with less than about 21 GB of memory the usual 10 GB for files do not fit into it. `--disk 6` or less does on 16 GB, and is faster.

Now show that a failure is seen as one:

```sh
berth run --as docs-check -- 'exit 3'; echo "exit $?"
```

The last line has to be `exit 3`. Then `cd ~ && rm -rf ~/berth-try`.

`berth status` now lists both runs under `DONE`.

Files that look like secrets (`.env`, private keys) are not sent: Berth stops with code 77 and names the file. That is right. Leave it out with `--exclude PATH`.

## 7. Teach the agents

The skill in `docs/SKILL.md` tells an agent when to use Berth and what its codes mean. Copy it for the agents the human named. If a skill named `berth` is there already (`ls ~/.claude/skills/berth ~/.agents/skills/berth`), show it to the human before you replace it:

```sh
# Claude Code, all projects
mkdir -p ~/.claude/skills/berth && cp ~/berth/docs/SKILL.md ~/.claude/skills/berth/SKILL.md
# Codex, all projects
mkdir -p ~/.agents/skills/berth && cp ~/berth/docs/SKILL.md ~/.agents/skills/berth/SKILL.md
```

For one project only: `.claude/skills/berth/` or `.agents/skills/berth/` inside it. The agents find the skill in a new session. Paths from the documentation of [Claude Code](https://code.claude.com/docs/en/skills) and [Codex](https://developers.openai.com/codex/skills).

If your server gives less than a task usually asks for, or is a guest and the only one, add a line that says so under the first heading of each copy, for example: `This server gives tasks 2 cores and 3.9 GB: always pass --mem 3 or less. For berth up add --only NAME.`

An agent without skills gets these lines in the instructions file that it reads, usually `AGENTS.md`:

```
Heavy commands (dependency installs, full builds, whole test suites) run through Berth, not on this Mac:
berth run --as <project>-<task> --cpu 4 --mem 8 -- 'pnpm i && pnpm test'
Read ~/berth/docs/SKILL.md before the first one.
```

Ask before you change an instructions file that exists.

## 8. What is optional

Berth is complete without these. Offer them, do not set them up on your own.

- **Boat** (boat.dev), disposable machines of an outside service, for when the servers are full. It is off. A task then waits (`--wait`, 5 minutes) and ends with code 75 and "no room after …". Nothing has run; send it again later. With the `boat` command installed and signed in, `--boat auto` lets one run go there, and `BERTH_BOAT=auto` in the environment every run, also when there is no server at all. It costs money.
- **GPU machines**, rented at Runpod. Without a key `berth gpu …` ends with code 2 and says that it needs one; everything else works. The key serves only the Mac it lies on. If the human wants it, they put the key into `~/.config/runpod/key` themselves, `chmod 600`.
- **A second Mac**, only one of the human's own (see "Never without the human's word"). Build and install Berth there too (steps 2 to 4), then `berth server remember NAME --ssh root@HOST`. The server is not set up again.

### Tailscale instead of ssh

*Written from the code, not tested from scratch for this release.*

With Tailscale the agent on the server listens on port 7733 of its Tailscale address, and only there. It asks Tailscale who is calling and lets in only the Macs that were named to it.

1. Tailscale runs on the Mac, signed in as the human.
2. The human changes the tailnet policy: the tag `tag:berth` has to exist, and the Mac has to reach it on `tcp:7733` and `tcp:22`. `docs/tailnet-policy.hujson` is an example. It is not meant to be pasted as it is.
3. `berth server add NAME --ssh root@HOST --tailscale` (and `--guest` if needed). It installs Tailscale where it is missing and prints a link; the human opens it. With an auth key made for `tag:berth`, which the human saves in a file: `--auth-key-file FILE`.

If it says "this server is in the tailnet without tag:berth", the server was in the tailnet before, and the rules for `tag:berth` do not hold for it. Stop and show that to the human: they give it the tag in the admin console, or decide that it is fine.

The name of the Mac, its Tailscale ID and the human's Tailscale login are saved on the server. If the tailnet is down later, `berth server link NAME ssh` goes through ssh, and `berth server link NAME tailnet` back.

## 9. Take it off again

Only when the human asks for it. After an installation go on with step 10.

The server first, while the Mac still knows the way:

```sh
berth server remove NAME
```

```
berth: sending the agent (10.5 MB)
• stopping the agent
• removing containers, network and images
• removing packages: netavark aardvark-dns conmon libyajl2 crun golang-github-containers-image golang-github-containers-common podman
• removing files
everything berth put here is gone
berth: NAME is removed
```

- "tasks are running": `berth status` shows them. Wait, or ask the human before you use `--force`.
- The installation never came to its end, so that the Mac does not know the server: `berth server remove NAME --ssh root@HOST`.
- Packages that were there before, or that something else uses now, stay. So do Tailscale and its package source in `/etc/apt/sources.list.d/tailscale.list`, if you installed with `--tailscale`: it may be the only way in.

Make sure:

```sh
ssh root@HOST sh -s <<'EOF'
systemctl list-unit-files --no-legend | grep berth
ls -d /etc/berth /var/lib/berth /run/berth /usr/local/bin/berth /tmp/berth-setup-* 2>/dev/null
nft list tables 2>/dev/null | grep berth
ip -br link | grep berth
findmnt -rn -o TARGET | grep berth
command -v podman
echo checked
EOF
```

Only `checked` may appear. A path to `podman` is fine if it was there before. A `/tmp/berth-setup-…` is left when an installation was killed half way: delete that file. Of Berth's own files nothing is left then. What stays: apt's package lists, logs and downloaded packages (`/var/cache/apt/archives`, some 16 MB), lines in the system journal, an empty `/etc/cni/net.d` on a server with Docker, and kernel modules that were loaded, until the next restart. The disk space may need some minutes to come back, longer when another program, such as a backup, still reads the old file (`lsof +L1` shows it).

Then the Mac. Look first:

- `berth status` lists another server: then stop here, everything on the Mac is still needed.
- The GPU part was used: `berth gpu list` has to be empty, then run `berth gpu watch --uninstall`. Rented machines cost money, and without `berth` nobody here sees them.
- `git -C ~/berth status --short` shows changes: ask before you delete the clone.
- Leave out of the next command whatever was not made by this installation. Skill folders that you made inside projects come on top.

```sh
rm -rf ~/.config/berth ~/.cache/berth ~/.local/bin/berth ~/.claude/skills/berth ~/.agents/skills/berth ~/berth
ls -d ~/.config/berth ~/.cache/berth ~/.local/bin/berth ~/.claude/skills/berth ~/.agents/skills/berth ~/berth
```

`ls` has to say "No such file or directory" for each of them. Go keeps about 400 MB of the build in its cache; `go clean -cache` empties it for all projects, so ask first. Also take out the lines from step 7 if you added them to an instructions file, and tell the human that the server's key is still in `~/.ssh/known_hosts`, or in the file that `ssh -G HOST | grep -i userknownhostsfile` names.

## 10. Tell the human

Say in a few lines: which server, under which name, how much it gives to tasks, whether it is a guest, which agents know about Berth, that the test run gave 0 and the failing one 3, and how to take it off (step 9). Name what you skipped.
