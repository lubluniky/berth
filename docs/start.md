# Getting started

*[По-русски](start.ru.md)*

For a person who wants to set Berth up by hand: a server, the install, a first run, and how to take it all off again. If you would rather let your agent do it, give it [agent-set-it-up.md](../agent-set-it-up.md).

## What you need

**A Mac** with Git and [Go](https://go.dev/dl/) 1.27 or newer. `go version` tells you.

**A server** with Ubuntu 24.04 or Debian 12, and root over ssh. A user who may use `sudo` without a password will do too: write `USER@SERVER` for `root@SERVER` below. Any provider is fine, a rented machine or one under your desk. It should have 8 GB of memory or more, since a task asks for 4 GB unless told otherwise, and 20 GB of free disk on top of the 15% that Berth leaves alone. The system keeps a sixteenth of the cores and a twelfth of the memory, but at least one core and 2 GB; tasks get the rest. A server with 4 GB works too, for small things: one task gets 1 GB at most, so every run needs `--mem 1`, and with two cores `--cpu 1` as well.

We have tested x86-64 only. A server program for arm64 is built too, but nobody has tried it.

Use a server that holds nothing you could not lose. Tasks run in containers, and a container is a weaker wall than a virtual machine.

**A way in with an ssh key.** Berth calls `ssh` several times, and with a password you would type it each time. Log in once by hand and accept the server's own key. After that, this has to come back without a question and without a word:

```sh
ssh root@SERVER true
```

## 1. Build Berth on the Mac

```sh
git clone https://github.com/lubluniky/berth ~/berth && cd ~/berth && ./build.sh
mkdir -p ~/.local/bin
install -m 755 dist/berth ~/.local/bin/berth
berth version
```

If the shell does not find `berth`, `~/.local/bin` is not on your `PATH`. Add this line to `~/.zshrc` and open a new terminal:

```sh
export PATH="$HOME/.local/bin:$PATH"
```

## 2. Set up the server

Choose a short name for it, in small letters. Here it is `fox`.

```sh
berth server add fox --ssh root@SERVER --no-tailscale
```

This installs podman and the Berth agent, sets one file of fixed size aside for everything that Berth stores, and builds the container image for tasks. It downloads about 1 GB and takes some minutes. The file for storage takes all of the disk but 15% at once; `--disk 60` makes it 60 GB, and it can grow later but not shrink. Every step is printed. At the end you see something like this:

```text
• self-test passed: the internet is reachable, 13 private addresses are not
berth: fox is ready: 7 cores, 13.6 GB memory and 48 GB disk for tasks
```

If it breaks off halfway, type the same command again: it goes on with what is missing.

**Does the server already do something else?** Then add `--guest`. The services that live there go first: tasks get a quarter of the cores and the memory and a fifth of the free disk, the lowest weight for processor and disk, and are stopped when the services run short.

**Does it have a firewall of its own in `/etc/nftables.conf`?** That file usually starts with `flush ruleset`, and then every reload of it wipes Berth's rules too. Berth puts them back within a few seconds; until then tasks can reach the services of the server. Delete your own tables by name instead, or keep code you do not trust away from there. ufw and Docker are fine.

## 3. The first run

Go to a project of yours that is a Git repository.

```sh
cd ~/code/site
berth run --as docs-check -- 'npm install && npm test'
```

`--as` is a name for whoever asks. With several agents you see by it whose task is whose. Without more words a task gets 2 cores, 4 GB of memory, 10 GB for files and 30 minutes. If it needs more, say so:

```sh
berth run --as docs-check --cpu 4 --mem 8 --timeout 1h -- 'pnpm i && pnpm test'
```

What went to the server is what Git tracks and what is new and not ignored, just as it is on your disk now. `node_modules` and `.git` did not go. The exit code is that of your command.

To get files back, name them. They land in `berth-out/`:

```sh
berth run --collect dist -- 'pnpm i && pnpm build'
```

See what goes on:

```sh
berth status              # servers, tasks, the queue, what has ended
berth logs ID --follow    # the output of a task
berth stop ID             # end it
```

## 4. Tell your agents

An agent uses Berth only if it knows about it. [SKILL.md](SKILL.md) is written for that: put it where your agent keeps its skills, or copy its text into the instructions of your project. For Claude Code:

```sh
mkdir -p ~/.claude/skills/berth
cp ~/berth/docs/SKILL.md ~/.claude/skills/berth/SKILL.md
```

For Codex it is the same with `~/.agents/skills/berth`.

## When it says no

| Exit code | What it means | What to do |
| --- | --- | --- |
| 75 | No server had room in time. The command did not start. | `berth status` shows who is there. Wait longer with `--wait 20m`, or ask for less. |
| 77 | A file, a variable or the command looks like a secret. Nothing was sent. | Leave the file out: `--exclude PATH`. |
| 124 | The time limit was over. | `--timeout 1h` |
| 125 | Berth or the server failed, not your command. | Read the message. If it names a `berth fetch`, type that before you start the command again. |
| 137 | The command was killed, as a rule because it needed more memory than it had. The last line says why. | `--mem 8` |

## More Macs, more servers

Your Macs trust each other with everything: each one you let in can see, change and stop every task of the others, and, as long as nobody else was ever let in, close the server for all. Best let in nobody else's: over ssh it would have the whole server, and [what holds over Tailscale](reference.md#machines-of-several-owners) is new.

Each further server is one more `berth server add` with a name of its own. Berth chooses among all of them by itself.

A second Mac with a key to the same server does not set anything up, it only has to know the server:

```sh
berth server remember fox --ssh root@SERVER
```

### With Tailscale

If your Macs are on a [Tailscale](https://tailscale.com) network, tasks can go over that instead of ssh. The agent then listens on the Tailscale address only, and asks Tailscale on every request who is calling.

1. Save a policy with the tag `tag:berth` in the Tailscale admin console first. There are two ready ones to fill in: [servers reach nobody](tailnet-policy.hujson), and [servers also reach your Macs](tailnet-policy-two-way.hujson). Take the first if in doubt.
2. `berth server add fox --ssh root@SERVER --tailscale`. It installs Tailscale on the server and prints a login link.
3. To let in another Mac, type `berth whoami` there, and on the first Mac `berth server add fox --peer "LINE"` with the line it printed. Then carry the list of servers over: `berth export > servers.json` here, and `berth import < servers.json` there.

We use Berth this way every day, but we have not walked these three steps anew on a fresh network for this guide. If one of them is wrong, please open an issue.

## Take it off again

```sh
berth server remove fox
```

This removes the agent, the containers, the images, everything Berth stored and the packages it installed, unless something else uses them. It refuses while tasks run. Tailscale and its package source stay, because it may be your only way in.

When that was the last server, the Mac:

```sh
rm ~/.local/bin/berth
rm -r ~/.config/berth ~/.cache/berth
rm -rf ~/berth ~/.claude/skills/berth ~/.agents/skills/berth
```

## Read on

- [Reference](reference.md): how every part behaves, and why.
- [SKILL.md](SKILL.md): all that an agent has to know, and useful for people too.
- `berth help`, `berth run --help`
