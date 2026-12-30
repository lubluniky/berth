<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/img/logo-dark.svg">
    <img src="docs/img/logo-light.svg" width="240" alt="Berth">
  </picture>
</h1>

Berth runs the heavy commands of your coding agents (installs, builds, test suites) on your own Linux servers instead of your Mac.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/app-overview-dark.png">
  <img src="docs/img/app-overview-light.png" alt="The Berth window: every core of every server over the last half hour, the tasks that ran on them, and the queue">
</picture>
<br>
<sub>The Mac app, showing a made-up fleet.</sub>

```sh
berth run --cpu 4 --mem 8 -- 'pnpm i && pnpm test'
```

You type it in a Git work tree. Berth takes the files as they are now, uncommitted edits included, picks a server with room, runs the command there in a container and gives you the live output and the exit code. When many agents ask at once, they stand in one line, and the Mac stays usable.

## Give this to your agent

```text
Set up Berth on root@SERVER. Follow https://github.com/lubluniky/berth/blob/main/agent-set-it-up.md
```

Put your own login in place of `root@SERVER`. If you would rather do it by hand, go on reading, or take the slower walk: [Getting started](docs/start.md) ([по-русски](docs/start.ru.md)).

## Install by hand

You need:

- a Mac with [Go](https://go.dev/dl/) 1.27 or newer, and Git;
- a server with Ubuntu 24.04 or Debian 12 and a login over ssh with a key, as root or as a user whose `sudo` asks for no password. Tested on x86-64; arm64 is built but not tested.

```sh
git clone https://github.com/lubluniky/berth
cd berth && ./build.sh
mkdir -p ~/.local/bin && install -m 755 dist/berth ~/.local/bin/berth
export PATH="$HOME/.local/bin:$PATH"    # put this into ~/.zshrc too

ssh root@SERVER true                    # once by hand, to accept the server's key
berth server add fox --ssh root@SERVER --no-tailscale
```

The last command installs podman and the agent on the server, builds the container image there and checks that a task reaches the internet but no private address. It takes some minutes and downloads about 1 GB. `--no-tailscale` means that everything goes through ssh and no port is opened. With several Macs or a tailnet, see [Getting started](docs/start.md#more-macs-more-servers).

If the server already does something else, add `--guest`: then its own services come first, and tasks get a quarter of its cores and memory at most, unless you say otherwise.

Now the first run, in any Git repository with a test command:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/term-run-dark.svg">
  <img src="docs/img/term-run-light.svg" alt="Terminal: berth run sends the project site to the server fox, installs and tests it there and ends with exit 0; berth status then shows the server and the finished run">
</picture>

<sub>Recorded on a fresh 8-core virtual machine. Only the names are changed, and lines of npm's own output are left out where you see “…”. “No memory left for them” is not an error. Berth keeps the files of a task in memory when they fit. On this server with 16 GB the usual 10 GB do not, so they go to the disk.</sub>

So that your agents use it by themselves, give them [docs/SKILL.md](docs/SKILL.md) as a skill or as a part of their instructions. To take everything off the server again: `berth server remove fox`.

The window in the first picture is optional. It is for Macs with Apple silicon: `app/build.sh --install`. The first build downloads the pinned compiler of the language it is written in, Blood, about 230 MB ([more](app/README.md)). The command line does everything without the window.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/app-map-dark.png">
  <img src="docs/img/app-map-light.png" alt="The map of the same made-up fleet: lines lead from the Macs to the cores that their tasks hold, and below it one task with its processes and its output">
</picture>
<br>
<sub>The map: which Mac holds which cores. Below it one task with its processes and its live output.</sub>

## How it works

**The way of a task.** There is no central service. An agent on each server alone knows what is free there; the command on your Mac asks all of them at once.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/way-dark.svg">
  <img src="docs/img/way-light.svg" width="440" alt="Berth packs the work tree on the Mac, asks all servers, sends the best one the pieces of files it lacks and takes room there. The server books memory and disk, starts a container, gives it cores, runs the command and removes the container. Output, exit code and the files you asked for come back.">
</picture>

**Is there room?** The files go first, and while they travel the task holds no cores, no memory and no disk of its own. Less than 4 MB goes after the booking instead. From then on memory and disk are booked until the task is gone. On a server that is there for tasks, cores are booked only when the command is due.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/room-dark.svg">
  <img src="docs/img/room-light.svg" width="440" alt="First the files travel, and the task holds nothing meanwhile. Then memory and disk: if they are short, the task asks again every two seconds. Then cores: if they are short, the command waits in its container. Who asked first stands first in the line.">
</picture>

**What tasks share.** This is a server that is there for tasks only. A `--guest` never keeps files in memory and shares no cores.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/shared-dark.svg">
  <img src="docs/img/shared-light.svg" width="440" alt="Own to each task: files, memory limit, processes. Shared inside one project: the package cache. Shared by the whole server: cores, memory, the store of file pieces (each owner of machines has their own) and the base image.">
</picture>

## What the scheduler's rules bring

This does not compare life with and without Berth. It is the same version twice, once with three of its rules turned off.

| | Rules off | Rules on |
| --- | --- | --- |
| Waiting of 97 commands, added up | 428 min | 309 min |
| Commands of those 97 that got no room in time | 15 | 8 |
| From the end of a command until its cores and memory are free again, median, 32 threads | 793 ms | 69 ms |
| The same, 18 threads | 2,790 ms | 125 ms |

The first two rows are the busiest 15 minutes of a real day, played again on two servers that give tasks 30 and 17 cores. The commands were stand-ins with the recorded length, cores and memory. A command that got no room counts with the time until it gave up. There was one run each, so we do not know the spread. The last two rows come from that replay and three others on the same servers: about 1,100 containers on each side with 32 threads, and 660 with 18.

The three rules: booking memory by what earlier runs used, sharing cores by what earlier runs used, and freeing cores and memory before the container is removed. All three were switched together, so the table does not say how much each one brings. Not everything got better: counted from the request to the end of the work, the slowest tenth of the commands took 1,184 s or more with the rules, and 970 s or more without.

## Why not just ssh, or CI?

| | ssh and rsync | CI | Berth |
| --- | --- | --- | --- |
| Runs what is in your work tree now | if you copy it | after a commit and a push | yes |
| Several agents at once | they take memory and cores from each other | a queue | a queue, with limits for each task |
| Picks the server | you do | the service does | by what is free now |
| Cleans up | you do | yes | yes |
| Machines | yours | mostly rented | yours |
| Runs by itself on a push, keeps a public record, holds deploy keys | no | yes | no |

One person on one server is well served by ssh. Berth is for the moment when several agents want the same machines. It does not replace CI: it is what you run before the push.

## What Berth does not promise

- **Your machines are one circle of trust.** Each one you let in can see the code, output and kept results of all your others, change and stop their tasks, and, as long as nobody else was ever let in, take the server out of work. So can every program on it. The names given with `--as` prevent mistakes, not malice.
- **Best let in nobody else's machine.** Over ssh with root it has the whole server. Over Tailscale, Berth keeps the tasks and files of [different owners](docs/reference.md#machines-of-several-owners) apart, but they share the kernel, the room and the queue, and this part is new.
- **It is not a sandbox for hostile code.** Tasks are podman containers and share the kernel of the server. A kernel exploit gets out. Do not use a server that holds things you cannot afford to lose.
- A task can use the public internet. It cannot reach the server itself, private networks, your tailnet or other tasks. If another program wipes the server's firewall rules, there is a gap of a few seconds until Berth puts them back.
- Tasks of one project share a package cache, so they trust each other. For code you do not know, such as somebody's pull request, use `--no-cache`.
- Berth refuses files, variables and commands that look like keys. The check knows names and formats. It does not recognise an ordinary word as a password, and it does not look into archives.
- `berth server add` works as root on your server: it installs packages, systemd units and firewall rules.
- When a server is lost or runs out of memory, a command may be started again from its beginning. If a second run would do harm, pass `--no-retry`.

The full list is in the [reference](docs/reference.md#what-code-inside-a-task-can-do). To report a hole: [SECURITY.md](SECURITY.md).

## Optional extras

Everything above works without them. [Boat](https://docs.boat.dev): with `--boat auto` a task goes to a rented virtual machine when your servers are full. [Runpod](https://www.runpod.io): `berth gpu` rents a machine with a graphics card and deletes it when it stands idle. Both cost money and need accounts of your own.

## More

- [Getting started](docs/start.md), [с чего начать](docs/start.ru.md)
- [docs/SKILL.md](docs/SKILL.md): instructions for agents
- [Reference](docs/reference.md): how every part behaves, and why
- [The JSON](docs/status-json.md) of `berth status`, `--result` and `berth record`
- [CONTRIBUTING.md](CONTRIBUTING.md), [LICENSE](LICENSE) (MIT)
