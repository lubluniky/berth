# Security

## Report a hole

Use **[Report a vulnerability](https://github.com/lubluniky/berth/security/advisories/new)** (the Security tab of this repository). The report is private. Please do not open a public issue, and do not try it on servers that are not yours.

Useful in a report: the version (`berth version`), the server's distribution and kernel, the commands, and what you got to see or do that you should not.

There is no bounty and no promised time of answer. Only the newest release gets fixes.

## What counts

The agent runs as root on the server, so these matter most:

- a task that reaches the host, another task, the agent, a private network or the tailnet;
- a machine or a person outside the list you made that can talk to the agent;
- a machine of one owner that sees or touches what came from the machines of another;
- a task that changes what a later task of another project gets (trees, caches, images);
- a client that is made to run or to overwrite something by what a server or a task sends back.

## What Berth does not promise

- Tasks are containers and share the kernel of the server. A kernel exploit gets out. Run really hostile code in a virtual machine.
- **All machines of one owner are one circle of trust.** Each of them can see the code, the output and the kept results of every task that came from the others, change and stop it, and, as long as there was never another owner on the list, take the server out of work. So can every program on such a machine, and whatever sends through it: a container, a proxy, `ssh -L`. Names given with `--as` prevent mistakes, not malice.
- Machines of [several owners](docs/reference.md#machines-of-several-owners) are kept apart only over Tailscale, which names the owner. They still share the kernel, the room and the queue. Whoever comes in through ssh as root has everything. Best let in only machines of your own.
- A local user of the server who may open the agent's socket or run `berth gate` with `sudo` is as good as root there.
- Images are part of the trust. `docker.io/library/` and `mcr.microsoft.com/playwright` are allowed from the start. If you allow another prefix (`berth server add --image`), whoever can publish there is as good as root on the server.
- If another program wipes the server's firewall (`nft flush ruleset`, which `/etc/nftables.conf` of Debian and Ubuntu does on every reload), tasks are not fenced in until Berth has put its rules back, within a few seconds.
- The check for secrets in a tree knows names and formats. It misses a password that looks like any other word.
- Tasks of one project share a package cache and so trust each other. `--no-cache` is for code you do not trust.

The whole list, with reasons, is in [docs/reference.md](docs/reference.md#what-code-inside-a-task-can-do).
