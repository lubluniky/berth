---
name: berth
description: Run builds, tests, installs and other heavy commands on the user's own servers instead of this Mac. Use for anything heavy (installing dependencies, full builds, whole test suites) and for anything over about two minutes or 2 GB. Also rents GPU machines when the owner asks for one, if that is set up.
---

# berth

The agent, edits, commits and keys stay on the Mac. Only the command and the current tree go to a server, into a container with exactly the memory and disk you ask for. Ordinary tasks may share cores. For timing runs use `--own-cores`. Each CPU is then a physical core of its own, so ask for no more than the server has. Measurements at the same time leave a quarter of the cores to others, so a second large one waits for the first.

Two parts are optional and work only where the owner has set them up. **Boat** (disposable machines of boat.dev, an outside service that costs money) takes a task when the servers are full, if it is switched on. **GPU machines** need a Runpod key. What to do without them is said where they come up below. `berth status` shows which servers there are.

Light work stays on the Mac: one test, a linter, a short script; up to about two minutes and 2 GB, and nothing that installs dependencies. Heavy work goes here.

## One run

From inside the Git worktree:

```sh
berth run --as docs-check --cpu 4 --mem 8 -- 'pnpm i && pnpm test'
```

It picks a server, sends the tree with uncommitted work (tracked and unignored files, no `.git`), prints live output, returns the command's exit code and removes the container. `--as` says who asks, as project-task: lowercase letters, digits and dashes. Defaults: 2 cores, 4 GB, 10 GB for files, 30 minutes.

- Normally leave the server choice to Berth. For a preference use `--on NAME` (repeatable). While waiting for a box, Berth can switch to another main server after 30 seconds, or immediately if the named servers are too small. When no other server has free cores, the task can join the named server’s queue for cores straight away. Once in a box, it stays there.
- For a measurement or a check of one server use `--only NAME --boat never`. Repeat `--only` to allow a fixed set. With `--own-cores`, `--hold-cores` or `BERTH_STRICT_ON=1`, `--on` is strict too.
- Ask for what you need: a task that needs more than `--mem` gets killed (137), on some servers a little later than on others, over `--timeout 1h` stops it (124). Tools see only their own cores.
- "last 5 runs of this: peak … --cpu 2 --mem 2 would do" at the end means that you book much more than you use and others wait for it. Take the smaller size next time.
- All cores busy: the files are sent all the same, then the command waits: "waiting for 8 cores, 2 before it". The time limit counts from its start.
- `--urgent` goes in front of tasks that came up to five minutes earlier. It is only for the check before a merge that others wait for, not for your own runs.
- `berth front ID|NAME` puts a task that waits already before all others, the urgent ones too. Only on the word of the owner.
- When they fit, the files of the task are in the server's memory, and installs and builds are fast. On a small server and on a guest they are on its disk. `--disk 20` gives them more room; "no space left on device" means it was too little. For something huge (over 40 GB): `--files disk`.
- Files back: `--collect dist --collect 'report/*.xml'`, into `berth-out/ID` or `--out DIR`. They were made by the task: do not run or trust them more than the code that made them. Files named `HEAD` or in `.git` are left out.
- Public repository without a local copy: `--clone https://github.com/x/y#branch`. Nothing to send: `--no-tree`.
- The image has Node 24, pnpm, yarn, bun, Go, Python, uv, cmake and a C compiler. Extra apt packages: `--root`, then `apt-get update && apt-get install -y …`. Playwright: `--image mcr.microsoft.com/playwright:v1.60.0-noble`, the version of your lockfile.
- Needs a git repository inside the task: `--git`.
- For scripts: `--result FILE` (also for `berth exec` and `berth fetch`) writes how it ended as one JSON: `result`, `exit_code`, `reason`, `crash`, times. It is written without room (`no-room`) and when berth fails (`error`) or is interrupted too. `"fetchable": true` means that the command may still run, or that its result is kept: `berth fetch` with the `id` from the file, and do not start it again. The old file is deleted at the start, so no file means that berth itself did not live to the end.
- Your berth was killed, the Mac slept or the link broke: the command goes on without it, for up to an hour. `berth fetch ID --out DIR` waits for the end and brings the output, the exit code and the `--collect` files; they are kept for a day. The ID is in the first lines of the run and in `berth status`. Do not start the command a second time before you have asked. SIGTERM leaves the command running too (143, and the `berth fetch` to type is printed); Ctrl-C cancels it.
- `starting over` means that the command was cut off before its end and begins from its beginning. One that has ended is not started again: if its output or its `--collect` files are lost, berth says so, and exits with 125 if files are missing or if nobody knows how it ended. There are rare exceptions, such as a server that loses its power in the very moment in which the command ends. If a second run would do harm (a deploy, a migration, a payment, a message to people), always pass `--no-retry`: berth then never starts the command twice and stops with an error instead.
- Package downloads are cached per project. For code you do not trust (somebody's PR in your checkout) always add `--no-cache`. A broken cache: `--fresh-cache`.

## Several commands

```sh
id=$(berth up --as docs-check --cpu 4 --mem 8)
berth exec "$id" -- 'pnpm i'
berth push "$id"                 # after edits; --clean also drops node_modules and deleted files
berth exec "$id" -- 'pnpm test'
berth pull "$id" coverage
berth rm "$id"                   # always, also after a failure
```

Input: `berth exec "$id" --stdin -- 'psql -f -' < dump.sql`, the same with `berth run --stdin`: all of stdin, 64 MB at most, checked for secrets like the tree. Without `--stdin` a command gets no input, and berth refuses (2) when there is some. In a `cat list | while read …` loop give berth `</dev/null`; `done < list` works as it is.

A box that has stood idle for 30 minutes is removed with everything in it; after 10 your next `berth run` under the same name reminds you. If it has to wait longer, say so when you make it: `--hold 2h`. Processes that go on in it without a `berth exec` do not count as work.

A box waits for a main server and never goes to a spare one by itself: it would hold cores and memory there for hours. To keep a box on a spare server deliberately, use `--only NAME` with `up` or `run --keep`.

Splitting a slow test suite: do not start ten `berth run`, each of which builds the same thing again. Take one box, build once, and run the parts side by side in it. For Go:

```sh
berth run --as docs-check --cpu 6 --mem 8 -- 'cd pkg && go test -c -o /tmp/t . || exit 1
  /tmp/t -test.count=1 -test.run "^Test[A-M]" > /tmp/1 2>&1 & a=$!
  /tmp/t -test.count=1 -test.run "^(Test[^A-M]|Example|Fuzz)" > /tmp/2 2>&1 & b=$!
  bad=0; wait $a || bad=1; wait $b || bad=1; cat /tmp/1 /tmp/2; exit $bad'
```

Run the binary from the directory of its package, take the exit code of every part, and check with `-test.list` that no test is left out.

One command runs at a time, and the next ones wait for it, up to 20. `push` works beside it. Between commands the cores go to whoever needs them, so a box that only stands there holds memory, not cores; `berth exec` gets them back or waits, `--wait 5m` at most (30 minutes by default). "it did not start" with 75 means that the time was over: nothing of the command ran, send it again.

What goes on after its command (`nohup … &`, a dev server) shares one core as soon as others need cores. A long job of that kind, or a measurement, needs `berth up --hold-cores`: the cores stay from the first command until `berth rm`, so remove the box at once when you are done. `push` leaves out what `up` or `run --keep` left out with `--exclude`, from another Mac too. A file sent with `--allow` needs that flag again on another Mac. It remembers its own `--exclude` as well. If it says it does not know what was left out (77), push from the Mac that made the box or repeat every `--exclude`; `--exclude ''` means nothing was. A second `push` at the same time waits for the first. Background processes live on until `berth rm`. A box is lost when its server restarts, so keep nothing there that you cannot make again.

## "a program inside crashed"

`crashed (node: SIGTRAP)` in place of `failed` means that a program in the task was ended by a crash. That may be no failed test: look for a test that really failed before you change code. When berth says nothing about a crash, that proves nothing: it sees nearly every crash of node, but few of small programs.

`node: SIGTRAP` is mostly a bug of Node 24 (nodejs/node#66366) that hits tests with WebAssembly. When you see it, or a suite with WebAssembly that fails now and then without a failed test, run it as `node --no-wasm-code-gc --test` or `npx tsx --no-wasm-code-gc --test`. The option does not work in `NODE_OPTIONS`. Elsewhere it is not needed.

## When it says no

| Code | Meaning | Do |
| --- | --- | --- |
| 77 | a file, a variable or the input looks like a secret | `--exclude PATH`. A committed fake key in tests: `--allow PATH`. `--remember` keeps the choice for the project. Never rename or encode a real key to get it through |
| 75 | no room or no cores in time (`--wait`, 5 min), or no server is large enough, and Boat could not take it or is off; the command did not start | read the message. Full: try again with a longer `--wait 30m`. Too large: ask for less. Otherwise tell whoever gave you the task. Do not run it on the Mac |
| 125 | berth or the server failed, not your command | read the message, `berth status`. "the outcome is unknown": it may still run, so do not repeat it, use the `berth fetch` that is printed |
| 2 | wrong flags, or input without `--stdin` | read the message, `berth run --help` |

Spare servers run live services. A task goes there only when the main ones are full, runs from the disk, and may be stopped and started again when the services need the machine.

Full fleet: the task waits in the queue. After `--wait` it goes to Boat if that is switched on: the `boat` command is signed in on this Mac, and `berth run --help` shows `auto` as the default of `--boat`. `--boat never` keeps a task away from it. Where it is off, `--boat auto` switches it on for one run: only on the owner's word. Without Boat the task ends with 75. Nothing ran, so send it again with a longer `--wait`. On Boat `--collect`, `--image`, `--stdin` and `up` do not work. A task that queues stays in its place while a server is being updated, until `--wait` is over; do not start it a second time. If a server loses a task, or gives it up for its services, the task starts again on another one: use `--no-retry` for commands that must not run twice.

`berth status` shows machines, tasks and the queue; `berth logs ID --follow` shows an output; `berth ps ID` shows what runs in a task and on which core; `berth stop ID` stops a task.

Tasks of other agents and other Macs are open to you. Do not read, change or stop them: touch only what was started under your own `--as`. The machines of one owner trust each other fully, and whoever logs in over ssh as root has the whole server, so never let another machine in, take a server out of work (`drain`) or add an image prefix without the owner's word.

## A GPU machine

It costs real money. Rent one only when the owner's task says so; without the owner's word, ask first. A message that the key of a Runpod account is missing (code 2) means that GPU machines are not set up here: tell whoever gave you the task, and do not ask for the key in the chat.

```sh
berth gpu types                                       # cards to be had now, price for a card and an hour
berth gpu up --type 'RTX 4090' --as docs-train        # --count 2 --disk 100 --image …; about half a minute
ssh -F …/gpu-ab12cd.conf gpu-ab12cd                   # the command `up` prints: you are root there
scp -F …/gpu-ab12cd.conf gpu-ab12cd:/root/result .    # rsync: -e 'ssh -F …/gpu-ab12cd.conf'
berth gpu rm gpu-ab12cd --as docs-train               # as soon as you are done
```

- After 30 minutes without work the machine deletes itself **with its disk**. Nothing can be brought back: fetch results as soon as they exist. Work is a busy card, a tenth of a processor core, or half a megabyte a second of reading and writing, by any process, `nohup` and `tmux` included, and every new login. An open session that does nothing is not work, and neither is a model that only sits in memory.
- Open sessions get a warning 5 minutes before. To hold a machine that only waits: `berth gpu keep ID --for 2h --as …`, 4 hours at most at a time, again as often as needed; `--for 0` ends it.
- Take the cheapest card that fits. `--cloud community` is cheaper, but the hosts are private: nothing confidential there. `auto` takes secure machines first and community ones when there are none.
- No keys, tokens or personal data on the machine or in its image. The ssh key is for this machine only and stays on your Mac.
- You can keep or delete only what the same `--as` rented from the same Mac. `--human` is for people and works only at a terminal. Machines not made by berth are out of reach.
- `berth gpu list` shows who holds what, how busy its cards are, until when and for how much. A card that has been less than 10% busy for over 20 minutes gets a WARNING with its price: fetch the results and delete the machine, or say why it has to stay. For work that keeps only the processor busy take a cheaper card. Pass every WARNING on to whoever gave you the task. If your job takes longer than 24 hours, tell them beforehand: a warning comes once a day.

## Not possible

Docker or nested containers inside a task, 32-bit programs (for both use Boat or another virtual machine, if the owner has one; otherwise say that it cannot run here), Xcode and signing (stay on the Mac), real credentials, private networks and Tailscale from inside a task, inbound ports.
