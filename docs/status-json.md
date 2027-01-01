# The JSON of `berth`

What an app or a script can read. The app that comes with berth never uses the network and reads no keys: it starts `berth` on the same Mac and reads its stdout.
New fields may appear at any time: skip a field you do not know. When the meaning of a field changes, `schema` grows.

## A snapshot of the fleet

`berth status --json` prints one object. `berth status --json --watch --interval 2` prints such an object on one line (NDJSON) every N seconds, for as long as stdout is open. Close the pipe and the process ends. The first line comes within 6 seconds, even when some machines are silent. A machine that has not answered by then is `offline` with the `error_code` `connecting`; a line with its answer, or with the reason why there is none, follows as soon as that is known.

```json
{
  "schema": 1,
  "time_ms": 1798207200000,
  "interval_ms": 2000,
  "machines": [{
    "name": "bear",
    "label": "Attic",            // how to show this machine to people; without the field show name
    "kind": "server",            // server | launcher (a Mac: it only starts tasks) | watched (only looked at, never gets tasks)
    "class": "primary",          // primary | guest (live services of its own, a low ceiling); empty for a launcher
    "state": "online",           // online | offline | draining (taken out of work) | pressured (its live services are short of room, it takes no new tasks)
    "error": "",                 // why it is offline, in one line
    "error_code": "",            // connecting (asked for the first time, may still answer: no trouble yet) | unreachable (no link) | denied (the server does not let this Mac in) | busy (its live services are short of room) | silent (the Mac has not reported for long) | empty
    "self": false,               // true for the machine that berth runs on
    "last_seen_ms": 1798207199000,
    "latency_ms": 38,
    "agent_version": "0.1.0",
    "cpu_total": 32,             // cores of the machine
    "cpu_limit": 30,             // how many of them are for tasks (0 for a launcher)
    "cpu_reserved": 12,          // how many cores are taken now: by commands, and by boxes that hold on to theirs
    "cpu_used": 7.4,             // the real load of the whole machine, in cores
    "mem_total_mb": 257000, "mem_limit_mb": 230000, "mem_reserved_mb": 48000, "mem_used_mb": 31000,
    "disk_total_gb": 930, "disk_limit_gb": 400, "disk_reserved_gb": 80, "disk_used_gb": 210,
    "disk_store_gb": 64,         // of what is used: berth's caches, images and logs
    "disk_tasks_gb": 25,         // of what is used: files and layers of tasks on the disk
    "boot_ms": 1798100000000,    // when the server was started; no field: not known
    "cpus_tasks": "1-30",        // which cores Berth gives to tasks
    "free": {                    // what a new task can really get now; only for a server
      "cpu": 18,                 // cores promised to nobody: neither to a running command nor to one that is about to start
      "late_cpu": 30,            // how many cores a task may ask for if it is ready to wait for them with its files in place
      "late_mem_mb": 115000,     // and how much memory there is for it; no such fields: the server takes none of these (a spare server or an old agent)
      "mem_mb": 182000,          // for a guest this counts the memory of its services, so it can be less than limit − reserved
      "files_mb": 90000,         // how much of this memory files may take; 0 for a guest
      "disk_gb": 320,
      "kept_for": "q-9d2k"       // the room is kept for this request, which has waited for more than two minutes; no field: for nobody
    }
  }],
  "boxes": [{                    // what takes up room right now
    "id": "bear-7f3k2m",
    "machine": "bear",
    "state": "running",          // creating | running (a command is running) | idle (a long-lived box without a command) | removing
    "agent": "atlas-tests",      // who started it (--as)
    "client": "desk",            // from which Mac
    "project": "atlas",
    "command": "pnpm i && pnpm test",
    "image": "berth/base",
    "keep": false,               // a box that stays for a whole job
    "cpu": 4, "mem_mb": 8192, "disk_gb": 20,
    "mem_booked_mb": 9216,       // what is booked now, files included, if the agent says it
    "cpus": "1-3,17",            // its cores now; empty: it has none, because it waits for them or stands without a command. cpu is what was ordered
    "cpu_used": 3.1, "mem_used_mb": 2100, "disk_used_mb": 900,
    "files": "memory",           // where its working files are: memory | disk; "" from an old agent
    "created_ms": 0, "started_ms": 0,   // started_ms: the start of the current command, 0 if there is none
    "expires_ms": 0              // when the lease ends by itself if nobody renews it; for a task whose client is gone up to an hour ahead: it runs to its end, and `berth fetch <id>` brings its result
  }],
  "queue": [{
    "request_id": "q-9d2k", "agent": "docs-check", "client": "laptop", "project": "site", "command": "npm test",
    "cpu": 6, "mem_mb": 16384, "since_ms": 0, "machines": ["bear", "fox"],
    "coming": true,              // its files are still on their way, and until they are there it holds no cores and no memory. No field: they wait on the server, or will go into the box
    "box": "bear-7f3k2m"         // the command waits for cores in this box, its files are there already; no field: it waits for room
  }],
  "history": [{                  // newest first, up to 200
    "id": "bear-2kd91x", "machine": "bear", "agent": "atlas-tests", "client": "desk", "project": "atlas", "command": "go test ./...",
    "result": "ok",              // ok | failed | timeout | oom | stopped (by a person or an agent; with code 75 it did not get its cores and never began) | evicted (taken off for the sake of live services) | client-lost (whoever started it is gone) | lost (the agent of the server was restarted)
    "exit_code": 0,
    "crash": "node: SIGTRAP",    // a program inside crashed: name and signal, or only the signal; see below
    "cpu": 4, "cpus": "1-3,17", "mem_mb": 8192, "mem_peak_mb": 3100, "cpu_seconds": 212.5,
    "started_ms": 0, "finished_ms": 0, "duration_ms": 0,
    "wait_ms": 412000,           // how long it waited for room on this server, from the first refusal
    "wait_for": "cores",         // what it waited for longest: cores | memory | disk | older (the room was kept for somebody who had waited longer) | files (there was room, and its files were on their way)
    "send_from_ms": 0, "send_to_ms": 0, "send_bytes": 1830211,  // when its files travelled before this command, and how many bytes
    "send_core_s": 0, "send_mem_gb_s": 0,   // core seconds and GB seconds of memory that the task held while its files travelled; if they came before the box, only laying out the tree is left. No fields: nothing travelled, or an older agent
    "cores_wait_ms": 0,          // how long it waited for cores when its files were already there
    "same": "5f0c1b2a9d3e4f67"   // equal for runs of one and the same thing
  }],
  "gpus": [{                     // rented GPU machines; [] if there are none
    "id": "gpu-ab12cd",
    "type": "RTX 4090", "count": 1,     // the card, and how many are in the machine
    "agent": "docs-train",       // who holds it (--as)
    "client": "desk",            // from which Mac
    "state": "busy",             // starting | busy (there was work at the last look) | idle (the countdown runs) | unguarded (the guard inside is silent, the second layer decides) | stopped (it stands still and will soon be deleted)
    "image": "runpod/pytorch:…", "disk_gb": 50,
    "created_ms": 0,
    "expires_ms": 0,             // when it will be deleted if there is no more work; for starting: when it will be deleted if it does not come up
    "keep": false,               // whether somebody holds it with berth gpu keep
    "keep_until_ms": 0,          // until when that holds it, 0 if nobody does
    "cost_per_hour": 0.89,       // dollars an hour for the whole machine, without the disk
    "spent": 1.27,               // dollars since it was rented, berth's estimate, disk included
    "last_seen_ms": 0,           // when Runpod last answered about this machine
    "cards": [{                  // what each card says about itself; no field: not measured, or older than 2 minutes
      "util_pct": 87,            // load
      "mem_used_mb": 11481, "mem_total_mb": 97887,
      "temp_c": 64, "power_w": 412.5, "power_limit_w": 600
    }],                          // what a card does not report has no field
    "cards_ms": 0,               // when that was measured
    "low_util_min": 0            // for how many minutes in a row the cards have stood idle, see below; no field: not measured, which is not zero
  }],
  "gpu_warnings": [{             // warnings about money and about the watch over GPU machines; [] if there are none
    "code": "old",               // see below
    "gpu": "gpu-ab12cd",         // if it is about one machine; for stray: its name and its ID at Runpod
    "text": "gpu-ab12cd of docs-train@desk, 1 × RTX 4090, is 25 h old and has cost $21.40"
  }],
  "tracks": [{                   // the record of the load, only with --watch; nothing new: no field
    "machine": "bear",
    "from_ms": 1798207194000, "step_ms": 2000,
    "cores": ["aabk", "kk.k"],   // a string for each core, a character for each sample; only for class: primary
    "total": [94, 101, -1, 120]  // the whole machine, in tenths of a core
  }]
}
```

Lists of cores (`cpus`, `cpus_tasks`) are written the way Linux does it: `1-3,17`. Agents older than this version write every core by itself into `boxes[].cpus`, `1,2,3,17`, and the lines of the history that they made have no `cpus`.

### The record of the load

Sample `i` describes the `step_ms` milliseconds that ended at `from_ms + i*step_ms`; `from_ms` is a multiple of `step_ms`. The time is that of the server's clock, the same as in `started_ms` and `finished_ms` of its tasks.

- `cores[n]` is core `n`: `a` is 0%, `b` 10%, …, `k` 100%, a dot means no data. All strings of a piece and `total` have the same length.
- `total` is `-1` where there is no data. Pauses, a clock that was set and a machine that slept give "no data", not zeros and no jump.
- A core is busy with everything but idling and waiting for the disk, as in `cpu_used`. Time that the host of a virtual machine took away (steal) counts as busy too.
- The server remembers an hour, up to 1800 samples, in memory, and writes it to its disk once a minute: after a restart of the agent there is a gap, not an empty record. The first answer of a server brings all of it, later ones only what is new. Usually that is the first line, but a server that was silent sends its hour later.
- After a lost link the missing part comes, and after a restart of the agent, or when its clock was set back, everything comes again. Pieces of one machine may overlap, and several may come in one line: sort them by time, and trust what came later.
- Spare servers (`guest`) and Macs have only `total`. A Mac reports every 30 seconds while `berth status --watch` is open on it, and its number stands for the whole time since the report before. `watched` machines have no record.

`berth status --json` without `--watch`, and the table for people, do not contain the record.

`wait_*`, `send_*` and `cores_wait_ms` are counted by the server. No field means zero, or an old agent that did not measure. For the second and later commands of a long-lived box they hold only what came after the command before. `same` is a hash of project, image, directory, variables and command without commit hashes: it is equal for runs of one and the same thing, and old lines do not have it. The last frame of a command's output can also have `hint`: a line that says that earlier runs needed less. It is not in the history.

`disk_gb` of a task is the room for its files. With `files: memory` they lie in memory on top of `mem_mb`; `mem_used_mb` does not count them and `disk_used_mb` does. In `history`, with `files: memory`, the fields `mem_mb` and `mem_peak_mb` include the files. `mem_reserved_mb` of a machine includes the memory that was given to files.

`boxes[].mem_mb` stays what was ordered for processes. In the line of each minute `load.boxes[].mem_request_mb` shows the same order, and `load.boxes[].mem_mb` includes the whole allowance for files in memory. The optional `mem_booked_mb` in both lists is what is booked for this one task, files included. When it gives out room the agent limits all savings together to 40% of the memory for tasks. So `mem_reserved_mb` of a server can be more than the sum of what its boxes have booked. If they all grow at once, what the server reports ends at `mem_limit_mb`.

On a main server `machines[].memory_step` shows the memory step that is in force, in percent. At 25 the agent takes back unused grants, at 20 it puts new working files on the disk by default (`free.disk_first: true`), at 15 it takes nothing new, at 5 it stops one task at a time. The steps add up. The last one begins with the first reading, the others after two in a row. Each ends after a minute above its threshold. `boxes[].memory_step` holds the step at the moment the box was given out. In ordinary times, on a spare server and with an old agent these fields are missing. Only `free.disk_first` is always there on a server that was set up with less than 4.5 GB of memory.

When a task is stopped for want of memory, the result in `history` and in the `done` line is `evicted`. `reason` holds what was ordered, what was used with files in memory included, what was left on the server and advice for the next run. If an idle box has already had commands, the box itself has the suffix `.0` in this line. The results of its earlier commands stay.

After the first grant of extra memory a task gets the fields below in `boxes`, in `history` and in the record (`load.boxes`, `box`, `done`). They speak of the whole life of the container, also for `berth up`. With an old agent, and before the first grant, they are missing. The original `mem_mb` keeps its meaning.

| Field | What it shows |
| --- | --- |
| `mem_grows` | How often the agent raised the limit. Memory that is given back does not reset it. |
| `mem_max_mb` | The hard limit now, in MB, with the allowance for files. For a command that has ended: at the moment of its end. |
| `mem_largest_mb` | The highest limit that was given in that time, in MB. The real peak of use is still in `mem_peak_mb`. |
| `mem_files_mb` | The fixed allowance for files in memory, with what the kernel needs for them. With files on the disk the field is missing and the allowance is zero. |

For example, with `--mem 1 --disk 1 --files memory` the limit at the start is 2176 MB. Of these, 1152 MB are for files and the kernel's records of them. After one full grant `mem_max_mb` is 2720, the line in the terminal shows a growth from 1024 to 1568 MB, and the tmpfs still holds 1 GB. While the limit is above the original one, `mem_reserved_mb` includes all that was given.

`error` is a technical line in English, for a tooltip. For people an app shows a sentence of its own by `error_code`. `watched` machines have only `*_total*` and `*_used*`; `cpu_limit`, `mem_limit_mb`, `disk_limit_gb` and the bookings are always 0, and `class` is empty. Their numbers are renewed every 10 seconds, and `last_seen_ms` says when exactly; numbers older than 40 seconds come as `offline`. `berth` refuses `drain` and other actions on such a machine.

`cards` is measured by the second layer (`berth gpu watch`) on the Mac with the key, one for all, at most every 15 seconds: `nvidia-smi` through Runpod, without ssh. The guard does not take that for work, and the numbers lie apart from the book of machines, so they have no influence on when a machine is deleted. AMD cards have no numbers.

`low_util_min` says for how many minutes in a row the mean over 5 minutes of the busiest card has been below 10%, counted from the first reading of the first such five minutes. 0 means that the card works. The field is missing while there are too few readings: fewer than ten in 5 minutes, a hole of more than a minute between them, the last one older than 2 minutes, or a card that does not report its load. After a hole or a silent card the count starts anew. So "more than 20" does not mean that every reading was below 10%: a short check does not break the count.

A line of the queue with `box` has the number of the command itself in `request_id`, `bear-7f3k2m.2`: `berth logs` and the history go by it. The box is in `boxes` too: `idle` if nothing runs in it, or `running` if the command waits for the end of the one before.

A machine has `only_for` while it is kept for one name (`berth drain bear --except docs`): `agent` says for whom, `others` how many tasks of others are still there. `state` is `draining` then. With machines of several owners only those of the owner it is kept for see it; for the others the server is just `draining`.

When the machines on the list of a server belong to several owners, a task of somebody else stands in `boxes` and `queue` with `agent: "another-owner"`, `client: "unknown"`, empty `project`, `command` and `image`, and an ID that finds nothing. Its sizes, load and times are the real ones. `history` has no entries of others, and `machines` not the Macs of others. In `berth record` others have only `load` and `box` lines, without names as well.

`queue[].since_ms` is when the client began to wait, not when it came to this server: after a restart of the agent it can be earlier than the restart itself.

`gpus` is renewed every 30 seconds at most, on a Mac without the Runpod key once a minute. The rest of the snapshot does not wait for it: until there is an answer the picture before comes, and `last_seen_ms` shows how old it is. While a machine has work, `expires_ms` moves on with every renewal.

`gpu_warnings[].code`: `day`: more than $25 spent in 24 hours; `balance`: less than $30 on the account; `balance_old`: the balance has been unknown for more than 15 minutes; `trouble`: no full picture of the machines for more than 5 minutes; `watch`: the second layer does not run on the Mac with the key; `silent`: the guard inside the machine is silent; `old`: the machine is older than 24 hours; `low_util`: the machine has a `low_util_min` above 20, the text has its price for an hour, and it counts as new at most once an hour for each machine; `stray`: Runpod has a machine with a name like berth's that is not in berth's book, and berth will not delete it; `book`: the book of machines cannot be read, and then `gpus` is empty although there may be machines. `text` is a technical line in English: do not take numbers from it. A warning stays in the snapshot for as long as it is true.

`label` is the name that somebody gave the machine on this Mac (`berth label`): up to 24 characters, no control characters. It is for the eye only: commands take `name`, and `machine`, `client` and `machines` in tasks, queue and history hold `name` too. Labels of other Macs do not come here. A new label is there in the next line of `--watch`.

`disk_total_gb` is the whole disk of the machine, and what people should see. `disk_limit_gb` is how much of it berth can give to tasks; that is not the size of the disk. On servers the used part divides like this: the system = `disk_used_gb − disk_store_gb − disk_tasks_gb` (not below zero), caches and images, tasks; free = `disk_total_gb − disk_used_gb`. An old agent, Macs and `watched` machines have no `disk_store_gb` and `disk_tasks_gb`, or 0 in them: then only "used" and "free" are known.

What to add up over the fleet. The load is `cpu_used`, `mem_used_mb` and `disk_used_gb` out of `*_total*`, for all machines but `offline` ones. The room for tasks is `*_limit* − *_reserved*`, for servers whose state is `online`; show that of `class: guest` by itself. If there is `free`, trust it more: a spare server can have room by its bookings and no memory left. A server that takes no tasks has zeros in `free`; an old agent does not have the field. Do not add these two to each other. Boat is not in the snapshot.

Optional are `cards`, `cards_ms`, `low_util_min`, `label`, `error_code`, `cpus`, `cpus_tasks`, `boot_ms`, `free` and `late_*` in it, `box` (in the queue), `only_for`, `tracks`, `reason`, `crash`, `wait_*`, `send_*`, `cores_wait_ms`, `same` (in the history) and `error` (of a task).

The comments above are for reading only, the real output has none. All `*_ms` moments are Unix time in milliseconds.

### A task whose client is gone

A command that has started goes on without it: to its `--timeout`, but for an hour at most. All that time it is in `boxes` as `running`. When it has ended, the box disappears, `history` has an ordinary result (`ok`, `failed` …), and its code, output and `--collect` files stay on the server for a day: `berth fetch <id> --out <directory>`. `client-lost` in `history` means that nobody came back within the hour, or that the task ran on a server that cannot do this (`guest` or an old agent).

### A program crashed, not a test

`crash` appears only with `result: failed`; the value of `result` itself has not changed. If the field is there, a program inside the task crashed, and the exit code may say nothing about a test. If it is not there, that **does not prove** that nothing crashed: the agent does not see everything (the numbers are in the [reference](https://github.com/lubluniky/berth/blob/main/docs/reference.md#crashes)), and an older agent does not write the field. Without it an app or a script should claim nothing.

`node: SIGTRAP` is a name and a signal, from the kernel's log. A signal without a name (`SIGABRT`) comes only from the exit code of the command itself (128 + signal). The name of the program is chosen by somebody else's code: show it as text.

### The file of `--result`

`berth run`, `berth exec ID` and `berth fetch ID` with `--result FILE` write one JSON at the end: the fields of a line of `history` and two more.

- `wait_ms` is how many milliseconds the run waited for room and cores, on all servers and with all repeats. In `history` the same name means only the wait for room on one server.
- `fetchable: true` means that the result of this run can still be had: `berth fetch <id>`, with the `id` from the same file. The command either still runs on the server without a client, or has ended and its output lies there. Do not start it a second time. Without the field there is nothing to fetch: the outcome is in the file already, or the command was taken off or never began.

`exit_code` is always the exit code of `berth` itself. Usually that is the code of the command, and then the other fields are about the command. If `berth` ended in another way than the command, `result` says where everything stopped and `reason` says why, and how the command ended if it did; there is no `crash` then.

| `result` | `exit_code` | What happened |
| --- | --- | --- |
| `no-room` | 75 | there was no room or there were no cores, the command did not begin |
| `refused` | 77 | a file, a variable or the command looks like a secret |
| `usage` | 2 | wrong flags; which ones is said in the error output and not in the file, because there could be a secret among them |
| `error` | 125 | Berth or the server failed, or the command has ended and its `--collect` files did not come; with `fetchable` the outcome is unknown, or the files wait on the server |
| `interrupted` | 130 | Ctrl-C: `run` and `exec` took the command off. With `fetchable` they did not: it was `fetch` that was interrupted, which leaves another's command alone, or the server did not answer to the cancelling |
| `interrupted` | 143, 129 | SIGTERM or SIGHUP: the client went away. With `fetchable` the command goes on or has already ended; without it, it did not begin |

An old server does not keep a command without its client: there SIGTERM and SIGHUP give 130 too.

On Boat `machine` is `boat` and `result` is `ok`, `failed` or `timeout`; nothing is known there about crashes. The old file is deleted at the start, also when the flags are wrong. No file means that `berth` did not live to the end, for example because of a `kill -9`: the command may go on then, and its number is in `berth status`. If the path itself is no good (a directory, a link, a `/` at the end, no place to write), `berth` refuses at once with code 2 and does not touch what lies there.

## Processes of a task

`berth ps <id> --json` prints one line, with `--watch` a line every 2 seconds (`--interval`) for as long as the task lives:

```json
{"id":"bear-7f3k2m","time_ms":1798207200000,"more":0,"procs":[
  {"pid":5101,"ppid":0,"core":13,"cpu_pct":0,"rss_mb":3,"seconds":21,"command":"/bin/bash -c go vet ./..."},
  {"pid":7233,"ppid":5101,"core":14,"cpu_pct":102,"rss_mb":63,"seconds":0,"command":"compile -o /tmp/…"}]}
```

- Only processes from the cgroup of the task itself, nested ones included. `berth` never speaks of other processes of the server.
- A parent stands before its children. `ppid` 0: the parent is not in this list. `core` is the core on which the process ran last, `seconds` how long it has lived.
- `cpu_pct` is the share of one core between this look and the one before, more than 100 for processes with several threads. The first answer measures half a second.
- At most 200 processes, the busiest ones together with their parents; the others are counted in `more`. If there are more than 1000, the agent looks at 1000 of them only.
- `command` has up to 300 characters, without control and invisible ones. It is the text of somebody else's code. `[name]`: the process has no arguments, usually because it is about to end.
- While a task is being created `procs` is empty. When the task has ended the command exits with code 0. If there is no such task, or the agent is old, the code is not 0 and the reason is in stderr.
- A `berth` older than this version took `ps` for `status` and prints a snapshot of the fleet with code 0 for `berth ps <id> --json`: it has no field `procs`.

The agent counts nothing while nobody asks.

## The record of a server's work

`berth record [--on <server>] [--since 12h]` prints JSON lines: what the servers wrote down about themselves. Without `--on`, all servers one after the other; each one's lines come in the order in which they were written, and a line about the end of a command or a box can stand a little later than its time. `--since 0` is all there is: up to 14 days and up to 64 MB for a server. Without `--since`, a day. If a server did not answer or the link broke, the others are printed, the reason is in stderr and the code is not 0. An agent older than this version keeps no record.

Every line has `time_ms`, `kind` and `machine`. Skip a `kind` you do not know.

```json
{"time_ms":1798344000000,"kind":"start","machine":"bear","version":"0.1.0"}
{"time_ms":1798344060000,"kind":"load","machine":"bear","load":{"state":"online",
  "cpu_limit":30,"cpu_reserved":8,"cpu_used":5.2,"mem_limit_mb":100000,"mem_reserved_mb":17664,"mem_used_mb":21000,"disk_limit_gb":400,"disk_reserved_gb":5,
  "boxes":[{"id":"bear-2kd91x","request_id":"7c1m","agent":"docs-check","project":"site","state":"running","cpu":8,"mem_mb":17664,"disk_gb":10,"files":"memory",
    "cpu_used":4.9,"cpu_seconds":212.5,"mem_used_mb":2100,"created_ms":0,"started_ms":0}],
  "queue":[{"request_id":"9d2k","agent":"shop-api","client":"laptop","project":"shop","cpu":24,"mem_mb":8192,"disk_gb":10,"since_ms":0,"for":["cores"]}],
  "track":{"machine":"bear","from_ms":1798344002000,"step_ms":2000,"cores":["akd","faa"],"total":[5,10,3]}}}
{"time_ms":1798344100000,"kind":"done","machine":"bear","done":{}}
{"time_ms":1798344101000,"kind":"box","machine":"bear","box":{"id":"bear-2kd91x","request_id":"7c1m","agent":"docs-check","client":"laptop","project":"site","cpu":8,"mem_mb":17664,"disk_gb":10,"files":"memory",
  "result":"ok","commands":1,"cpu_seconds":240.1,"created_ms":0,"stopped_ms":0,"wait_ms":412000,"wait_for":"cores","send_from_ms":0,"send_to_ms":0,"send_bytes":1830211,"send_core_s":0,"send_mem_gb_s":0}}
{"time_ms":1798344130000,"kind":"left","machine":"bear","left":{"request_id":"9d2k","agent":"shop-api","client":"laptop","project":"shop","cpu":24,"mem_mb":8192,"disk_gb":10,
  "how":"withdrawn","since_ms":0,"last_ms":0,"wait_ms":95000,"wait_for":"cores"}}
```

- `start`: the agent has started. Everything that ran before that has ended.
- `load`, once a minute: what is given out, what is used, who stands in the queue and what was missing for them the last time (`for`). Empty `boxes` and `queue` mean "empty", and then there are no lines until that changes. `mem_mb` includes files in memory, as in the history.
- `track` in `load` is the load since the line before, a sample every two seconds, a minute and a half at most. The fields are those of `tracks` in `berth status --json --watch`: `from_ms`, `step_ms`, `total` in tenths of a core and `cores`, a string for each core, in which `a` is 0%, `k` 100% and a dot no sample. A spare server writes only `total`. The first line after a restart or a replacement of the agent may repeat up to a minute and a half that is already written: join them by `from_ms`. The file `/var/lib/berth/track-off` takes the field away without a restart. Agents older than this version do not have it.
- `done`: a command has ended. In the record the fields of `history` can be joined by `pattern` and `advice`.
- `box`: a box is gone: when it was made, when it gave back its cores and memory (`stopped_ms`), how long it waited, how much processor time went into its whole life, receiving its files included.
- `left`: a request has left the queue of this server without room. `how: withdrawn`: the client took it off: it gave up, was interrupted **or got room on another server**, which this server cannot tell apart. To find out, look for a `box` (or a box in `boxes` of `load`) with the same `request_id` on another server: a client asks all servers with one number. An old agent did not write the number with the box; then compare `agent`, `project` and `created_ms` around `time_ms`. `how: silent`: the client stopped asking for 45 seconds; `time_ms` and `wait_ms` then go up to its last question (`last_ms`), although it may have kept its place in the line for up to 45 seconds more. `mem_mb` here is without files. Such requests are not in `history`.
- A restart of the agent forgets the queue: a client asks again with the same `request_id` and says itself how long it has waited (believed up to an hour). With an old client the wait begins at zero. A replacement of the agent in place (an update while tasks run) keeps queue, tasks and record, and writes no `start`.
- `queue` in `load` also has the commands that wait for cores: they have a `box`, and the box itself is in `boxes` without cores at work.

### The advice in the line of a command

`pattern` is a hash of the project and the full command without numbers and commit hashes. With it commands can be compared even after the field `command` was cut.

For a command on a main server `cpu_weight` in `load.boxes` and `done` shows the last confirmed weight of the cgroup. Urgent commands, and those that were put in front, begin with 150. After that the weight is 150 for each core that is wanted, 10000 at most. The agent counts the time that threads ran and waited for the processor. From the second reading on, every new thread that runs or waits for the processor counts as one core until the next reading. The estimate is never below the real use of the processor. If there is no such data, or more than 256 threads, only the use of the processor counts. Of the last two estimates the agent takes the larger, subtracts 0.1 and rounds up, between 1 and the number of cores that were asked for. If threads are seen at work and a core is shared with a running box of six CPUs or more, a demand of up to 1.25 cores counts as one, to allow for a small helper. With an estimate of one core the weight falls to 100 in that case. After a move, or a replacement of the agent, the estimate starts at one core. For all others the weight of the whole box is 100, for short ones 120 in their first 30 seconds, for those that are not urgent 80 after an hour. With the weights turned off the whole box has 100. Commands whose cores were not given out with the command, guests and old versions do not have the field.

An example of `advice` in `done`: `{"cpu":2,"mem_mb":1430,"how":"pattern","runs":4}`. It is an estimate from the moment the command came in, before it waited for cores. It changes no limit, no output of the command and nothing in `berth status`. With `same` or `pattern` a main server goes by `cpu` when it decides whether the command may share cores with others; `core_rule` says what let it in: `full` (room for all it asked for), `use` (by this estimate), `short` (known to be short) or `off` (the rule is turned off).

The agent takes the first level `how` on which this server has at least three good runs with measurements. In this order they are `same`, `pattern`, `agent` (the same `--as` in the project) and `project` (the whole project). `runs` says how many were taken, the last 20 at most. `cpu` is the highest mean number of busy cores, rounded up. `mem_mb` is the highest peak plus 30%, rounded up to a MB, 256 MB at least. Files in memory count too. After the same command was stopped for want of memory, the estimate is not below the present limit and the one that failed.

The rule is the same on spare servers. If there is too little data, if the agent is old, or if the file `/var/lib/berth/advice-off` is there when the command comes in, there is no `advice`. Removing the file brings it back without a restart.

## Live output

`berth logs <id> --tail 200 --follow` is plain text, stdout and stderr together, with terminal control sequences cut out (`--plain`, which is on by default outside of a terminal). The process exits when the command has ended or its lease was taken away.

## Actions

| Command | What it does |
| --- | --- |
| `berth stop <id> --json` | stops a task and removes its container |
| `berth drain <machine> --json` | it takes no new tasks, those that are there go on to their end |
| `berth undrain <machine> --json` | puts it back to work |

Each prints `{"ok":true}` or `{"ok":false,"error":"…"}` and exits with 0 or not 0. The answer comes within 15 seconds.

An app cannot delete a GPU machine: `berth gpu rm <id> --human` works in a terminal only, and a person types it. An app can show that command and let people copy it.

The text in `project`, `command` (of processes too), `agent`, `error` and in live output is somebody else's data. Show it as text, do not run it, and cut what is long.
