# Berth.app

A window that shows the whole fleet: machines, tasks, the queue and the history. Written in [Blood](https://blood-lang.org) (`pkg/ui`), for macOS on Apple silicon only.

The app never touches the network and never sees a key: it runs `berth` and reads its stdout by [the contract](../docs/status-json.md). The compiler itself keeps the network shut: `package.blood` doesn't grant `.Net`. The `.Fs` grant is there for one file, `load.json` with the load of the last hour in the app's folder in `~/Library/Caches`; only `src/cache.blood` works with files.

```
./build.sh                    # checks, tests, build/Berth.app
./build.sh --install          # the same, then installs into ~/Applications
./shots.sh                    # takes the pictures for the README again, needs build/Berth.app
./update-blood.sh 0.0.24      # builds with another version of Blood; replaces the app only if everything passed
./update-blood.sh --rollback  # brings the previous build back; run it again to undo that
```

- The version of Blood and the checksums of its archive and installer are pinned in `blood.toolchain`. The compiler is downloaded by the first build into `~/Library/Caches/berth-blood` (another place: `BERTH_BLOOD_ROOT`), 230 MB for a version. A `toolchains/v…` folder you don't need can be deleted, the script puts it back when it has to.
- The identifier of the app is `BUNDLE_ID` in `common.sh` and nowhere else: `Info.plist` gets it during the build, and the app asks its own bundle. If you change it, the app starts with fresh settings and an empty cache, and `build.sh --install` won't replace an app with the old identifier.
- `BERTH_WAIT_FOR` is a command that tells whether this Mac has room for a build: its last line starts with `ok` when it does. A build waits for that for up to 10 minutes. Without the variable it starts at once.
- The previous build is kept in `~/Library/Application Support/Berth/previous`.
- The app looks for `berth` in `BERTH_BIN`, then at `~/.local/bin/berth`.
- The app contains parts of Blood, so the build puts the license and the third-party notices of Blood into `Contents/Resources/licenses`. Without those files there is no build.

## Languages

The window speaks English and Russian. It takes the first of the preferred languages of macOS: Russian if that is Russian, English otherwise. `--lang en` and `--lang ru` override it.

Every word, number format and plural form stands in `src/lang.blood`: a phrase is a function that holds both languages, so a phrase without one of them doesn't compile. `src/lang_tests.blood` says every phrase in both. The build stops if Russian letters turn up in any other source file (tests aside), or if a phrase is missing from the tests.

An error that comes from `berth` is shown as it is, unless it is in the other language: then the window names the command that explains the refusal.

## Look at it without a fleet

```
BERTH_BIN=$PWD/testdata/berth BERTH_FAKE_MODE=demo build/Berth.app/Contents/MacOS/Berth
BERTH_BIN=$PWD/testdata/berth build/Berth.app/Contents/MacOS/Berth --shot out.png --after 4 --theme light --pick bear-7f3k2m
```

The modes of the made-up `berth` are described at the top of `testdata/berth`: `demo` is the fleet on the pictures, `all` shows every kind of machine at once, `problems` shows trouble. With `--shot` no window appears, `pkg/ui` draws the picture by itself. Other options: `--view map` or `--view overview`, `--zoom 10|30|60`, `--node NAME` (selects a machine, `gpu-…` too), `--pick ID` (selects a task), `--waiting ID` (selects a task in the queue), `--hover X,Y` (the pointer over the lanes), `--wide-log`, `--width`, `--height`, `--ask`, `--count` (how many times it drew).

The view, the zoom, day or night, the colors of projects and the places of machines on the map are kept in the settings of the app (`defaults read` with its `BUNDLE_ID`). To try things out, set `BERTH_SETTINGS=name`: the app takes a separate set and a separate cache (`~/Library/Caches/name`) and leaves your layout alone. Without it `--shot` reads and writes nothing.

## What is where

- The numbers at the top are the real load of all machines that answer: servers, spares (`class: guest` and `kind: watched`) and Macs. "Free for tasks" is how much can still be booked on the servers that take tasks right now; Macs and watched machines don't count.
- **Overview** is a record by core. A server has a lane for each core, and a task is a rectangle on its cores. The strokes inside are work, and the height of a stroke is the load of the core. The hatching on the right is the booking until `expires_ms`, a red edge is an error, a solid band is a reboot. The other machines take one line each, every one with its own scale.
- "crash" instead of "exit 1" means that a program inside the task crashed (`crash` in the history), and the test may not be to blame. If the word isn't there, it doesn't mean that nothing crashed.
- A finished task without a single record for its time (the agent was restarted) is filled more densely and has no strokes: the task was there, its load wasn't recorded.
- Lanes marked `?` are tasks whose cores are unknown: an old agent started them.
- **Map** has one scale for everything: a square is a core, a cell is 1 GB. A wire is a task, a dashed one is the queue. The dashed plates Boat and RunPod are outside services that `berth` can use if you set them up; it works without them.
- **GPUs** are visible only while they are rented. On the map it is a node in the place of the RunPod plate, under the servers, with a purple wire from the Mac that rented it; on the overview it is a line with the number of machines and the price per hour. A rectangle is a card, and the height of its fill is its load; a cell is 1 GB of video memory (more on very large machines, and then it says so). If there are no numbers or they are older than 4 minutes, there is a `?`. "busy" means that the last check saw the card or the processor at work. The warnings from `gpu_warnings` stand under the top line on both tabs; `gpu.blood` picks them by code and `lang.blood` has the words. You can't delete a machine from the app: the lower part shows a command for the terminal, and a click copies it.
- "on bear itself" means that the task was started on the server, through its socket (`client: root`). It has no wire.
- If there is no first answer for 10 seconds, the window names the path to `berth` and goes on counting. The app leaves a silent `berth` alone for 2 minutes: macOS may be waiting for your permission, and a new start would ask again.
- The lower part is shared: the selected task, its processes, the tail of its log and a ready command for the terminal. `berth ps` and `berth logs` run only while a task is selected and the window is visible.
- The name of a machine on the screen is its label from `berth label`; in commands the app uses the real name.

The record of the load comes in pieces, in the field `tracks`. The app keeps the last hour in memory. Nobody else records the load of Macs and watched machines, so once a minute and on exit the app puts it into the cache, and reads it at the start. The time when the app wasn't running stays empty.

## How it is built

| File | What it does |
| --- | --- |
| `lang.blood` | every word, number and span of time, in English and in Russian |
| `words.blood` | cleans foreign text, small arithmetic |
| `snapshot.blood` | reads a line of the contract |
| `feed.blood` | how fresh the data is, failures of the CLI, pauses between attempts |
| `tracks.blood` | the record of the load: joins pieces with overlaps and gaps, reads core numbers |
| `cache.blood` | the load of the last hour between two starts: a file in the cache |
| `procs.blood` | the table of processes from `berth ps` |
| `app.blood` | the state and the clicks |
| `screen.blood` | turns the state into words and shares; the window is drawn again only when the result has changed |
| `trace.blood`, `trace_view.blood` | the overview: which task was on which cores and when, joining strokes, finding what is under the mouse; and the drawing |
| `gpu.blood` | rented GPUs in words: the node, the line, the warnings, the lower part |
| `low.blood`, `low_view.blood` | the lower part of the window |
| `map.blood` | the map without a window: sizes, layout, wires, saving and reading places |
| `map_app.blood` | the mouse on the map: moving, zooming, dragging, selecting |
| `map_screen.blood`, `map_view.blood` | which machines and wires there are; and the drawing |
| `ink.blood` | the colors of day and night, the fonts from `bundle/fonts`, small things for drawing |
| `view.blood` | the top of the window, the question, the message, and all parts put together |
| `proc.blood`, `lines.blood` | a child process without threads and without waiting |
| `desk.blood` | asks AppKit about the theme, the language, whether the window is visible and the pinch of the trackpad (`pkg/ui` 0.0.23 doesn't tell), keeps the settings in NSUserDefaults |
| `main.blood` | the loop that ties it all together |
