# Third-party parts

Berth itself is under the [MIT License](LICENSE). The command line tool and the agent use the Go standard library and nothing else.

| Part | Where | License |
| --- | --- | --- |
| Golos Text | `app/bundle/fonts/GolosText-*.ttf` | SIL OFL 1.1, [text](app/bundle/fonts/OFL-GolosText.txt) |
| Martian Mono (condensed cut) | `app/bundle/fonts/MartianMonoCn-*.ttf` | SIL OFL 1.1, [text](app/bundle/fonts/OFL-MartianMono.txt) |

The fonts may be passed on with Berth, together with those texts. They may not be sold on their own.

## Not in this repository

- **Blood**, the language Berth.app is written in ([blood-lang.org](https://blood-lang.org)), is under the MIT License. `app/build.sh` downloads a pinned version of its compiler and checks the archive's sum. The compiler is not in this repository. A built `Berth.app` has parts of Blood's runtime and UI library inside, so whoever passes on a **built** app has to pass on Blood's `LICENSE` and `THIRD-PARTY-NOTICES.md` too. `build.sh` puts both into the app, under `Contents/Resources/licenses`.
- **The image that tasks run in** is built on your own server from `internal/agent/Containerfile`: official images of Node.js, Go, Bun and uv, pinned by digest, and packages of Debian. Each part has its own license. Berth does not hand out this image.
- **podman, crun, nftables, xfsprogs** come from the server's own distribution.
- **Boat** and **Runpod** are paid services of other companies. Both are optional and off until you set them up.
