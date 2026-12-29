# Contributing

Issues are welcome: what you ran, what you expected, what came out, and `berth version`. For a hole in security see [SECURITY.md](SECURITY.md).

Berth is developed in another repository, and this one gets releases. So a pull request is not merged here with a button: if it fits, it is carried over and comes back with the next release, with your name in the commit message. For anything larger than a fix, open an issue first.

```sh
./build.sh          # dist/berth, needs Go 1.27
go vet ./...
go test ./...       # on Linux too: much of the agent exists only there
app/build.sh        # Berth.app, Apple silicon only; downloads the Blood compiler once
```

- The Go code uses the standard library only. Please keep it so.
- A fix comes with a test that fails without it.
- Tests must not need root, a network or a real server.
- Made-up names in tests and examples, never those of real machines or people.
