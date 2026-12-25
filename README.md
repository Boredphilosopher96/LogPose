# LogPose

LogPose is a database for vectors and ordinary data together, written in [Blood](https://github.com/anomalyco/blood). It aims to be faster than Milvus, Cassandra and other NoSQL databases, with proper indexes on every field and not only on vectors.

**Status:** early. One server stores, indexes and searches collections, and keeps them through a crash. There is no replication and no authentication yet, and the comparison with other databases is still to be measured.

## Layout

- `blood/`: the engine, one package per module under `blood/lp/`
- `blood/HTTP.md`: the API
- `blood/CONTRACTS.md`: what each module owns, its invariants, how each is proved, and the build order. Start here.

## Build and test

Blood needs Clang 16 or newer, on Linux x64, Linux arm64 or macOS 15+ arm64. The version is pinned in `blood/workspace.blood`.

```bash
curl -fsSLO https://raw.githubusercontent.com/anomalyco/blood/v0.0.22/tools/install/install.sh
sh install.sh --version 0.0.22
export PATH="$HOME/.blood/bin:$PATH"

cd blood
blood pkg fetch
blood lint
blood test
```

## Run

```bash
BLOOD_CPU=native blood build lp.main.main -o logpose
ulimit -n 65536 # each data file holds two descriptors
./logpose --dir data
curl localhost:7700/health
```

It needs Linux with io_uring. Docker's default profile blocks that, so a container needs `--security-opt seccomp=unconfined`.

## License

MIT. See [LICENSE](LICENSE).
