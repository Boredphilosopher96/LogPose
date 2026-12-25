# LogPose

LogPose is a database for vectors and ordinary data together, written in [Blood](https://github.com/anomalyco/blood). It aims to be faster than Milvus, Cassandra and other NoSQL databases, with proper indexes on every field and not only on vectors.

**Status:** early. `blood/` holds the interfaces, and most bodies are stubs or slow reference versions. There is no server to run yet.

## Layout

- `blood/`: the engine, one package per module under `blood/lp/`
- `blood/CONTRACTS.md`: what each module owns, its invariants, how each is proved, and the build order. Start here.

## Build and test

Blood needs Clang 16 or newer, on Linux x64, Linux arm64 or macOS 15+ arm64. The version is pinned in `blood/workspace.blood`.

```bash
curl -fsSLO https://raw.githubusercontent.com/anomalyco/blood/v0.0.22/tools/install/install.sh
sh install.sh --version 0.0.22
export PATH="$HOME/.blood/bin:$PATH"

cd blood
blood pkg fetch
blood check
blood lint
blood test
```

CI runs the same commands on every pull request that changes `blood/`.

## License

MIT. See [LICENSE](LICENSE).
