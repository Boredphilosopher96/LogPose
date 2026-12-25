# Repository guidelines

- Read `blood/CONTRACTS.md` before you change code. It holds the rules for every module, and the invariants with their proofs.
- Blood is young and changes often. Read `blood guide` for the pinned version rather than relying on memory.
- Work in `blood/`. `blood test` is the inner loop, but it only compiles code that tests reach. `blood lint` covers the rest, including everything `blood check` does. CI runs both.
- Everything must earn its place by the value it gives: code, tests, CI, settings and docs. Delete what doesn't.
- Don't keep backwards compatibility. The product has no users yet, so choose the best design.
