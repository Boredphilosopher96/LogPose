# Repository guidelines

LogPose is a database engine written in Blood. All engine code is in `blood/`.

## Before you change code

- Read `blood/CONTRACTS.md`. It holds the rules for every module, and the invariants with their proofs.
- Blood is young and changes often. Read `blood guide` for the pinned version rather than relying on memory.

## Commands

Run these in `blood/`. The README has the install steps.

- `blood pkg fetch` gets the locked dependencies. Run it once per clone.
- `blood test` is the inner loop. It only compiles code that tests reach.
- `blood check` and `blood lint` cover the rest. Run both before you open a pull request.

Lint errors fail CI. Lint advice does not. Blood 0.0.22 has no formatter.

## Code

- Everything needs a caller or a failure it catches. Delete code, tests and CI that have neither.
- A change to a `pub` item fixes its callers and `blood/CONTRACTS.md` in the same pull request.
- Every fast path has a slow twin, and a seeded test compares them.
- Add tests with each change in behavior.
- Don't keep backwards compatibility. The product has no users yet, so choose the best design.

## Commits and pull requests

- Keep commits small, with short imperative subjects and a scope when it helps, such as `wal: group commits`.
- Fill in `.github/pull_request_template.md`.
- Never commit secrets or local state.
