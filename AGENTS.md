# Repository guidelines

LogPose is a database engine written in Blood. All engine code is in `blood/`.

## Before you change code

- Read `blood/CONTRACTS.md`. It holds the rules for every module, the invariants with their proofs, and which lane owns which package.
- Blood is young and changes often. Read `blood guide` for the pinned version rather than relying on memory.

## Commands

Run these in `blood/`. The README has the install steps.

- `blood pkg fetch` gets the locked dependencies. Run it once per clone.
- `blood test` is the inner loop. It only compiles code that tests reach.
- `blood check` and `blood lint` cover the rest. Run both before you open a pull request.

Lint errors fail CI. Lint advice does not. Blood 0.0.22 has no formatter.

## Code

- A change to a `pub` item goes in its own pull request, which updates `blood/CONTRACTS.md` first.
- Every fast path has a slow twin, and a seeded test compares them.
- Add tests with each change in behavior.
- Don't keep backwards compatibility. The product has no users yet, so choose the best design.

## Commits and pull requests

- Keep commits small, with short imperative subjects and a scope when it helps, such as `wal: group commits`.
- Fill in `.github/pull_request_template.md`.
- Never commit secrets or local state.
