# Contributing

## Getting started

```bash
npm install
npm test          # hermetic — no Redis server required
```

## Commands

| Command                 | Purpose                                              |
| ----------------------- | ---------------------------------------------------- |
| `npm test`              | Run the suite.                                       |
| `npm run test:watch`    | Watch mode.                                          |
| `npm run test:coverage` | Coverage with thresholds enforced.                   |
| `npm run typecheck`     | `tsc --noEmit` across src, test, bench and examples. |
| `npm run lint`          | ESLint with type-aware rules.                        |
| `npm run format`        | Prettier.                                            |
| `npm run build`         | ESM + CJS + type declarations via tsup.              |
| `npm run bench`         | Benchmark suite.                                     |

With a Redis available, the integration suite activates:

```bash
docker run -d -p 6379:6379 redis:7-alpine
REDIS_URL=redis://localhost:6379 npm test
```

## How the tests are structured

The entire suite runs against an **in-memory driver** implementing the same `CacheDriver` contract as ioredis. That is why stampede protection, pub/sub invalidation across simulated instances, cluster failover and circuit breaking are all deterministic and take under two seconds with no server.

```ts
const server = new FakeRedisServer();
const instanceA = createTestCache({}, server); // two "processes"
const instanceB = createTestCache({}, server); // one Redis
```

Failure injection models what real outages do:

```ts
server.inject({ failAlways: true }); // Redis is down
server.inject({ failNext: 2 }); // transient blip
server.inject({ latencyMs: 300 }); // Redis is hanging
```

The `test/integration/` suite covers what only a real server can verify — Lua script validity, `SET NX PX` semantics, SCAN cursor termination, binary round-tripping — and skips automatically without `REDIS_URL`.

## Writing tests

**Test behaviour, not implementation.** `expect(loader).toHaveBeenCalledTimes(1)` after 100 concurrent `wrap()` calls is a real guarantee. `expect(cache._locks.size)` is not.

**Prefer the injectable clock over real waiting.** `ManualClock` makes TTL behaviour deterministic:

```ts
const clock = new ManualClock();
const store = new MemoryStore({ clock });
clock.advance(1001);
```

Real `setTimeout` is only appropriate where actual concurrency is under test.

**Assert the reasoning, not just the result.** A test named `'does not stall wrap() waiting for a lock that Redis cannot grant'` documents why the code is shaped the way it is. Several bugs in this package were found by tests written that way.

## Code conventions

- **Strict TypeScript.** No `any` in `src/`. `unknown` plus a narrowing check instead.
- **Comments explain _why_.** The code already says what it does. Comment the decision, the alternative rejected, and the failure mode avoided.
- **Constructor injection.** Classes receive collaborators; they do not construct them. All wiring lives in `createCache()`.
- **No singletons, no module-level mutable state.** Two independently configured caches must be able to coexist in one process.
- **Never break the driver seam.** Core code must not construct a Redis command. If you need a new capability, add it to `CacheDriver` with cache-level semantics and implement it in each adapter.

## Architectural changes

Read [docs/architecture.md](docs/architecture.md) first — most of the non-obvious decisions are documented there with the alternatives that were rejected and why. If you disagree with one, that document is the place to argue with; open an issue quoting the section.

Changes that need discussion before a PR:

- Anything altering the on-disk payload format (breaks rolling deploys).
- Anything changing the consistency model.
- New required dependencies. Optional integrations must load through dynamic `import()` and be declared as optional peers.

## Pull requests

1. A test that fails before your change and passes after.
2. `npm run lint && npm run typecheck && npm test` clean.
3. Coverage thresholds still met.
4. Documentation updated when behaviour or configuration changes.
5. A changelog entry.

Commit messages follow Conventional Commits: `feat:`, `fix:`, `perf:`, `docs:`, `refactor:`, `test:`, `chore:`.

## Releasing

1. Update `CHANGELOG.md`.
2. `npm version <patch|minor|major>`.
3. `git push --follow-tags`.

Pushing a `v*` tag triggers the publish workflow. It verifies the tag matches `package.json`, then runs `npm publish` — where `prepublishOnly` gates the release on typecheck, tests, build and `check:package`. Publishing uses npm trusted publishing via OIDC, so no npm token is stored in the repository.

The **first** publish of a new package cannot use OIDC: trusted publishing is configured on the package's npmjs.com settings page, which requires the package to exist. Publish `0.1.0` manually (`npm login && npm publish`), enable trusted publishing for the GitHub repo, and every release after that goes through the workflow.

The `npm_config_dry_run=false` in `check:package` is load-bearing, not noise. `npm publish --dry-run` exports `npm_config_dry_run=true`, which the nested `npm pack` inside `attw --pack .` inherits — no tarball gets written and the check fails with `ENOENT`. Clearing the flag keeps `npm publish --dry-run` working as a release preview.
