# Changelog

All notable changes to this project are documented here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.1] — 2026-08-10

### Fixed

- Export `./package.json` from the `exports` map. Without it, `require('redis-tiered-cache/package.json')` failed with `ERR_PACKAGE_PATH_NOT_EXPORTED`, which broke tooling that reads a dependency's manifest to report its version. Normal imports were unaffected.
- Keep `npm publish --dry-run` working. It exports `npm_config_dry_run=true`, which the nested `npm pack` inside `attw --pack .` inherited, so `check:package` failed with `ENOENT` and took the whole `prepublishOnly` gate with it. A real publish was unaffected, which is why CI never caught it.

## [0.1.0] — 2026-08-09

Initial release.

### Added

**Two-tier caching**

- L1 in-process LRU store with TTL, byte-budget eviction, and a tag index.
- L2 Redis store, populated into L1 automatically on a hit.
- Optional deep-clone mode (`memory.clone`) for callers that mutate cached values.

**Cache API**

- `get`, `getWithMeta`, `set`, `delete`, `exists`, `clear`, `touch`.
- `wrap` — read-through with layered stampede protection.
- `getMany`, `setMany`, `deleteMany`.
- `increment`, `decrement` — atomic counters that bypass L1 by design.
- `invalidateTag`, `invalidateTags`.
- `namespace()` views sharing the parent's connections, L1 and subscription.

**Stampede protection**

- In-process request coalescing.
- Distributed lock over `SET NX PX` with compare-and-swap release and auto-extension.
- Stale-while-revalidate with coalesced background refresh.
- Probabilistic early expiration (XFetch).
- Immediate abandonment of lock acquisition when Redis is unreachable, so an outage cannot become a stall.

**Multi-cluster support**

- Named clusters with independent configuration, roles, regions and weights.
- Built-in strategies: `read-primary`, `read-replica`, `read-nearest`, `write-primary`, `write-all`, `write-primary-read-replica`.
- Custom routers, including a factory form that receives the live cluster registry.
- Redis Cluster mode with automatic hash tagging and per-node SCAN.
- Read failover on error; write fan-out with an authoritative first target.

**Resilience**

- Per-cluster circuit breaker using rolling-window failure counting.
- Retry policies: `fixed`, `linear`, `exponential`, `exponential-jitter`.
- Per-operation timeouts, exempting cursor-based operations.
- Fail-open behaviour by default.

**Invalidation**

- Redis Pub/Sub broadcast on every mutation, with origin filtering.
- Optional batching window with flush-on-close.
- Tag invalidation backed by SSCAN-walked Redis Sets.

**Serialization and compression**

- JSON serializer preserving `Date`, `Map`, `Set`, `BigInt`, `RegExp`, `URL`, `Buffer` and non-finite numbers.
- MessagePack serializer (optional peer).
- gzip, brotli and LZ4 compressors with a per-value size threshold.
- Self-describing payload headers, so codec migrations survive rolling deploys.

**Extensibility**

- Plugin system with nine lifecycle hooks, error isolation and a fast path when none are registered.
- `LoggerPlugin` and `MetricsPlugin` built in.
- `CacheDriver` capability interface — bring your own Redis client or backing store.

**Observability**

- Typed event emitter across 18 events; an unobserved `error` never throws.
- Metrics: hit rates by tier, loader executions, coalesced requests, lock outcomes, invalidation volume, circuit trips, and latency percentiles over a bounded reservoir.
- `health()` reporting per-cluster status, circuit state and measured RTT.

**Tooling**

- Full TypeScript types with per-call generics.
- ESM and CJS builds; `sideEffects: false` for tree shaking.
- 273 hermetic tests plus an opt-in integration suite against a real Redis.
- Zero-dependency benchmark suite.

[0.1.1]: https://github.com/satyendra-sagar-singh/redis-tiered-cache/releases/tag/v0.1.1
[0.1.0]: https://github.com/satyendra-sagar-singh/redis-tiered-cache/releases/tag/v0.1.0
