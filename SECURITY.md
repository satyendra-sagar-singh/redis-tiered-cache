# Security Policy

## Supported Versions

| Version      | Supported |
| ------------ | --------- |
| 0.x (latest) | ✅        |

## Reporting a Vulnerability

**Please do not report security vulnerabilities through public GitHub issues.**

Instead, use one of these private channels:

- **GitHub private vulnerability reporting** (preferred): [Report a vulnerability](https://github.com/satyendra-sagar-singh/redis-tiered-cache/security/advisories/new)
- **Email:** satyendra.sagar@icloud.com with subject `[SECURITY] redis-tiered-cache`

You can expect an acknowledgement within 72 hours. Please include a description of the issue, steps to reproduce, and the affected version(s). Coordinated disclosure is appreciated — a fix will be prioritized and credited to you in the release notes unless you prefer otherwise.

## Scope

The library's security boundary is the isolation it claims to provide: keys stay inside their namespace, locks are not stealable, cached payloads are parsed defensively, and credentials never leave the connection layer.

Reports of particular interest:

- **Namespace or tenant isolation failures** — any key-building, tag, or `namespace()` bug that lets one namespace read, overwrite, or invalidate another's entries, including through the shared L1 map or a key that escapes its prefix
- **Collisions with reserved internal keys** — an application key that lands on a `__tag` or `__lock` index and corrupts invalidation or mutual exclusion
- **Payload-parsing flaws** — malformed or hostile envelopes causing crashes, out-of-bounds reads, unbounded memory growth (decompression bombs), or ReDoS via revived `RegExp` values
- **Lock fencing weaknesses** — any path where a holder can release or extend a lock it no longer owns, defeating the compare-and-swap token
- **Credential and data leakage** — connection passwords, TLS material, or cached values appearing in error messages, `CacheError.toJSON()`, event payloads, or logs
- **Denial of service through a cache path** — an unhandled rejection, a hot loop, or an unbounded scan reachable from ordinary cache operations

Out of scope:

- Vulnerabilities in Redis, ioredis, or the optional codec packages themselves
- An attacker who already has write access to your Redis serving you incorrect values — a cache returns what is stored, and this library does not authenticate its backing store
- Compromised application servers, which necessarily hold your Redis credentials
- Stale reads within the documented consistency model: best-effort Pub/Sub invalidation, the `memory.ttl` staleness window, replication lag on replica reads, and `write-all` cluster divergence
- Duplicate loader execution under lock timeout or Redis failure, and reuse of the distributed lock for side-effecting operations — both are documented design properties, not defects
