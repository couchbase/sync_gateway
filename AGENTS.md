# Couchbase Sync Gateway

Sync Gateway is a horizontally scalable web server that securely manages access and synchronization between Couchbase Lite clients and Couchbase Server. Written in Go, it exposes REST and BLIP (WebSocket-based) APIs.

## Build & Test

```sh
go build -tags cb_sg_enterprise,cb_sg_devmode -o bin/sync_gateway .   # Enterprise Edition
go test -tags cb_sg_enterprise,cb_sg_devmode ./...                    # unit tests, in-memory Rosmar backing store
```

- **Enterprise Edition is the default** — pass the `cb_sg_enterprise,cb_sg_devmode` build tags on every Go command unless you were specifically asked to test Community Edition. EE also needs SSH access to a private repo — see [docs/BUILD.md](docs/BUILD.md).
- **Community Edition** is what you get with no build tags: `go build -o bin/sync_gateway .` / `go test ./...`. Only drop the tags when CE behaviour is what's being tested.
- **If the EE dependencies can't be fetched** (no SSH access to the private repo), fall back to CE and say explicitly that the results are CE-only.
- **CI runs both**: GitHub Actions (`.github/workflows/ci.yml`) builds and tests CE; Jenkins (`Jenkinsfile`, `.ci/jenkins/integration-build.sh`) runs EE.
- **Integration tests** against a real Couchbase Server are covered in [docs/TESTING.md](docs/TESTING.md): starting a local cluster with `integration-test/start_cbs.py`, the `SG_TEST_*` environment variables, and the bucket pool.
- **Python tooling** (`tools/`): See [tools/AGENTS.md](tools/AGENTS.md).
- **Lint**: CI enforces `.golangci-strict.yml`; reproduce it locally with `pre-commit run golangci-lint --all-files`. Some conventions are enforced here rather than written down — the linter message explains the fix.
- **CI layout**: everything CI-only lives in `.ci/` — `retry.sh`, the shared pipeline helpers (`jenkinsHelpers.groovy`, `slack_usernames.yaml`), and the Jenkins job definitions under `.ci/jenkins/`. Scripts meant to also be run by hand (`build.sh`, `test.sh`, `integration-test/*.sh`, `integration-test/start_cbs.py`) stay where they are. The root `Jenkinsfile` stays put because Jenkins multibranch pipelines discover it there.
- **CI tools** are pinned by `tool` directives in `go.mod` and run as `go tool <name>` — `gotestsum`, `addlicense`, `goimports`, `goveralls`. No install step is needed. `cbdinocluster` is pinned in its own module: `go -C integration-test/tools tool cbdinocluster`.

Git: `main` is the current in-development version. Released versions and backports live in `release/x.y.z` branches. Feature branches are named `CBG-xxxx` after the Jira ticket.

## Architecture Overview

The entry point is `main.go`, which calls `rest.ServerMain()`. The runtime object hierarchy is `ServerContext` → `DatabaseContext` → `DatabaseCollection`. Each HTTP request is handled by a short-lived `handler` struct; BLIP (WebSocket) replication uses `BlipSyncContext`/`blipHandler`. Three listener ports: Public (:4984), Admin (:4985), Metrics (:4986).

## Key Concepts

- **Channels** — primary access-control mechanism. A sync function assigns documents to channels; users/roles are granted channel access. Special channels: `!` (all docs) and `*` (public).
- **Sync functions** — JavaScript (ES5) executed per-collection on every doc write. API: `channel()`, `access()`, `role()`, `requireUser()`, `requireAccess()`, `throw()`.
- **Documents & revisions** — each document has a revision tree stored in the `_sync` xattr. Key types: `Document`, `SyncData`, `Body`, `DocumentRevision`.
- **BLIP protocol** — binary WebSocket-based replication protocol used by Couchbase Lite clients.
- **DCP** — streaming mutation feed from Couchbase Server; powers import processing of external writes.
- **Inter-SG replication** — `ActiveReplicator` with Push/Pull for SG-to-SG sync (ISGR).
- **Caching** — `RevisionCache` (LRU, sharded) + `ChannelCache` (per-channel change feeds).
- **Database states** — Offline → Starting → Online → Stopping (+ Resyncing).
- **Configuration** — `StartupConfig` (server-level, file/CLI) vs `DbConfig` (per-database); persistent config stored in Couchbase Server.
- **Editions** — EE is gated behind the `cb_sg_enterprise` build tag; CE is what builds without it. Edition-specific implementations live in paired `*_ce.go` / `*_ee.go` files.

## Conventions

These apply when you write code and when you review it.

### JSON

Call `base.JSONMarshal`, `base.JSONUnmarshal`, and `base.JSONDecoder` rather than `json.Marshal`, `json.Unmarshal`, and `json.NewDecoder` — EE swaps in `jsoniter` underneath, and direct calls silently bypass that. Importing `encoding/json` for types such as `json.RawMessage` or to implement `json.Marshaler` is fine and common.

### Logging

Use the context-aware wrappers — `base.InfofCtx`, `base.WarnfCtx`, `base.DebugfCtx`, `base.TracefCtx` — so log keys and redaction are applied. Wrap User Data (doc IDs, document contents, usernames, PII) in `base.UD()` and metadata (db names, config keys) in `base.MD()`. Never log credentials, tokens, or keys. Auth flows are basic auth, session-based auth, and OIDC (`auth/oidc.go`).

### Testing

Rosmar (in-memory) is the default backing store.
Assertions use the wrapper packages `github.com/couchbase/sync_gateway/testing/require` and `github.com/couchbase/sync_gateway/testing/assert` (thin wrappers around testify) — `require` to stop the test, `assert` to continue.
REST-level tests use `rest.NewRestTester(t, &rest.RestTesterConfig{...})`; bucket-level tests use `base.GetTestBucket(t)`.
Rosmar is not fully feature-compatible with Couchbase Server, so anything leaning on server behaviour (DCP, XDCR, GSI, xattrs, collections) should be exercised in both modes.

### REST API changes

Changing a handler, query parameter, or response schema means updating the OpenAPI specs in [docs/api/](docs/api/README.md). The `redocly-lint` pre-commit hook and the `openapi` CI workflow gate this, along with `yamllint`. To lint the specs by hand, run `npm ci` and then `npm run lint:openapi` — that script runs the version pinned in `package.json` and passes `--config=.redocly.yaml`.

### Xattrs are mandatory (SG 4.0+)

Xattr mode is the only supported mode on `main`. New code must assume xattrs are enabled — do not add `UseXattrs` checks, non-xattr write/read branches, or config surfaces that let xattr mode be turned off.

The one preserved carve-out is **read-side migration of pre-existing non-xattr documents** already in a bucket: that gradual-migration path must keep working so older data is upgraded on access. No new code path should _produce_ non-xattr data.

When touching an existing `UseXattrs` check, prefer simplifying toward the xattrs-on branch and deleting the alternative, unless the code is part of the read/migration path above.

### Concurrency

Be mindful of performance implications, such as mutex contention, race conditions, and other concurrency-related issues.

Pair every `Lock()` with a `defer Unlock()` and every `RLock()` with a `defer RUnlock()`, taken immediately after the lock. A manual `Unlock()`/`RUnlock()` is skipped on an early return or a panic. If the critical section must end before the function does, move it into its own function or a closure so that the `defer` still covers it.

### Idle KV and query ops

Capella's free-tier hibernation treats a cluster as idle when Couchbase Server's `kv_ops` minus Sync Gateway's `idle_kv_ops` stat did not rise, and the same for `n1ql_requests` minus `idle_query_ops`. So every KV op and query that background work makes on a node with no clients must be counted in `NumIdleKvOps` or `NumIdleQueryOps`. This covers loops such as the config poll, heartbeats, the offline database state poll, the ISGR status reporter, DCP checkpoints, and scheduled tombstone compaction (the only background work that runs a query). On a node with no clients, the counts must match Couchbase Server's exactly: a missed op keeps an idle cluster awake. A client request only needs its main op left out of the idle count.

Only Enterprise Edition with GSI, as Capella runs it, has to be right, and mostly on a single node. Multi-node, CE and views paths are nice to cover but not required at the expense of code complexity.

- Prefer a counting wrapper: `base.NewIdleKVOpDataStore(ds)` for a `DataStore`, and `sc.bootstrapContextFor(true)` or `BootstrapConnection.WithKVOpStat` for bootstrap metadata. The wrappers count each KV op a call makes, including fallback reads, CAS retries and helper calls, and leave out the failed ops that `kv_ops` leaves out.
- When the op is deep in shared code and a wrapper does not fit, a direct `NumIdleKvOps.Add(n)` or `NumIdleQueryOps.Add(n)` is fine (DCP checkpoints and compaction queries do this). Count what the call really sends to Couchbase Server.
- Exact counts matter only on a node with no client requests. During a client request (REST or BLIP), the op it was made for (the doc read or write, or the query) must not be counted as idle, so `kv_ops - idle_kv_ops` rises and the cluster stays awake. Other ops in the same request, such as metadata reads, can be counted as idle or not; the result is the same, so do not report them as idle-ops bugs. When a helper runs both as background work and as the main op of a client request, pass an `idle bool` and choose from it.
- Unit tests for new background work should check that the idle stat rises by at least the expected count (see `rest/idle_kv_ops_test.go`). Other background work also adds to it, so check a lower bound. The exact match is checked by the weekly [E2E-IdleOps-Weekly](https://jenkins.sgwdev.com/job/E2E-IdleOps-Weekly/) Jenkins job, which runs the idle ops test from couchbase-lite-tests on an idle node for 1.5 hours.

### Comments

Code comments explain the _intent_ or _reasoning_ behind an implementation, rather than just restating what the code does.

Comments describe the code as it is now, not how it used to behave, and not which ticket changed it — `git blame` and the PR carry that history. A ticket reference is fine when it points at outstanding work (`TODO: CBG-1234`).

### Loops

`for` loops need sufficient exit conditions and must not be prone to infinite loops. Prefer expressing the exit condition in the loop declaration itself, rather than relying on `break` statements within the loop body.
