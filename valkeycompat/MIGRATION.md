# Migrating from go-redis to valkey-go

[![Go Reference](https://pkg.go.dev/badge/github.com/valkey-io/valkey-go/valkeycompat.svg)](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompat)

This guide explains how to migrate Go applications from [`github.com/redis/go-redis/v9`](https://github.com/redis/go-redis) (or directly from `github.com/go-redis/redis/v8`) to [`valkey-go`](https://github.com/valkey-io/valkey-go) using the [`valkeycompat`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompat) compatibility adapter, and optionally how to move hot paths to the native `valkey.Client` command builder afterward.

---

## Contents

- [1. Prerequisites and Version Compatibility](#1-prerequisites-and-version-compatibility)
  - [1.1 Go and Client Versions](#11-go-and-client-versions)
  - [1.2 Changes in `v1.0.81` (vs. `v1.0.80`)](#12-changes-in-v1081-vs-v1080)
  - [1.3 Valkey Server Command Compatibility](#13-valkey-server-command-compatibility)
  - [1.4 Installation](#14-installation)
- [2. Quick Start](#2-quick-start)
- [3. Client Configuration and Option Mapping](#3-client-configuration-and-option-mapping)
  - [3.1 Standalone Options and Connection URLs](#31-standalone-options-and-connection-urls)
  - [3.2 Connection Pooling, Auto-Pipelining, and Flushing](#32-connection-pooling-auto-pipelining-and-flushing)
  - [3.3 Timeouts and Context Deadlines](#33-timeouts-and-context-deadlines)
  - [3.4 Cluster Mode](#34-cluster-mode)
  - [3.5 Sentinel Mode](#35-sentinel-mode)
  - [3.6 TLS and In-Transit Encryption](#36-tls-and-in-transit-encryption)
  - [3.7 Protocol Mode (RESP3 vs. RESP2), Restricted ACLs, and Protocol Safety](#37-protocol-mode-resp3-vs-resp2-restricted-acls-and-protocol-safety)
- [4. Feature-by-Feature Migration](#4-feature-by-feature-migration)
  - [4.1 Pipelining](#41-pipelining)
  - [4.2 Transactions and Optimistic Locking (`WATCH`)](#42-transactions-and-optimistic-locking-watch)
  - [4.3 Pub/Sub and Sharded Pub/Sub](#43-pubsub-and-sharded-pubsub)
  - [4.4 Lua Scripts](#44-lua-scripts)
  - [4.5 Client-Side Caching](#45-client-side-caching)
  - [4.6 Struct Scanning (`HGetAll.Scan` and `StringCmd.Scan`)](#46-struct-scanning-hgetallscan-and-stringcmdscan)
  - [4.7 Conditional Updates (`SetIFEQ`) and Streams (`XAutoClaimWithDeleted`)](#47-conditional-updates-setifeq-and-streams-xautoclaimwithdeleted)
  - [4.8 Rate Limiting (`valkeycompatrate`)](#48-rate-limiting-valkeycompatrate)
  - [4.9 Unit Testing and Mocking (`valkeycompatmock`)](#49-unit-testing-and-mocking-valkeycompatmock)
  - [4.10 OpenTelemetry (`valkeyotel`, `valkeyotelgcp`) and Hooks (`valkeyhook`)](#410-opentelemetry-valkeyotel-valkeyotelgcp-and-hooks-valkeyhook)
  - [4.11 Google Cloud Memorystore for Valkey (`valkeygcp`)](#411-google-cloud-memorystore-for-valkey-valkeygcp)
- [5. Behavioral Differences, Runtime Panics, and API Compatibility Reference](#5-behavioral-differences-runtime-panics-and-api-compatibility-reference)
  - [5.1 Error Strings, `Nil` Identity, and Return Conventions](#51-error-strings-nil-identity-and-return-conventions)
  - [5.2 Cluster Cross-Slot Panics](#52-cluster-cross-slot-panics)
  - [5.3 Explicit `panic()` Sites in `valkeycompat`](#53-explicit-panic-sites-in-valkeycompat)
  - [5.4 Method Signature Differences](#54-method-signature-differences)
  - [5.5 Missing `UniversalClient`, `Cmdable`, and `*Cmd` Methods](#55-missing-universalclient-cmdable-and-cmd-methods)
- [6. Sample Application Migration](#6-sample-application-migration)
- [7. Direct Migration from `go-redis` v8](#7-direct-migration-from-go-redis-v8)
- [8. Graduating to the Native Command Builder (Optional)](#8-graduating-to-the-native-command-builder-optional)
- [9. Troubleshooting and FAQ](#9-troubleshooting-and-faq)

---

## 1. Prerequisites and Version Compatibility

### 1.1 Go and Client Versions

| Component | Requirement / Reference | Notes |
| :--- | :--- | :--- |
| Go toolchain | **Go 1.26.0+** | Required by `valkey-go`, `valkeycompat`, and `go-redis` v9.23.0+. |
| `valkey-go` | `v1.0.81+` | Latest tagged release; see [Section 1.2](#12-changes-in-v1081-vs-v1080) if upgrading from `v1.0.80`. |
| `go-redis` | `v9.23.0` / `v9.24.1` (or direct from `v8`) | `valkeycompat` targets the `go-redis` v9 `Cmdable` surface; see [Section 7](#7-direct-migration-from-go-redis-v8) for direct single-hop v8 migration. |
| Valkey server | Valkey `7.2`, `8.0`, `8.1`, `9.0`, `9.1`, `9.2` | RESP3 is used by default; set `AlwaysRESP2: true` and `DisableCache: true` for RESP2-only servers or proxies. |

### 1.2 Changes in `v1.0.81` (vs. `v1.0.80`)

Use the latest tagged release (`v1.0.81+`). If your project is still pinned to `v1.0.80`, note the following `valkeycompat` and core fixes shipped in `v1.0.81`:

| Area | On `v1.0.80` | In `v1.0.81+` |
| :--- | :--- | :--- |
| `Watch` callback returning early without `EXEC` | Dedicated connection is returned to the pool without sending `UNWATCH`; call `defer tx.Unwatch(ctx)` inside your callback. | `tx.Close` automatically sends `UNWATCH` (bounded to 1 s) and closes the connection if `UNWATCH` fails. |
| `SetIFEQ`, `SetIFEQGet`, `SetArgs{Mode: "IFEQ"}` | Not present (`SetArgs` panics on `Mode: "IFEQ"`). | Supported on `CoreCmdable`, `Pipeline`, and `valkeycompatmock` (requires non-nil `MatchValue`). |
| `XAutoClaimWithDeleted` | Not present. | Supported on `CoreCmdable`, `Pipeline`, and `valkeycompatmock`. |
| `StringCmd.Scan` | Not present. | Supported, including `encoding.BinaryUnmarshaler` and `*net.IP` round-trips. |
| `XInfoGroups` nil `lag` | Reported as `0`. | Reported as `-1`, matching `go-redis`. |
| `PExpireAt` timestamps after year 2262 | Overflowed `int64` `UnixNano()`, expiring the key immediately. | Uses `UnixMilli()`, preserving far-future expirations. |
| `Eval(ctx, script, keys, nil)` | Panicked on a single `nil` variadic argument. | Drops the single `nil` argument, matching `go-redis`. |
| `GetToBuffer` with buffer smaller than value | Returned partial byte count without draining the remaining reply bytes. | Drains the reply and returns `(0, err)` wrapping `io.ErrShortBuffer`, keeping the connection reusable. |
| Core & ecosystem modules | — | Adds `ClientOption.YieldBeforeFlush`, `VALKEY_NO_PROTOCOL_BUG_PANIC` + `valkey.ErrProtocolBug`, `valkey.IsValkeyNoPerm`, cluster slot-owner learning from `MOVED` replies, default `Sentinel.Dialer` timeout/keepalive, `valkeyotel` `db.cache.source` metric attribute, `valkeyotelgcp` (+ Cloud Monitoring dashboard), and `valkeygcp` (`WithTokenAuth`, `WithZoneAwareReads`, `WithReadYourWrites`, `ImpersonateSA`, `SelectDB` error hint). |

> **Note (`main` / next release after `v1.0.81`):** On `main` (scheduled for the next tagged release), `valkeycompat` also adds `DelExArgs`, `IncrEXInt`, `IncrEXFloat`, `SetIFNE`, `SetIFNEGet` (plus `SetArgs{Mode: "IFNE"}`), `XAckDel`, `XDelEx`, `ErrNoScript`, and `XReadArgs.ID`. Stay on tagged `v1.0.81` until the next release rather than running `go get github.com/valkey-io/valkey-go/valkeycompat@main` on its own, which resolves the root module to `v1.0.81` and fails to build because `valkeycompat` on `main` calls `AsXReadStreams` added on `main`.

### 1.3 Valkey Server Command Compatibility

`valkeycompat` exposes methods for commands introduced across multiple Valkey (and Redis) releases. Calling a command against an older server returns a server error (`unknown command` or `syntax error`).

| Feature / Commands | Minimum Valkey Version | `valkeycompat` / Native Builder Method(s) |
| :--- | :--- | :--- |
| `WAITAOF`, `EXPIRETIME`, `PEXPIRETIME`, `SORT_RO`, `SET ... NX GET` | Valkey 7.2+ | `WaitAOF`, `ExpireTime`, `PExpireTime`, `SortRO`, `SetArgs` |
| `CLIENT KILL MAXAGE`, `CLIENT CAPA redirect`, Lua `os.clock` | Valkey 8.0+ | `ClientKillByFilter`, `StandaloneOption.EnableRedirect`, `Eval` |
| `SET ... IFEQ`, `COMMANDLOG` | Valkey 8.1+ | `SetIFEQ`, `SetIFEQGet`, `SetArgs{Mode: "IFEQ", MatchValue: ...}` (`v1.0.81+`); `COMMANDLOG` via native `client.B().Arbitrary(...)` |
| Hash field expiration (`HEXPIRE`, `HPEXPIRE`, `HTTL`, `HPTTL`, `HPERSIST`, `HGETEX`, `HSETEX`), `DELIFEQ`, `cluster-databases` | Valkey 9.0+ | `HExpire*`, `HPExpire*`, `HTTL`, `HPTTL`, `HPersist`, `HGetEX`, `HSetEX`, `ClientOption.SelectDB` in Cluster mode; `DELIFEQ` via native `client.B().Delifeq()` |
| `MSETEX`, `HGETDEL`, `CLUSTERSCAN` | Valkey 9.1+ | `MSetEX`, `HGetDel`; `CLUSTERSCAN` via native `client.B().Clusterscan()` |
| `DELEX`, `INCREX`, `SET ... IFNE`, `XACKDEL`, `XDELEX`, `HOTKEYS`, Path Hash (`PH*`) | Valkey 9.2+ | On `v1.0.81`, via native `client.B().Delex()`, `Increx()`, `Set()...Ifne()`, `Xackdel()`, `Xdelex()`, `HotkeysGet()`/`HotkeysReset()` (`PH*` via `Arbitrary(...)`). On `main` / next release, `valkeycompat` adds `DelExArgs`, `IncrEXInt`/`IncrEXFloat`, `SetIFNE`/`SetIFNEGet` (and `SetArgs{Mode: "IFNE"}`), `XAckDel`, and `XDelEx`. |

> **Note:** On Valkey 9.0+, `cluster-databases` defaults to `1` (only DB `0`). Setting `ClientOption.SelectDB` to a non-zero index in Cluster mode requires the cluster to be configured with `cluster-databases > SelectDB`; otherwise `NewClient` fails with `DB index is out of range` (or `SELECT is not allowed in cluster mode` on Valkey 8.x and earlier).

### 1.4 Installation

Install the core client and the `valkeycompat` adapter:

```bash
go get github.com/valkey-io/valkey-go
go get github.com/valkey-io/valkey-go/valkeycompat
```

Install optional sub-modules only if your application uses them (each is an independent Go module so unused dependencies are not pulled into your binary):

| Sub-module | Replaces in `go-redis` Ecosystem | Install Command |
| :--- | :--- | :--- |
| [`valkeycompatrate`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompatrate) | `github.com/go-redis/redis_rate/v10` | `go get github.com/valkey-io/valkey-go/valkeycompatrate` |
| [`valkeycompatmock`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompatmock) | `github.com/go-redis/redismock/v9` | `go get github.com/valkey-io/valkey-go/valkeycompatmock` |
| [`valkeyotel`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeyotel) | `github.com/redis/go-redis/extra/redisotel/v9` | `go get github.com/valkey-io/valkey-go/valkeyotel` |
| [`valkeyotelgcp`](https://github.com/valkey-io/valkey-go/tree/main/valkeyotelgcp) | Cloud Monitoring / Cloud Trace exporters (`v1.0.81+`) | `go get github.com/valkey-io/valkey-go/valkeyotelgcp` |
| [`valkeyhook`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeyhook) | `redis.Hook` / `AddHook` | `go get github.com/valkey-io/valkey-go/valkeyhook` |
| [`valkeygcp`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeygcp) | Custom IAM / Token Auth / Memorystore wrappers | `go get github.com/valkey-io/valkey-go/valkeygcp` |

---

## 2. Quick Start

Most `go-redis` applications migrate in two steps: create a `valkey.Client`, then wrap it with `valkeycompat.NewAdapter(client)` and pass the resulting `valkeycompat.Cmdable` wherever `redis.Cmdable` or `redis.UniversalClient` was used.

### Before (`go-redis` v9)

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

func main() {
	ctx := context.Background()

	var rdb redis.UniversalClient = redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:6379",
	})
	defer rdb.Close()

	if err := rdb.Set(ctx, "greeting", "hello", time.Hour).Err(); err != nil {
		log.Fatal(err)
	}

	val, err := rdb.Get(ctx, "greeting").Result()
	if errors.Is(err, redis.Nil) {
		fmt.Println("key does not exist")
		return
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(val)
}
```

### After (`valkey-go` + `valkeycompat`)

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
)

func main() {
	ctx := context.Background()

	client, err := valkey.NewClient(valkey.ClientOption{
		InitAddress: []string{"127.0.0.1:6379"},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close() // Always close the underlying valkey.Client

	var rdb valkeycompat.Cmdable = valkeycompat.NewAdapter(client)

	if err := rdb.Set(ctx, "greeting", "hello valkey", time.Hour).Err(); err != nil {
		log.Fatal(err)
	}

	val, err := rdb.Get(ctx, "greeting").Result()
	if errors.Is(err, valkeycompat.Nil) {
		fmt.Println("key does not exist")
		return
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(val)
}
```

Four immediate differences to notice:

1. **Constructor returns an error:** `valkey.NewClient` connects, authenticates, and detects topology eagerly (unlike `redis.NewClient`, which dials lazily on the first command).
2. **Interface name:** `valkeycompat.NewAdapter(client)` returns `valkeycompat.Cmdable` (concrete type `*valkeycompat.Compat`). There is no exported `valkeycompat.Adapter` type.
3. **Closing the client:** `valkeycompat.Cmdable` does not declare `Close()`. Close the underlying `valkey.Client` directly (`defer client.Close()` or `defer rdb.Client().Close()`).
4. **Nil sentinel:** Replace `redis.Nil` with `valkeycompat.Nil` (an alias of `valkey.Nil`) or check `valkey.IsValkeyNil(err)`.

---

## 3. Client Configuration and Option Mapping

`valkey.NewClient(valkey.ClientOption{...})` is a single universal constructor that replaces `redis.NewClient`, `redis.NewClusterClient`, `redis.NewFailoverClient`, `redis.NewFailoverClusterClient`, and `redis.NewUniversalClient`.

- If `Sentinel.MasterSet` is set, `NewClient` creates a Sentinel client.
- Otherwise, `NewClient` probes the cluster topology (unless `ForceSingleClient: true`, `Standalone.EnableRedirect: true`, or `Standalone.ReplicaAddress` is set) and automatically creates either a Cluster client or a Standalone client.

### 3.1 Standalone Options and Connection URLs

| `go-redis` v9 `Options` (v8 name in parentheses) | `valkey.ClientOption` | Notes |
| :--- | :--- | :--- |
| `Addr` (`"host:port"`) | `InitAddress: []string{"host:port"}` | Set `ForceSingleClient: true` to skip the initial cluster probe on a known standalone server. |
| `Network: "unix"` | `DialCtxFn` (or `valkey.ParseURL("unix://...")`) | Dial `"unix"` inside `DialCtxFn` or pass a `unix://` URL to `ParseURL`. |
| `Username`, `Password` | `Username`, `Password` | Supports Valkey ACL authentication and legacy `AUTH`. |
| `CredentialsProvider` / `CredentialsProviderContext` | `AuthCredentialsFn` | Invoked per connection dial and proactive re-AUTH. |
| `DB` | `SelectDB` | Sends `SELECT` on each new connection when non-zero. |
| `ClientName` | `ClientName` | Sent during connection initialization. |
| `DisableIdentity` | `ClientSetInfo: valkey.DisableClientSetInfo` | Pass `valkey.DisableClientSetInfo` (empty non-nil slice) to omit `CLIENT SETINFO`. |
| `IdentitySuffix` | `ClientSetInfo: []string{valkey.LibName + "(<suffix>)", valkey.LibVer}` | Two-element slice `[libName, libVer]` sets `CLIENT SETINFO` `LIB-NAME`/`LIB-VER`; appending to `valkey.LibName` while keeping `valkey.LibVer` preserves the default library name and version like `go-redis`'s `IdentitySuffix`. |
| `Protocol: 2` | `AlwaysRESP2: true` + `DisableCache: true` | `valkey-go` defaults to RESP3 with client-side caching enabled. |
| `Dialer` | `DialCtxFn` or `DialFn` | `DialCtxFn` receives `ctx`, address, `*net.Dialer`, and `*tls.Config`. |
| `MaxRetries` (default `3`; Cluster uses `MaxRedirects`) | `DisableRetry` + `RetryDelay` | Unlike `go-redis` (which retries all commands, writes included, up to `MaxRetries`), `valkey-go`'s normal error-retry path retries **only read-only commands** (plus native commands marked `.ToRetryable()`) with **no attempt limit**, continuing with exponential backoff + equal jitter (up to `1s`) until the `ctx` deadline (indefinitely if `ctx` has no deadline). Non-retryable writes fail immediately on connection errors. Set `DisableRetry: true` to disable normal error retries, or provide `RetryDelay` returning `-1` (any `< 0`) once `attempts > N` (`attempts` is 1-based, so `attempts > 3` caps single-command retries at 3 like `MaxRetries`; returning `0` retries immediately). For batched pipelines (`DoMulti`), see the note below. |
| `MinRetryBackoff` / `MaxRetryBackoff` | `RetryDelay` | Custom backoff `func(attempts int, cmd valkey.Completed, err error) time.Duration`. |
| `ConnMaxLifetime` (`MaxConnAge` in v8) | `ConnLifetime` | Recycles pipelined connections after this duration (dedicated and blocking connections are not closed). |
| `TLSConfig` | `TLSConfig` | Standard `*tls.Config`; see [Section 3.6](#36-tls-and-in-transit-encryption). |
| `ReadOnly` / `RouteByLatency` / `RouteRandomly` | `Standalone.ReplicaAddress` + `SendToReplicas` | For standalone primary + reader endpoints, `valkey.NewClient` requires `SendToReplicas != nil` (`valkey.ErrNoSendToReplicas` otherwise) and cannot combine `ReplicaAddress` with `EnableRedirect`. See [Section 3.4](#34-cluster-mode) for Cluster replica routing. |

> **Pipeline retry caveats (`DoMulti`):** On normal error retries, Standalone and Sentinel `DoMulti` retry only when every command in the batch is retryable (a mixed `SET` and `GET` pipeline does not auto-retry the `GET`); `ConnLifetime` recovery and `Standalone.EnableRedirect` redirects run outside that check. In Cluster `DoMulti`, `RetryDelay` is evaluated per retryable command, but scheduling is batch-wide: a non-negative delay from another command—or a `MOVED`/`ASK` redirect in the same batch—can still resend a command whose `RetryDelay` returned `< 0`, so `RetryDelay` is not a strict per-command replay cap for Cluster pipelines.

#### Connection URLs (`valkey.ParseURL` / `valkey.MustParseURL`)

`valkey.ParseURL` replaces `redis.ParseURL` and `redis.ParseClusterURL`. It accepts `redis://`, `rediss://`, `valkey://`, `valkeys://`, and `unix://` schemes:

```go
opt, err := valkey.ParseURL("valkey://app-user:secret@127.0.0.1:6379/0?dial_timeout=5s&write_timeout=10s")
if err != nil {
	log.Fatal(err)
}
client, err := valkey.NewClient(opt)
if err != nil {
	log.Fatal(err)
}
defer client.Close()
```

Supported `valkey.ParseURL` query parameters:

| Query Parameter | Maps To | Example |
| :--- | :--- | :--- |
| `db` (or `/<n>` path) | `SelectDB` | `?db=2` or `valkey://host:6379/2` |
| `addr` (repeatable) | Appends to `InitAddress` | `?addr=host2:6379&addr=host3:6379` |
| `dial_timeout` | `Dialer.Timeout` | `?dial_timeout=5s` |
| `write_timeout` | `ConnWriteTimeout` | `?write_timeout=10s` |
| `skip_verify` | `TLSConfig.InsecureSkipVerify` (on `rediss://`/`valkeys://`) | `?skip_verify=true` |
| `protocol=2` | `AlwaysRESP2: true` | `?protocol=2` |
| `client_cache=0` | `DisableCache: true` | `?client_cache=0` |
| `max_retries=0` | `DisableRetry: true` | `?max_retries=0` |
| `client_name` | `ClientName` | `?client_name=checkout-api` |
| `master_set` | `Sentinel.MasterSet` | `?master_set=mymaster` |

> **Note:** `valkey.ParseURL` ignores `go-redis`-specific query parameters not listed above (such as `read_timeout`, `pool_size`, or `min_idle_conns`). Set any additional fields on the returned `valkey.ClientOption` before calling `valkey.NewClient(opt)`.

### 3.2 Connection Pooling, Auto-Pipelining, and Flushing

`go-redis` checks out one TCP connection per in-flight command from a pool (`PoolSize`, `MinIdleConns`, `MaxActiveConns`). By contrast, `valkey-go` multiplexes concurrent goroutines onto a small number of persistent pipelined connections per node (automatic pipelining) and keeps a separate pool only for blocking commands (`BLPOP`, `XREAD BLOCK`, `WATCH`, `Subscribe`, `Dedicated`).

| `go-redis` Option | `valkey.ClientOption` Equivalent | Default & Guidance |
| :--- | :--- | :--- |
| `PoolSize`, `MaxActiveConns` | `PipelineMultiplex` (non-blocking) / `BlockingPoolSize` (blocking) | `PipelineMultiplex` defaults to `2` (`2^2 = 4` connections, capped by `int(math.Log2(GOMAXPROCS))`) for Standalone/Sentinel and `0` (`1` connection per node) for Cluster; max `8`. `BlockingPoolSize` defaults to `1024` (`DefaultPoolSize`). |
| `MinIdleConns` | `BlockingPoolMinSize` | Defaults to `0`; takes effect only when `BlockingPoolCleanup > 0`. |
| `ConnMaxIdleTime` (`IdleTimeout` in v8) | `BlockingPoolCleanup` | Defaults to `0` (disabled; applies only to idle blocking connections). |
| `PoolTimeout` | Per-call `ctx` deadline | Context timeout bounds waiting for a blocking command connection; note that `Dedicate()` (used by `Watch` and `PubSub`) acquires a connection with `context.Background()` in Standalone and Sentinel modes, so a full blocking pool can wait past `ctx` there. |
| — | `BlockingPipeline` | Pipelines exceeding this command count run on the blocking pool (default `2000`, `DefaultBlockingPipeline`). |
| `rdb.AutoPipeline()` / `AutoPipelineOptions` (`v9.23+`) | Enabled by default (`DisableAutoPipelining: false`) | Leave default on; set `DisableAutoPipelining: true` only to force one-command-per-connection pooling. |
| — | `MaxFlushDelay` | Optional wait window (e.g., `20 * time.Microsecond`) to coalesce small writes into larger batches under high concurrency. |
| — | `YieldBeforeFlush` (`v1.0.81+`) | Yields the goroutine (`runtime.Gosched()`) before flushing so sibling goroutines can batch without a fixed timer. **Mutually exclusive** with `MaxFlushDelay` (`NewClient` returns `valkey.ErrMaxFlushDelayWithYieldBeforeFlush` if both are set). |
| — | `RingScaleEachConn` | Power-of-two ring buffer scale per connection (default `10`, i.e., 1024 slots). |

### 3.3 Timeouts and Context Deadlines

> **Important:** In `go-redis`, `ContextTimeoutEnabled` defaults to `false`, which means `go-redis` **ignores** `context.WithTimeout` deadlines once a command is sent over the network and waits for `ReadTimeout` (default 5 s in `v9.23+`) instead. **`valkey-go` enforces the caller's `ctx` deadline on command execution** (note that returning early on timeout does not guarantee the server did not already execute a sent command), **with two connection-acquisition exceptions:** (1) in Standalone and Sentinel modes, `Dedicated` / `Dedicate()` (called by `Watch` and `PubSub`) acquires a connection from the blocking pool with `context.Background()`, so if the blocking pool (`BlockingPoolSize`, default `1024`) is full, that wait is not bounded by the caller's `ctx` deadline; and (2) when another goroutine is already dialing the same multiplexed connection slot, concurrent commands wait for that dial attempt to complete (`mux._pipe`) without checking their own `ctx` deadline.
>
> **Manual cancellation before a deadline (`context.WithCancel`):** Calling `cancel()` before a deadline is only observed once a connection has entered pipeline mode (started automatically under concurrency). On low-concurrency connections or dedicated blocking-pool connections (such as `BLPOP` or `XREAD BLOCK`), set `ClientOption.AlwaysPipelining: true` if you need explicit `cancel()` respected promptly.

Before migrating, audit any call sites that pass a short `context.WithTimeout` (for example, 50 ms) that previously relied on `go-redis` silently falling back to `ReadTimeout`.

| `go-redis` Option | `valkey.ClientOption` Equivalent | Default & Notes |
| :--- | :--- | :--- |
| `DialTimeout` (5 s) | `Dialer.Timeout` | Defaults to `5s` (`Dialer.KeepAlive` defaults to `1s`). |
| `WriteTimeout` (5 s in `v9.23+`) | `ConnWriteTimeout` | Defaults to `max(1s, Dialer.KeepAlive) * 10` (`10s` with the default `1s` keepalive). Controls per-connection I/O deadline and background `PING` health checks. |
| `ReadTimeout` (5 s in `v9.23+`) | Per-call `context.WithTimeout` + `ConnWriteTimeout` | `valkey-go` has no global `ReadTimeout` field; enforce per-operation budgets via `ctx` (noting the two connection-acquisition exceptions above). |
| `ContextTimeoutEnabled` (`false`) | Always enabled for command execution | Cannot be disabled; subject to the two connection-acquisition exceptions above. Set `AlwaysPipelining: true` to observe manual `cancel()` before deadlines on dedicated/blocking connections. |

### 3.4 Cluster Mode

Replace `redis.NewClusterClient(&redis.ClusterOptions{...})` with `valkey.NewClient(valkey.ClientOption{...})`:

```go
client, err := valkey.NewClient(valkey.ClientOption{
	InitAddress: []string{"10.0.0.10:6379", "10.0.0.11:6379"},
	ShuffleInit: true,
	ClusterOption: valkey.ClusterOption{
		ShardsRefreshInterval: 10 * time.Second,
		MaxMovedRedirections:  8,
		PreferClusterShards:   true, // Only on Valkey >= 7.2.6 or Redis >= 8.0
	},
	// Route read-only commands to replicas in the caller's availability zone:
	EnableReplicaAZInfo: true,
	SendToReplicas: func(cmd valkey.Completed) bool {
		return cmd.IsReadOnly()
	},
	ReadNodeSelector: valkey.AZAffinityNodeSelector("us-central1-a"),
})
if err != nil {
	log.Fatal(err)
}
defer client.Close()

rdb := valkeycompat.NewAdapter(client)

// Iterate over all primary shards (replaces ClusterClient.ForEachMaster):
err = rdb.ForEachMaster(ctx, func(ctx context.Context, shard valkeycompat.Cmdable) error {
	return shard.Ping(ctx).Err()
})
if err != nil {
	log.Fatal(err)
}
```

| `go-redis` `ClusterOptions` | `valkey.ClientOption` / `ClusterOption` | Notes |
| :--- | :--- | :--- |
| `Addrs` | `InitAddress` | Seed or discovery endpoints. |
| `MaxRedirects` (3) | `ClusterOption.MaxMovedRedirections` | `0` (default) retries until `ctx` deadline; set positive integer to cap redirects. |
| `ReadOnly` | `SendToReplicas: func(cmd valkey.Completed) bool { return cmd.IsReadOnly() }` | Fine-grained per-command predicate. |
| `RouteRandomly` | `SendToReplicas` (default selector distributes across replicas) | Add `ReadNodeSelector` or `ReplicaSelector` for custom routing. |
| `RouteByLatency` | `SendToReplicas` + `EnableReplicaAZInfo: true` + `ReadNodeSelector: valkey.AZAffinityNodeSelector(zone)` | `SendToReplicas` is required (without it, `ReadNodeSelector` is never called and all reads go to primaries). Prefers same-AZ replicas when the server reports `availability-zone` in `HELLO` (Valkey 8.1+) or via `AZFromInfo: true`. |
| `ClusterStateReloadInterval` (default `60s`) | `ClusterOption.ShardsRefreshInterval` | Background topology polling interval (**defaults to `0`**, which disables periodic refresh, unlike `go-redis`'s `60s` default). In `v1.0.81+`, also caps the random spread delay before periodic and reactive (`MOVED`/error) topology scans, and `MOVED` replies immediately update the slot's cached owner until the next refresh. |
| — | `ClusterOption.PreferInitAddressRefresh` | Always refresh topology through `InitAddress` (recommended with cloud discovery endpoints). |
| — | `ClusterOption.PreferClusterShards` | Uses `CLUSTER SHARDS` on server v7+ (default uses it on v8+). **Do not enable on Redis 7.x** (whose `CLUSTER SHARDS` returns stale topology after failover); safe on Valkey >= 7.2.6 and Redis >= 8.0. |
| `ForEachMaster` | `rdb.ForEachMaster(ctx, fn)` | Callback receives `valkeycompat.Cmdable` instead of `*redis.Client`. |
| `ForEachSlave` / `ForEachShard` | `rdb.Client().Nodes()` | Returns `map[string]valkey.Client` of all cluster nodes; wrap each with `valkeycompat.NewAdapter` if needed. |

> **Note:** `SendToReplicas` cannot be combined with `ReplicaOnly`, and `ReadNodeSelector` cannot be combined with `ReplicaSelector`. In `v1.0.81+`, if a cluster shard temporarily has replicas online while its primary is absent during failover, a custom `ReadNodeSelector` receives `nodes[0].Addr == ""` (index `0` represents the missing primary; selecting `0` then falls back to the first replica). Built-in `AZAffinityNodeSelector` handles this automatically.

### 3.5 Sentinel Mode

Replace `redis.NewFailoverClient(&redis.FailoverOptions{...})` with `valkey.ClientOption` and `SentinelOption`:

```go
client, err := valkey.NewClient(valkey.ClientOption{
	InitAddress: []string{"10.0.0.21:26379", "10.0.0.22:26379", "10.0.0.23:26379"},
	Username:    "app-user",
	Password:    "valkey-password",
	Sentinel: valkey.SentinelOption{
		MasterSet:               "mymaster",
		Username:                "sentinel-user",
		Password:                "sentinel-password",
		TopologyRefreshInterval: 5 * time.Second, // Recommended
	},
})
if err != nil {
	log.Fatal(err)
}
defer client.Close()
```

| `go-redis` `FailoverOptions` | `valkey.ClientOption` / `SentinelOption` | Notes |
| :--- | :--- | :--- |
| `SentinelAddrs` | `InitAddress` | When `Sentinel.MasterSet != ""`, `InitAddress` holds the Sentinel addresses. |
| `MasterName` | `Sentinel.MasterSet` | Required to activate Sentinel mode. |
| `SentinelUsername`, `SentinelPassword` | `Sentinel.Username`, `Sentinel.Password` | Separate from data-node `Username` / `Password`. |
| `TLSConfig` (for Sentinel) | `Sentinel.TLSConfig` | Set both `ClientOption.TLSConfig` (data nodes) and `Sentinel.TLSConfig` (Sentinels) if both use TLS. In `v1.0.81+`, a zero `Sentinel.Dialer` inherits `DefaultDialTimeout` (`5s`) and `DefaultTCPKeepAlive` (`1s`), matching `ClientOption.Dialer`. |
| `ReplicaOnly` (`SlaveOnly` in v8) | `ClientOption.ReplicaOnly: true` | Routes all commands to replicas. |
| — | `Sentinel.TopologyRefreshInterval` | **Recommended (e.g., `5 * time.Second`).** Sentinel tracking is event-driven via `+switch-master`; periodic reconciliation ensures recovery if a `+switch-master` event is missed during a network blip. |

### 3.6 TLS and In-Transit Encryption

Pass a standard `*tls.Config` via `ClientOption.TLSConfig`:

```go
pemBytes, err := os.ReadFile("/etc/valkey/server-ca.pem")
if err != nil {
	log.Fatal(err)
}
roots := x509.NewCertPool()
if !roots.AppendCertsFromPEM(pemBytes) {
	log.Fatal("server-ca.pem holds no valid certificates")
}

client, err := valkey.NewClient(valkey.ClientOption{
	InitAddress: []string{"10.0.0.15:6379"},
	TLSConfig: &tls.Config{
		RootCAs:    roots,
		MinVersion: tls.VersionTLS12,
	},
})
if err != nil {
	log.Fatal(err)
}
defer client.Close()
```

- **Leave `ServerName` empty for IP-addressed clusters:** Go's TLS verifier then validates each node's certificate against the IP address dialed, including cluster node IPs discovered via `CLUSTER SHARDS`/`CLUSTER SLOTS`. Setting `ServerName` to a hostname forces every discovered node IP to match that hostname and fails with `x509: certificate is not valid for any names`.
- **`valkeys://` / `rediss://` URLs:** `valkey.ParseURL` automatically sets `TLSConfig.MinVersion = tls.VersionTLS12` and `TLSConfig.ServerName = host` from the URL host. Clearing `opt.TLSConfig.ServerName = ""` after `ParseURL` lets Go verify discovered cluster node IPs against IP SANs, **but does not help a hostname seed connection when node certificates contain only IP SANs** (Go's TLS dialer fills an empty `ServerName` from the dialed hostname). For IP-SAN-only node certificates, dial IP seed addresses (with `ServerName` empty) and load `RootCAs` if using a private CA.

### 3.7 Protocol Mode (RESP3 vs. RESP2), Restricted ACLs, and Protocol Safety

- **RESP2-only servers or proxies (e.g., Twemproxy, older Redis/Valkey):** Set both `AlwaysRESP2: true` and `DisableCache: true`.
- **ACL users without `client|tracking`:** By default, `valkey.NewClient` sends `CLIENT TRACKING ON OPTIN` on every new connection. If the ACL user lacks permission, `NewClient` fails immediately with:
  ```text
  NOPERM User <user> has no permissions to run the 'client|tracking' command: [CLIENT TRACKING ON OPTIN]
  ClientOption.DisableCache must be true for valkey not supporting client-side caching or not supporting RESP3
  ```
  Either grant `+client|tracking` in the ACL rule or set `DisableCache: true`.
- **Cluster ACL users without `cluster|shards`:** On Valkey 8+ (RESP3), `valkey-go` queries `CLUSTER SHARDS` exclusively (`CLUSTER SLOTS` is used on older servers unless `PreferClusterShards: true`, or when `AlwaysRESP2: true` is set). If `InitAddress` contains a single address and the ACL denies `cluster|shards` (on Valkey 8+ RESP3) or `cluster|slots` (on older servers or RESP2), `valkey.NewClient` falls back to standalone mode without error; subsequent commands for keys on other shards then fail with `MOVED <slot> <host:port>`. Grant `+cluster|shards` (and `+cluster|slots` if targeting older servers or using `AlwaysRESP2: true`) for cluster workloads.
- **Out-of-order protocol replies (`v1.0.81+`):** By default, if a server or broken proxy returns a reply that does not match any waiting command, `valkey-go` panics in the reader goroutine. Setting the environment variable `VALKEY_NO_PROTOCOL_BUG_PANIC=true` opts into closing that connection instead and failing waiting commands with an error wrapping `valkey.ErrProtocolBug`.

---

## 4. Feature-by-Feature Migration

### 4.1 Pipelining

Explicit pipelining works the same way as in `go-redis` and fans out **single-slot keyed** commands across Cluster shards automatically (see the Cluster cross-slot and `TxPipeline` limits below):

```go
var (
	setCmds []*valkeycompat.StatusCmd
	getCmds []*valkeycompat.StringCmd
)
_, err := rdb.Pipelined(ctx, func(pipe valkeycompat.Pipeliner) error {
	for i := range 10 {
		key := fmt.Sprintf("item:%d", i)
		setCmds = append(setCmds, pipe.Set(ctx, key, i, time.Minute))
		getCmds = append(getCmds, pipe.Get(ctx, key))
	}
	return nil
})
if err != nil && !errors.Is(err, valkeycompat.Nil) {
	log.Fatal(err)
}
// Check every command handle (including SETs): if an earlier GET misses,
// Pipelined returns valkeycompat.Nil even if a later SET fails.
for _, cmd := range setCmds {
	if err := cmd.Err(); err != nil {
		log.Fatal(err)
	}
}
for _, cmd := range getCmds {
	val, err := cmd.Result()
	if errors.Is(err, valkeycompat.Nil) {
		continue
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(val)
}
```

Migration notes for pipelines:

- **Cluster mode cross-slot limits (panics):** A plain `Pipeline` containing only single-slot keyed commands fans out across hash slots safely. Each individual command in the batch must still use keys from only one slot—for example, queuing a multi-key `pipe.Del(ctx, "{a}:1", "{b}:2")` or `pipe.MGet(...)` across slots panics immediately before `Exec` with `"multi key command with different key slots are not allowed"`. Split cross-slot `Del` or `Exists` into per-key commands only when independent, non-atomic execution is acceptable (for cross-slot `MGet`, see the next bullet). Mixing any keyless command (`Ping`, `Publish`, `Echo`, …) with keys from two or more slots panics in `Exec` with `"Mixing no-slot and cross slot commands in DoMulti is prohibited"`. Likewise, outside `Watch`, a `TxPipeline` / `TxPipelined` batch spanning multiple slots panics with the same message because `Exec` adds keyless `MULTI`/`EXEC` (whereas `go-redis` returns `ErrCrossSlot`). Inside `Watch`, any command or `TxPipelined` batch touching a slot different from the watched keys panics with `"cross slot command in Dedicated is prohibited"` instead. Keep all keys in a Cluster `Watch` or `TxPipeline` in the same hash slot (using `{hash_tag}` keys).
- **Cross-slot `MGet` vs. per-key `GET` (`WRONGTYPE`):** Prefer `valkey.MGet(rdb.Client(), ctx, keys)` when you need native `MGET` semantics—Valkey returns `nil` for both missing keys and keys holding non-string values. Replacing `MGet` with per-key `pipe.Get(...)` is not behavior-equivalent on non-string keys: `GET` returns `WRONGTYPE` (all queued pipeline commands still execute, and `Exec` / `Pipelined` returns the first command error; inspect each typed `*Cmd` handle individually). Similarly, `valkey.MGetCache` issues per-key cacheable `GET` commands when client-side caching is enabled (exposing `WRONGTYPE` per key in the corresponding `ValkeyMessage`), and delegates to `valkey.MGet` (`nil` on non-string keys) only on unwrapped core clients with `DisableCache: true`—wrapped clients (such as `valkeyotel`, `valkeyhook`, or `valkeygcp` wrappers like `WithReadYourWrites`) still issue per-key `GET`s, so call `valkey.MGet` directly whenever you need `nil`-on-non-string semantics.
- **Capture typed command handles** (`getCmd := pipe.Get(...)`) rather than iterating the returned `[]valkeycompat.Cmder` slice with type assertions, because `valkeycompat.Cmder` only exposes `Err() error` and `SetErr(error)`.
- **Partial errors:** Just like `go-redis`, `Exec` returns the error of the first failed command (including `valkeycompat.Nil` if any `GET` missed), while all other commands in the batch still populate their individual `*Cmd` results.
- **`Len()`, `Discard()`, and `Do()`** are all supported on `valkeycompat.Pipeliner`.
- **Do not call `pipe.TxPipeline()` on a plain `Pipeline`:** In `valkeycompat`, `(*Pipeline).TxPipeline()` returns the same non-transactional `*Pipeline` without wrapping commands in `MULTI`/`EXEC`. Always call `rdb.TxPipeline()` or `rdb.TxPipelined(...)` directly on the adapter (or inside a `Watch` callback on `tx`).
- **Unsupported calls inside a pipeline panic:** Calling `Cache`, `Subscribe`, `PSubscribe`, `SSubscribe`, `Watch`, `ForEachMaster`, or `GetToBuffer` on either `Pipeline` or `TxPipeline` panics immediately.

### 4.2 Transactions and Optimistic Locking (`WATCH`)

Change the `Watch` callback parameter from `*redis.Tx` (pointer) to `valkeycompat.Tx` (interface), and replace `redis.TxFailedErr` with `valkeycompat.TxFailedErr`:

```go
key := "account:balance"
txf := func(tx valkeycompat.Tx) error {
	n, err := tx.Get(ctx, key).Int()
	if err != nil && !errors.Is(err, valkeycompat.Nil) {
		return err
	}
	_, err = tx.TxPipelined(ctx, func(pipe valkeycompat.Pipeliner) error {
		pipe.Set(ctx, key, n+1, 0)
		return nil
	})
	return err
}

committed := false
for range 5 {
	err := rdb.Watch(ctx, txf, key)
	if err == nil {
		committed = true
		break
	}
	if errors.Is(err, valkeycompat.TxFailedErr) {
		continue // Watched key changed concurrently; retry
	}
	log.Fatal(err)
}
if !committed {
	log.Fatal("transaction failed after 5 attempts")
}
```

- **Cluster mode:** All watched keys and all keys touched inside the `Watch` callback (including `TxPipelined`) must map to the same hash slot (for example `{acct:42}:balance` and `{acct:42}:ledger`). Passing keys from different hash slots to `Watch` panics with `"multi key command with different key slots are not allowed"`, and touching another slot inside the `Watch` callback panics with `"cross slot command in Dedicated is prohibited"` (see [Section 5.2](#52-cluster-cross-slot-panics)).
- **Aborting a `Watch` callback without `EXEC`:** In `v1.0.81+`, returning an error or `nil` without calling `TxPipelined`/`Exec` automatically sends `UNWATCH` before recycling the dedicated connection. If you are pinned to `v1.0.80`, add `defer tx.Unwatch(ctx)` at the top of `txf` to prevent watched keys from leaking onto the next user of that pooled connection.

### 4.3 Pub/Sub and Sharded Pub/Sub

Change `*redis.PubSub` references to the `valkeycompat.PubSub` interface. `Subscribe`, `PSubscribe`, and `SSubscribe` (Valkey/Redis 7+ sharded Pub/Sub) are all supported:

```go
// Option 1: Subscribe directly and receive with context/timeout support
pubsub := rdb.Subscribe(ctx, "orders:events")
defer pubsub.Close()

raw, err := pubsub.ReceiveTimeout(ctx, 5*time.Second)
if err != nil {
	log.Fatal(err)
}
fmt.Printf("first event: %T %v\n", raw, raw)

// Option 2: Configure WithChannelSize on an empty PubSub BEFORE subscribing or receiving
customPS := rdb.Subscribe(ctx)
defer customPS.Close()

ch := customPS.Channel(valkeycompat.WithChannelSize(100))
if err := customPS.Subscribe(ctx, "orders:events"); err != nil {
	log.Fatal(err)
}
select {
case msg, ok := <-ch:
	if ok {
		fmt.Println(msg.Channel, msg.Payload)
	}
case <-ctx.Done():
}
```

Important `valkeycompat.PubSub` differences from `go-redis`:

- **`Receive(ctx)` and `ReceiveMessage(ctx)` ignore `ctx`:** They read directly from the internal channel and unblock only when a message arrives or `pubsub.Close()` is called (returning `"valkey: client is closed"`). Use `ReceiveTimeout(ctx, timeout)` or `select` on `pubsub.Channel()` + `<-ctx.Done()` whenever you need cancellation or deadlines.
- **Buffer sizing and overflow drops:** `WithChannelSize` configures the internal subscription/message buffer (default `1000`), while the `<-chan *Message` returned by `Channel()` is unbuffered and forwards from it. Calling `rdb.Subscribe(ctx, "ch")` immediately initializes that internal buffer with the default size `1000`, so a later `WithChannelSize` option is ignored—create an empty `rdb.Subscribe(ctx)` handle and call `Channel(valkeycompat.WithChannelSize(n))` (or `ChannelWithSubscriptions`) *before* calling `Subscribe`/`Receive*`. When the internal buffer is full, incoming messages are dropped via a non-blocking send.
- **Compatibility no-ops:** `WithChannelHealthCheckInterval`, `WithChannelSendTimeout`, and `pubsub.Ping(ctx)` are no-ops because `valkey-go` manages connection keepalive automatically.
- **Mixing regular and sharded subscriptions:** Calling `SSubscribe` on a `PubSub` instance that already called `Subscribe` or `PSubscribe` returns `pubsub: cannot use SSubscribe after using Subscribe or PSubscribe`. Use a separate `rdb.SSubscribe(ctx, ...)` handle for sharded channels.

### 4.4 Lua Scripts

Replace `redis.NewScript` with `valkeycompat.NewScript`. `Run` and `RunRO` optimistically call `EVALSHA` / `EVALSHA_RO` and fall back to `EVAL` / `EVAL_RO` on `NOSCRIPT`:

```go
var incrBy = valkeycompat.NewScript(`
local current = tonumber(redis.call("GET", KEYS[1]) or "0")
local updated = current + tonumber(ARGV[1])
redis.call("SET", KEYS[1], updated)
return updated
`)

res, err := incrBy.Run(ctx, rdb, []string{"page:views"}, 1).Int()
if err != nil {
	log.Fatal(err)
}
fmt.Println(res)
```

> **Note:** On `v1.0.80`, calling `rdb.Eval(ctx, script, keys, nil)` with a single `nil` variadic argument panics; omit the trailing `nil` argument (`rdb.Eval(ctx, script, keys)`) or upgrade to `v1.0.81+`, where a single `nil` argument is ignored as in `go-redis`.

### 4.5 Client-Side Caching

`valkeycompat` exposes `valkey-go`'s server-assisted RESP3 client-side caching by chaining `.Cache(ttl)` in front of any supported read-only method on `CacheCompat` (`Get`, `MGet`, `HGet`, `HGetAll`, `ZRange*`, `SIsMember`, `JSONGet`, `EvalRO`, and more):

```go
client, err := valkey.NewClient(valkey.ClientOption{
	InitAddress:       []string{"127.0.0.1:6379"},
	CacheSizeEachConn: 64 << 20, // 64 MiB per connection (default: 128 MiB)
})
if err != nil {
	log.Fatal(err)
}
defer client.Close()

rdb := valkeycompat.NewAdapter(client)

// Served from local memory until TTL expires or the server pushes an invalidation:
val, err := rdb.Cache(time.Minute).Get(ctx, "feature:flags").Result()
if errors.Is(err, valkeycompat.Nil) {
	fmt.Println("key does not exist")
	return
}
if err != nil {
	log.Fatal(err)
}
fmt.Println(val)
```

- `ttl` caps how long the entry stays in the client's local cache (further capped by the key's server-side TTL).
- Mutations by any client trigger RESP3 `CLIENT TRACKING` invalidations automatically, including negative caching of missing keys (`valkeycompat.Nil` is cached until another client creates the key).
- To monitor invalidations, set `ClientOption.OnInvalidations`. To disable client-side caching entirely (and avoid allocating cache memory or sending `CLIENT TRACKING ON OPTIN`), set `ClientOption.DisableCache: true`.
- **Cluster & scripting caching limits (panics):** `rdb.Cache(ttl).MGet` sends a single `MGET` via `DoCache` and panics on cross-slot keys in Cluster mode (use `valkey.MGetCache` for cross-slot cached reads; see [Section 4.1](#41-pipelining)). Calling `rdb.Cache(ttl).EvalRO`, `EvalShaRO`, or `FCallRO` with anything other than 1 key (`len(keys) != 1`) panics with `"client side caching for scripting only supports numkeys=1"`.

### 4.6 Struct Scanning (`HGetAll.Scan` and `StringCmd.Scan`)

Existing structs tagged with `redis:"..."` work **unchanged** with `HGetAll(ctx, key).Scan(&dst)` and `HMGet(ctx, key, fields...).Scan(&dst)`:

```go
type UserSession struct {
	UserID string `redis:"user_id"` // Still works as-is
	Role   string `redis:"role"`
	Active bool   `redis:"active"`
}

var s UserSession
if err := rdb.HGetAll(ctx, "sess:42").Scan(&s); err != nil {
	log.Fatal(err)
}
```

- If a field has both `valkey:"..."` and `redis:"..."` tags, `valkey:"..."` takes precedence.
- **`HGetAll.Scan` / `HMGet.Scan` supported field types:** scalars (`string`, `[]byte`, signed/unsigned integers, floats, `bool`), pointer-to-scalar fields (`*string`, `*int`, etc., auto-allocated when nil), `valkeycompat.Scanner` (`ScanValkey(string) error`), and `encoding.TextUnmarshaler` (which covers `time.Time` and `net.IP`). If your codebase implemented `go-redis`'s `ScanRedis(string) error` custom scanner interface, rename that method to `ScanValkey(string) error`. Non-`[]byte` slice fields are silently skipped; maps, nested structs without `Scanner`/`TextUnmarshaler`, arrays, interfaces, channels, functions, and complex numbers return a `valkey.Scan(unsupported ...)` error.
- **`StringCmd.Scan(&dst)` (`v1.0.81+`):** supports `*string`, `*[]byte`, signed/unsigned integer pointers, `*float32`/`*float64`, `*bool` (`"1"` = `true`), `*time.Time` (`RFC3339Nano`), `*time.Duration` (nanosecond integer), `*net.IP`, and types implementing `encoding.BinaryUnmarshaler`.

### 4.7 Conditional Updates (`SetIFEQ`) and Streams (`XAutoClaimWithDeleted`)

Available in `v1.0.81+`:

```go
// Conditional compare-and-set (Valkey 8.1+ SET ... IFEQ):
err := rdb.SetIFEQ(ctx, "job:lock", "worker-2", "worker-1", time.Minute).Err()
if errors.Is(err, valkeycompat.Nil) {
	// Current value did not match "worker-1"
} else if err != nil {
	log.Fatal(err)
}

// Or via SetArgs (MatchValue must be non-nil when Mode is "IFEQ"):
res, err := rdb.SetArgs(ctx, "job:lock", "worker-3", valkeycompat.SetArgs{
	Mode:       "IFEQ",
	MatchValue: "worker-2",
	TTL:        time.Minute,
}).Result()
if errors.Is(err, valkeycompat.Nil) {
	fmt.Println("lock value did not match worker-2")
} else if err != nil {
	log.Fatal(err)
} else {
	fmt.Println(res)
}

// Stream auto-claim returning deleted pending entry IDs:
claimed, nextStart, deletedIDs, err := rdb.XAutoClaimWithDeleted(ctx, valkeycompat.XAutoClaimArgs{
	Stream:   "orders:stream",
	Group:    "workers",
	Consumer: "worker-2",
	MinIdle:  30 * time.Second,
	Start:    "0-0",
	Count:    10,
}).Result()
if err != nil {
	log.Fatal(err)
}
fmt.Printf("claimed=%d next=%s deleted=%v\n", len(claimed), nextStart, deletedIDs)
```

> **Note:** Passing `SetArgs{Mode: "IFEQ", MatchValue: nil}` panics (`valkey: SetArgs with Mode IFEQ requires non-nil MatchValue`). An empty string `MatchValue: ""` is valid.

### 4.8 Rate Limiting (`valkeycompatrate`)

[`valkeycompatrate`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompatrate) is a drop-in replacement for `github.com/go-redis/redis_rate/v10`. It uses the identical key prefix (`"rate:" + key`) so rolling deployments share live limiter state with unmigrated `go-redis` pods, and uses single-key Lua scripts that are safe in Cluster mode without hash tags.

```go
import (
	"context"
	"fmt"
	"log"

	"github.com/valkey-io/valkey-go/valkeycompat"
	"github.com/valkey-io/valkey-go/valkeycompatrate"
)

func checkLimit(ctx context.Context, rdb valkeycompat.Cmdable) {
	limiter := valkeycompatrate.NewLimiter(rdb)
	limit := valkeycompatrate.PerMinute(10)

	res, err := limiter.Allow(ctx, "user:123", limit)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("allowed=%d remaining=%d retryAfter=%v\n", res.Allowed, res.Remaining, res.RetryAfter)

	// Bonus APIs beyond redis_rate/v10:
	partial, err := limiter.AllowAtMost(ctx, "user:123", limit, 5)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("granted:", partial.Allowed)
	_ = limiter.Reset(ctx, "user:123")
}
```

### 4.9 Unit Testing and Mocking (`valkeycompatmock`)

[`valkeycompatmock`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeycompatmock) replaces `github.com/go-redis/redismock/v9` on top of `go.uber.org/mock/gomock` and `github.com/valkey-io/valkey-go/mock`:

```go
import (
	"context"
	"testing"
	"time"

	"github.com/valkey-io/valkey-go/mock"
	"github.com/valkey-io/valkey-go/valkeycompat"
	"github.com/valkey-io/valkey-go/valkeycompatmock"
	"go.uber.org/mock/gomock"
)

func TestService(t *testing.T) {
	ctx := context.Background()
	ctrl := gomock.NewController(t)
	m := mock.NewClient(ctrl)
	compatMock := valkeycompatmock.NewAdapter(m)
	rdb := valkeycompat.NewAdapter(m)

	// Plain commands:
	compatMock.ExpectSet("session:1", "active", time.Minute).SetVal("OK")
	compatMock.ExpectGet("session:1").SetVal("active")

	// Cached commands require ViaCache() (origin-aware matching; TTL is not matched):
	compatMock.ExpectGet("config:theme").ViaCache().SetVal("dark")

	// Pipelined commands match in queued order:
	compatMock.ExpectGet("k1").SetVal("v1")
	compatMock.ExpectSet("k2", "v2", 0).SetVal("OK")

	_ = rdb.Set(ctx, "session:1", "active", time.Minute)
	_ = rdb.Get(ctx, "session:1")
	_ = rdb.Cache(time.Minute).Get(ctx, "config:theme")

	pipe := rdb.Pipeline()
	pipe.Get(ctx, "k1")
	pipe.Set(ctx, "k2", "v2", 0)
	_, _ = pipe.Exec(ctx)

	if err := compatMock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
```

### 4.10 OpenTelemetry (`valkeyotel`, `valkeyotelgcp`) and Hooks (`valkeyhook`)

#### OpenTelemetry (`valkeyotel`)

Replace `redisotel.InstrumentTracing(rdb)` and `redisotel.InstrumentMetrics(rdb)` with [`valkeyotel.NewClient`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeyotel):

```go
import (
	"context"
	"log"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
	"github.com/valkey-io/valkey-go/valkeyotel"
	"go.opentelemetry.io/otel/attribute"
)

func initTelemetry(ctx context.Context) (valkey.Client, valkeycompat.Cmdable) {
	client, err := valkeyotel.NewClient(
		valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}},
		valkeyotel.WithHistogramOption(valkeyotel.HistogramOption{
			Buckets: []float64{0.0005, 0.001, 0.005, 0.01, 0.05, 0.1},
		}),
	)
	if err != nil {
		log.Fatal(err)
	}

	rdb := valkeycompat.NewAdapter(client)

	// Attach custom attributes to command and cache metrics via context Labeler:
	labeler, ok := valkeyotel.LabelerFromContext(ctx)
	if !ok {
		ctx = valkeyotel.ContextWithLabeler(ctx, labeler)
	}
	labeler.Add(attribute.String("tenant", "acme"))
	_ = rdb.Cache(time.Minute).Get(ctx, "tenant:acme:cfg").Err()

	return client, rdb
}
```

`valkeyotel` emits connection metrics (`valkey_dial_attempt`, `valkey_dial_success`, `valkey_dial_conns`, `valkey_dial_latency`), client-side cache metrics (`valkey_do_cache_hits`, `valkey_do_cache_miss`), and command metrics (`valkey_command_duration_seconds`, `valkey_command_errors`). In `v1.0.81+`, `DoCache`/`DoMultiCache` samples on `valkey_command_duration_seconds` carry a `db.cache.source` attribute (`local` or `remote`).

#### Google Cloud Monitoring and Cloud Trace (`valkeyotelgcp`)

In `v1.0.81+`, [`valkeyotelgcp`](https://github.com/valkey-io/valkey-go/tree/main/valkeyotelgcp) exports `valkeyotel` metrics and traces directly to Google Cloud's OTLP Telemetry API (`telemetry.googleapis.com:443`) using ADC and includes a ready-made Cloud Monitoring dashboard (`valkeyotelgcp/dashboards/valkey-client.json` and Terraform config):

```go
import (
	"context"
	"log"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
	"github.com/valkey-io/valkey-go/valkeyotelgcp"
)

func initCloudTelemetry(ctx context.Context) {
	tel, err := valkeyotelgcp.Setup(ctx, valkeyotelgcp.Options{
		ServiceName:         "checkout",
		MemorystoreInstance: "my-valkey-instance",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer tel.Shutdown(context.Background())

	client, err := tel.NewClient(valkey.ClientOption{InitAddress: []string{"10.0.0.15:6379"}})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	_ = rdb.Ping(ctx).Err()
}
```

#### Custom Hooks (`valkeyhook`)

Replace `rdb.AddHook(h)` (`redis.Hook`) by wrapping the `valkey.Client` with [`valkeyhook.WithHook`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeyhook) before passing it to `valkeycompat.NewAdapter`:

```go
import (
	"context"
	"log"
	"time"

	"github.com/valkey-io/valkey-go"
)

type loggingHook struct{}

func (h *loggingHook) Do(client valkey.Client, ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	start := time.Now()
	// Capture the command name before client.Do, which recycles unpinned commands before returning.
	name := ""
	if args := cmd.Commands(); len(args) > 0 {
		name = args[0]
	}
	resp := client.Do(ctx, cmd)
	log.Printf("cmd=%s dur=%v err=%v", name, time.Since(start), resp.Error())
	return resp
}

func (h *loggingHook) DoMulti(client valkey.Client, ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	return client.DoMulti(ctx, multi...)
}

func (h *loggingHook) DoCache(client valkey.Client, ctx context.Context, cmd valkey.Cacheable, ttl time.Duration) valkey.ValkeyResult {
	return client.DoCache(ctx, cmd, ttl)
}

func (h *loggingHook) DoMultiCache(client valkey.Client, ctx context.Context, multi ...valkey.CacheableTTL) []valkey.ValkeyResult {
	return client.DoMultiCache(ctx, multi...)
}

func (h *loggingHook) Receive(client valkey.Client, ctx context.Context, subscribe valkey.Completed, fn func(valkey.PubSubMessage)) error {
	return client.Receive(ctx, subscribe, fn)
}

func (h *loggingHook) DoStream(client valkey.Client, ctx context.Context, cmd valkey.Completed) valkey.ValkeyResultStream {
	return client.DoStream(ctx, cmd)
}

func (h *loggingHook) DoMultiStream(client valkey.Client, ctx context.Context, multi ...valkey.Completed) valkey.MultiValkeyResultStream {
	return client.DoMultiStream(ctx, multi...)
}
```

Wrap the client at startup:

```go
base, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
if err != nil {
	log.Fatal(err)
}
client := valkeyhook.WithHook(base, &loggingHook{})
defer client.Close()

rdb := valkeycompat.NewAdapter(client)
```

> **Note:** `valkeyhook.Hook` does not have a `DialHook` equivalent; intercept dials using `ClientOption.DialCtxFn` instead.

### 4.11 Google Cloud Memorystore for Valkey (`valkeygcp`)

For workloads running on **Google Cloud Memorystore for Valkey**, use [`valkeygcp`](https://pkg.go.dev/github.com/valkey-io/valkey-go/valkeygcp) instead of writing custom IAM token refreshers or discovery-endpoint wrappers. `valkeygcp.NewClient` configures Memorystore defaults (exponential retry backoff with jitter, 10 s `CLUSTER SHARDS` refresh via `InitAddress`, dial-failure backoff, and reader-endpoint routing when `Standalone.ReplicaAddress` is set). Note that `WithTokenAuth`, `WithZoneAwareReads`, `WithReadYourWrites`, `ImpersonateSA`, and `valkey.IsValkeyNoPerm` ship in `v1.0.81+` (beyond `valkeygcp/v1.0.80`).

```go
import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"log"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
	"github.com/valkey-io/valkey-go/valkeygcp"
	"github.com/valkey-io/valkey-go/valkeyotel"
)

func connectMemorystore(ctx context.Context, caPEM []byte) {
	// Required when in-transit encryption is enabled so AUTH tokens are not sent in cleartext.
	// Leave ServerName empty (node certs use IP SANs); omit TLSConfig only for non-TLS instances.
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		log.Fatal("failed to parse Memorystore CA PEM")
	}
	tlsCfg := &tls.Config{
		RootCAs:    roots,
		MinVersion: tls.VersionTLS12,
	}

	// 1. Cluster Mode Enabled with IAM Auth, Zone-Aware Reads, and Read-Your-Writes:
	client, err := valkeygcp.NewClient(ctx, valkey.ClientOption{
		InitAddress: []string{"10.0.0.15:6379"}, // Discovery endpoint
		TLSConfig:   tlsCfg,
	},
		valkeygcp.WithDefaultIAM(),
		valkeygcp.WithZoneAwareReads(),
		valkeygcp.WithReadYourWrites(500*time.Millisecond),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	rdb := valkeycompat.NewAdapter(client)
	if err := rdb.ConfigSet(ctx, "maxmemory", "1gb").Err(); valkey.IsValkeyNoPerm(err) {
		log.Println("CONFIG SET is blocked by Memorystore; update via --update-engine-configs")
	} else if err != nil {
		log.Fatal(err)
	}

	// 2. Token Auth from Secret Manager (auto-reloads on rotation):
	tokenClient, err := valkeygcp.NewClient(ctx, valkey.ClientOption{
		InitAddress: []string{"10.0.0.15:6379"},
		TLSConfig:   tlsCfg,
	}, valkeygcp.WithTokenAuth(valkeygcp.TokenAuthOptions{
		SecretVersion: "projects/my-project/secrets/valkey-token/versions/latest",
		OnCredentialError: func(err error) {
			log.Printf("token reload failed (retaining previous token): %v", err)
		},
	}))
	if err != nil {
		log.Fatal(err)
	}
	defer tokenClient.Close()

	// 3. Combine Memorystore IAM Auth with valkeyotel:
	opt, err := valkeygcp.ResolveClientOption(ctx, valkey.ClientOption{
		InitAddress: []string{"10.0.0.15:6379"},
		TLSConfig:   tlsCfg,
	}, valkeygcp.WithDefaultIAM())
	if err != nil {
		log.Fatal(err)
	}
	otelClient, err := valkeyotel.NewClient(opt)
	if err != nil {
		log.Fatal(err)
	}
	defer otelClient.Close()

	_ = valkeycompat.NewAdapter(otelClient)
}
```

Memorystore-specific migration notes (see the [`valkeygcp` README](https://github.com/valkey-io/valkey-go/tree/main/valkeygcp) for full details):

- **Blocked commands:** Memorystore blocks `CONFIG GET/SET/REWRITE/RESETSTAT`, `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `LASTSAVE`, `SHUTDOWN`, and `CLIENT NO-EVICT`, replying with `NOPERM`. Check `valkey.IsValkeyNoPerm(err)` (`v1.0.81+`), and leave `ClientOption.ClientNoEvict` unset.
- **Cluster Mode Disabled with Reader Endpoint:** Put the primary endpoint in `InitAddress` and the reader endpoint in `Standalone.ReplicaAddress`; `valkeygcp` automatically routes non-blocking read-only commands to the reader endpoint.
- **In-Transit Encryption:** Load all server CA certificates from `gcloud memorystore instances get-certificate-authority` (or shared/CAS equivalent) into `TLSConfig.RootCAs`, set `MinVersion: tls.VersionTLS12`, and leave `ServerName` empty (omit `TLSConfig` only when in-transit encryption is disabled).

---

## 5. Behavioral Differences, Runtime Panics, and API Compatibility Reference

### 5.1 Error Strings, `Nil` Identity, and Return Conventions

| Case | `go-redis` v9 | `valkeycompat` | Migration Action |
| :--- | :--- | :--- | :--- |
| Missing key (`GET`) | `redis.Nil` (`"redis: nil"`) | `valkeycompat.Nil` (`"valkey nil message"`) | Replace `redis.Nil` with `valkeycompat.Nil` (or `valkey.IsValkeyNil(err)`). Never match on `"redis: nil"` text. |
| Server `ERR ...` replies | Preserves `"ERR "` prefix (e.g., `"ERR value is not an integer..."`) | **Strips leading `"ERR "`** (e.g., `"value is not an integer..."`) | Update any `strings.HasPrefix(err.Error(), "ERR ...")` checks. |
| `WRONGTYPE` replies | `"WRONGTYPE Operation against a key holding the wrong kind of value"` | Identical (`"WRONGTYPE ..."`) | No change needed. |
| `BUSYGROUP` replies | `"BUSYGROUP Consumer Group name already exists"` | Identical (`valkey.IsValkeyBusyGroup(err) == true`) | Prefer `valkey.IsValkeyBusyGroup(err)`. |
| `NOPERM` replies | `"NOPERM ..."` | Identical (`valkey.IsValkeyNoPerm(err) == true` in `v1.0.81+`) | Prefer `valkey.IsValkeyNoPerm(err)`. |
| Optimistic lock conflict | `redis.TxFailedErr` (`"redis: transaction failed"`) | `valkeycompat.TxFailedErr` (`"valkey: transaction failed"`) | Use `errors.Is(err, valkeycompat.TxFailedErr)`. |
| `TTL` / `PTTL` missing or persistent key | `-2` (`-2ns`) missing, `-1` (`-1ns`) no expiry | Identical (`-2ns` missing, `-1ns` no expiry) | No change needed. |
| `SetNX` / `SetXX` condition not met | `(false, nil)` | Identical `(false, nil)` | No change needed. |
| `HGetAll` on missing key | `(map[string]string{}, nil)` | Identical `(map[string]string{}, nil)` | No change needed. |
| `MGet` with missing keys | `[]any{"val", nil}` | Identical `[]any{"val", nil}` | No change needed. |
| `Context` deadline exceeded | Ignored by default (`ContextTimeoutEnabled: false`) | Enforced on command execution (`context.DeadlineExceeded`), except Standalone/Sentinel `Dedicate()` pool waits and concurrent multiplexed dial waits | Review tight context deadlines (see [Section 3.3](#33-timeouts-and-context-deadlines)). |

### 5.2 Cluster Cross-Slot Panics

> **Important:** In Cluster mode, `go-redis` returns a `CROSSSLOT` / `ErrCrossSlot` error when a multi-key command or `TxPipeline` spans multiple hash slots. **`valkey-go` and `valkeycompat` validate hash slots client-side and `panic`** in three cases: (1) `"multi key command with different key slots are not allowed"` for cross-slot `MGet`, `Del`, `Exists`, `MSet`, `Watch`, and other multi-key commands; (2) `"Mixing no-slot and cross slot commands in DoMulti is prohibited"` when a `Pipeline` mixes a keyless command (`Ping`, `Publish`, `Echo`, …) with keys from two or more slots, or when a `TxPipeline` / `TxPipelined` outside `Watch` spans multiple slots (because `Exec` adds keyless `MULTI`/`EXEC`); and (3) `"cross slot command in Dedicated is prohibited"` when a command or `TxPipelined` batch inside a `Watch` callback touches a different slot than the watched keys (`Watch` pins a dedicated connection to the watched keys' slot).

Use one of three safe patterns in Cluster mode:

1. **Co-locate related keys with hash tags:** `{user:42}:profile` and `{user:42}:settings` hash to the same slot (required for `Watch`, `TxPipeline`, and multi-key commands).
2. **Use `rdb.Pipelined(...)` with single-slot keyed commands only (when independent execution is acceptable):** Plain pipelines automatically fan out per-key commands (`pipe.Get`, `pipe.Del`, `pipe.Set`) across cluster shards without panicking, provided each individual command stays within one slot and no keyless command (`Ping`, `Publish`, `Echo`, …) is mixed into a multi-slot batch. (Pipelines do not replace atomic multi-key commands such as `MSet` or optimistic locking with `Watch`.)
3. **Use native multi-slot helpers:** `valkey.MGet(rdb.Client(), ctx, keys)` groups keys by slot into parallel `MGET` calls (preserving `MGET`'s `nil` behavior on non-string keys); `valkey.MGetCache(rdb.Client(), ctx, ttl, keys)` adds client-side caching via per-key `GET`s (see [Section 4.1](#41-pipelining) for non-string-key `WRONGTYPE` and wrapped-client semantics).

### 5.3 Explicit `panic()` Sites in `valkeycompat`

In addition to cluster cross-slot validation, `valkeycompat` contains explicit `panic()` calls across `adapter.go`, `command.go`, `pipeline.go`, and `tx.go` where `go-redis` may return an error instead. Guard dynamic user input before passing it to these methods:

| Category | Affected Methods & Conditions |
| :--- | :--- |
| **Invalid option / enum values** | `SetArgs` (unknown `Mode`, or `Mode: "IFEQ"` — and on `main` / next release `Mode: "IFNE"` — with `MatchValue: nil`), `DelExArgs` (`main` / next release: invalid `Mode`, or `Mode: "IFEQ"`/`"IFNE"` with `MatchValue: nil`), `Sort` / `SortRO` / `SortStore` / `SortInterfaces` (`Order` not `""`/`"ASC"`/`"DESC"`), `LInsert` (`op` not `"BEFORE"`/`"AFTER"`), `GeoDist` (invalid unit), `BFInfoArg` (unknown option), `JSONSetMode` (mode not `"XX"`/`"NX"`), `TSAddWithArgs` / `TSCreateWithArgs` / `TSAlter` (invalid `DuplicatePolicy`), `FTAggregateWithArgs` / `FTCreate` / `FTAlter` / `FTExplainWithArgs` / `FTSpellCheckWithArgs` / `FTSearchWithArgs` (invalid/conflicting schema or sort flags). |
| **Extra variadic or mismatched arguments** | `BitPos` (>2 extra args), `ZPopMin` / `ZPopMax` (>1 count arg), `MemoryUsage` (>1 sample arg), `GeoRadius` / `GeoRadiusByMember` (when `Store`/`StoreDist` set), `GeoRadiusStore` / `GeoRadiusByMemberStore` (when neither `Store` nor `StoreDist` set), `TSMAdd` (non-`int` timestamp/value elements), `TSRangeWithArgs` / `TSRevRangeWithArgs` / `TSMRangeWithArgs` / `TSMRevRangeWithArgs` (`FilterByValue` length != 2), `JSONArrIndex` (wrong extra arg count), `Cache(ttl).EvalRO` / `EvalShaRO` / `FCallRO` (`len(keys) != 1`). |
| **Unsupported calls on `Pipeline` / `TxPipeline`** | Both `Pipeline` and `TxPipeline`: `Cache`, `Subscribe`, `PSubscribe`, `SSubscribe`, `Watch`, `ForEachMaster`, `GetToBuffer`. |
| **Unsupported calls on `Tx` proxy** | Internal `valkey.Client` methods (`DoCache`, `DoMultiCache`, `DoStream`, `DoMultiStream`, `Dedicated`, `Dedicate`, `Nodes`, `Mode`) inside `Watch`. |
| **Unexpected module reply formats** | Response parsers for `ScanDumpCmd`, `TopKInfoCmd`, `TSTimestampValueCmd`, `JSONCmd`, `AggregateCmd`, `FTSpellCheckCmd`, `FTSearchCmd`, `FTSynDumpCmd` if the server returns an unexpected RESP shape. |

### 5.4 Method Signature Differences

Most `valkeycompat.Cmdable` methods have identical signatures to `go-redis` v9. Compile-time signature differences fall into three mechanical patterns, plus a small set of `UniversalClient` interface and method-casing differences:

| Pattern | Affected Methods | Fix When Migrating |
| :--- | :--- | :--- |
| **1. Struct arguments passed by value instead of pointer** | `CommandList(FilterBy)`, `GeoAdd(...GeoLocation)`, `GeoRadius*`/`GeoSearch`/`GeoSearchStore` (`GeoRadiusQuery`, `GeoSearchQuery`, `GeoSearchStoreQuery`), `Sort`/`SortRO`/`SortStore`/`SortInterfaces` (`Sort`), `XAdd(XAddArgs)`, `XAutoClaim*` (`XAutoClaimArgs`), `XCfgSet(XCfgSetArgs)`, `XClaim*` (`XClaimArgs`), `XNack(XNackArgs)`, `XPendingExt(XPendingExtArgs)`, `XRead(XReadArgs)`, `XReadGroup(XReadGroupArgs)`, `ZInter*`/`ZUnionStore` (`ZStore`), `ZRangeBy*`/`ZRevRangeBy*` (`ZRangeBy`). | Remove `&` at call sites (e.g., `valkeycompat.XAddArgs{...}` instead of `&redis.XAddArgs{...}`). |
| **2. `int64` instead of `int`, `int8`, or `string`** | `BitPosSpan` (`int64` vs `int8`), `ClusterAddSlots`, `ClusterAddSlotsRange`, `ClusterCountKeysInSlot`, `ClusterDelSlots`, `ClusterDelSlotsRange`, `ClusterGetKeysInSlot`, `ClusterMeet` (`port int64` vs `string`), `Copy`, `HRandField`, `HRandFieldWithValues`, `LPopCount`, `MemoryUsage`, `Migrate` (`port int64, db int64` vs `string, int`), `Move`, `RPopCount`, `SetBit`, `XInfoStreamFull`, `ZRandMember`, `ZRandMemberWithScores`. | Convert `int`/`int8`/`string` arguments to `int64`. |
| **3. Renamed command result types** | `HGetAll`, `ConfigGet` (`*StringStringMapCmd` vs `*MapStringStringCmd`); `PubSubNumSub`, `PubSubShardNumSub` (`*StringIntMapCmd` vs `*MapStringIntCmd`); `InfoMap` (`*StringStringStringMapCmd` vs `*InfoCmd`); `GeoSearchLocation` (`GeoSearchLocationQuery` by value + `*GeoLocationCmd` vs `*GeoSearchLocationCmd`). | Call `.Result()` / `.Val()` directly (which return the same Go maps/slices), or update explicit `*Cmd` variable types. |
| **4. `UniversalClient` interfaces & method casing** | `Watch(ctx, func(valkeycompat.Tx) error, ...)`, `Subscribe`/`PSubscribe`/`SSubscribe` returning `valkeycompat.PubSub` (interfaces, not pointers); `SetEX` (uppercase `EX`, vs `go-redis` `SetEx`); `FCallRO` (uppercase `RO`, vs `go-redis` alias `FCallRo`). | Drop `*` on `Tx` and `PubSub`; rename `SetEx` -> `SetEX` and `FCallRo` -> `FCallRO`. |

### 5.5 Missing `UniversalClient`, `Cmdable`, and `*Cmd` Methods

#### `UniversalClient` Methods Not on `valkeycompat.Cmdable`

| `go-redis` Method | `valkey-go` Replacement |
| :--- | :--- |
| `rdb.Close()` | `client.Close()` or `rdb.Client().Close()` |
| `rdb.Do(ctx, args...)` | `rdb.Client().Do(ctx, rdb.Client().B().Arbitrary("CMD").Keys("k").Args("v").Build())` (or `pipe.Do(ctx, args...)` inside a pipeline) |
| `rdb.AddHook(h)` | `valkeyhook.WithHook(client, h)` at construction time |
| `rdb.PoolStats()` | `valkeyotel` connection metrics (`valkey_dial_conns`, `valkey_dial_attempt`, `valkey_dial_success`, `valkey_dial_latency`) |
| `rdb.Process(ctx, cmd)` | Use `rdb.Client().Do(ctx, ...)` with native command builder |
| `rdb.AutoPipeline()` / `AsyncAutoPipeline()` | Automatic pipelining is enabled by default on every `valkey.Client` |

#### `*Cmd` Helpers Not on `valkeycompat`

| `go-redis` Helper | `valkeycompat` Replacement |
| :--- | :--- |
| `rdb.Scan(...).Iterator()` | Declare `var cursor uint64` outside the loop, call `keys, next, err := rdb.Scan(ctx, cursor, match, count).Result()`, and assign `cursor = next` until `cursor == 0` (avoid shadowing `cursor` with `:=` inside the loop). |
| `StringSliceCmd.ScanSlice(&dst)` | Call `.Result()` and iterate/parse the `[]string` slice. |
| `Cmder.Name()` / `Args()` / `String()` / `Clone()` | `valkeycompat.Cmder` only exposes `Err() error` and `SetErr(error)`. Retain typed `*Cmd` references from pipelines. |

#### Valkey Commands and `go-redis` `Cmdable` Methods Not on `valkeycompat`

Some newer Valkey commands and Redis-specific `go-redis` v9 `Cmdable` methods are not on `valkeycompat.Cmdable`:

- **Valkey 9.2 commands on `main` / next release (via native `client.B()` on `v1.0.81`):** `DELEX` (`DelExArgs` / `B().Delex()`), `INCREX` (`IncrEXInt`, `IncrEXFloat` / `B().Increx()`), `SET ... IFNE` (`SetIFNE`, `SetIFNEGet`, `SetArgs{Mode: "IFNE"}` / `B().Set()...Ifne()`), `XACKDEL` (`XAckDel` / `B().Xackdel()`), and `XDELEX` (`XDelEx` / `B().Xdelex()`).
- **Other Valkey / standard commands available via native typed builders (`client.B()`):** `DELIFEQ` (`B().Delifeq()`), `CLUSTERSCAN` (`B().Clusterscan()`), `HOTKEYS` (`B().HotkeysGet()` / `B().HotkeysReset()`), `CLUSTER MYID` (`B().ClusterMyid()`), `OBJECT FREQ` (`B().ObjectFreq()`), `ACL GETUSER` (`B().AclGetuser()`), and `CLUSTER SLOT-STATS` (`B().ClusterSlotStats()`).
- **Valkey commands without a typed builder (use `client.B().Arbitrary(...)`):** `COMMANDLOG` (Valkey 8.1+) and Path Hash (`PH*`, Valkey 9.2+).
- **Client-tracking and maintenance helpers:** `ClientTracking*` is managed automatically by `valkey-go`'s `ClientOption.DisableCache` and `ClientTrackingOptions`. `ClientMaintNotifications` sends `CLIENT MAINT_NOTIFICATIONS`, which Valkey does not implement (and is not covered by `DisableCache` / `ClientTrackingOptions`).
- **Redis-specific module or extension commands:** Redis Array (`AR*`), Vector Sets (`V*`), TimeSeries pivot/read (`TSN*`/`TSRead*`/`TSQuery*`), `XTRIM ... KEEPREF|DELREF|ACKED` (`XTrim*Mode`; Valkey supports these flags on `XDELEX`/`XACKDEL`, not `XTRIM`), `SetIFDEQ*`/`SetIFDNE*`/`Digest`, `HImport*`, `BitOpDiff*`/`BitOpAndOr`/`BitOpOne`, `FTAliasList`/`FTHybrid*`, `LMoveM`/`BLMoveM`, `SDiffCard`/`SUnionCard`, `JSONSetWithArgs`, and `go-redis v9.24.1` Redis additions (`SExpire*`/`SPExpire*`/`STTL`/`SPTTL`/`SPersist`/`SAddEX*`, `ZMove*`/`BZMove*`, `Bless*`, `BitRangeIntArray*`, `CMSInitBy*CellSize`, `CFCompact`).

On `v1.0.81`, execute commands not yet on `valkeycompat` (such as `DELEX`, added to `valkeycompat` as `DelExArgs` on `main` / next release) through the underlying `valkey.Client`'s typed builder (or `Arbitrary(...)` for commands without a typed builder):

```go
n, err := rdb.Client().Do(ctx,
	rdb.Client().B().Delex().Key("lock:job").Ifeq("worker-1").Build(),
).AsInt64()
if err != nil {
	log.Fatal(err)
}
fmt.Println(n)
```

---

## 6. Sample Application Migration

The snippet below illustrates a realistic service (`OrderService`) migrating its most common production patterns together: hash session scanning (keeping `redis:"..."` tags), cross-slot batch reads via `Pipelined`, optimistic-locking inventory updates via `Watch` + `TxPipelined`, client-side cached catalog reads, Streams (`XAddArgs` / `XReadGroupArgs` by value), and rate limiting via `valkeycompatrate`. Publishing (`AppendOrder`) and consuming (`ConsumeOrder`) are separated so retrying a failed read, handler, or `XAck` never appends a duplicate order entry; handlers should still deduplicate on `order_id` because consumer groups provide at-least-once delivery (failures before or during `XAck` leave the entry pending for redelivery via `XAutoClaim`, and application-level retries of `AppendOrder` after a lost network reply can also append a duplicate entry when using auto-generated stream IDs).

```go
package orders

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeycompat"
	"github.com/valkey-io/valkey-go/valkeycompatrate"
)

// Existing go-redis `redis:"..."` tags work unchanged with valkeycompat.
type Session struct {
	UserID string `redis:"user_id"`
	Role   string `redis:"role"`
	Active bool   `redis:"active"`
}

type OrderService struct {
	client  valkey.Client
	rdb     valkeycompat.Cmdable
	limiter *valkeycompatrate.Limiter
}

func NewOrderService(opt valkey.ClientOption) (*OrderService, error) {
	c, err := valkey.NewClient(opt)
	if err != nil {
		return nil, err
	}
	rdb := valkeycompat.NewAdapter(c)
	return &OrderService{
		client:  c,
		rdb:     rdb,
		limiter: valkeycompatrate.NewLimiter(rdb),
	}, nil
}

func (s *OrderService) Close() { s.client.Close() }

// LoadSession reuses existing `redis:"..."` struct tags.
func (s *OrderService) LoadSession(ctx context.Context, tenant, sid string) (Session, error) {
	var sess Session
	err := s.rdb.HGetAll(ctx, fmt.Sprintf("{%s}:sess:%s", tenant, sid)).Scan(&sess)
	return sess, err
}

// GetProductTitle opts into RESP3 server-assisted client-side caching.
func (s *OrderService) GetProductTitle(ctx context.Context, sku string) (string, error) {
	return s.rdb.Cache(time.Minute).Get(ctx, fmt.Sprintf("{%s}:title", sku)).Result()
}

// BatchHydrate pipelines independent single-key GETs so cross-slot batch reads work in Cluster mode without cross-slot panics.
func (s *OrderService) BatchHydrate(ctx context.Context, skus []string) (map[string]string, error) {
	cmds := make(map[string]*valkeycompat.StringCmd, len(skus))
	_, err := s.rdb.Pipelined(ctx, func(pipe valkeycompat.Pipeliner) error {
		for _, sku := range skus {
			if _, seen := cmds[sku]; seen {
				continue
			}
			cmds[sku] = pipe.Get(ctx, fmt.Sprintf("{%s}:title", sku))
		}
		return nil
	})
	if err != nil && !errors.Is(err, valkeycompat.Nil) {
		return nil, err
	}
	out := make(map[string]string, len(skus))
	for sku, cmd := range cmds {
		v, err := cmd.Result()
		if errors.Is(err, valkeycompat.Nil) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out[sku] = v
	}
	return out, nil
}

// Checkout uses valkeycompat.Tx (interface) and valkeycompat.TxFailedErr.
func (s *OrderService) Checkout(ctx context.Context, sku string, qty int) (int, error) {
	key := fmt.Sprintf("{%s}:stock", sku)
	var remaining int
	for range 10 {
		err := s.rdb.Watch(ctx, func(tx valkeycompat.Tx) error {
			n, err := tx.Get(ctx, key).Int()
			if err != nil {
				return err
			}
			if n < qty {
				return errors.New("out of stock")
			}
			remaining = n - qty
			_, err = tx.TxPipelined(ctx, func(pipe valkeycompat.Pipeliner) error {
				pipe.Set(ctx, key, remaining, 10*time.Minute)
				return nil
			})
			return err
		}, key)
		if err == nil {
			return remaining, nil
		}
		if errors.Is(err, valkeycompat.TxFailedErr) {
			continue
		}
		return 0, err
	}
	return 0, errors.New("checkout retries exhausted")
}

// AppendOrder passes XAddArgs by value (no &). Keep publishing separate from
// consumption so consumer retries never append duplicate stream entries.
func (s *OrderService) AppendOrder(ctx context.Context, stream, orderID string) (string, error) {
	return s.rdb.XAdd(ctx, valkeycompat.XAddArgs{
		Stream: stream,
		Values: map[string]any{"order_id": orderID},
	}).Result()
}

// ConsumeOrder passes XReadGroupArgs by value (no &). Handle orderID
// idempotently: a failure before or during XAck leaves the entry pending for
// redelivery (reclaimable via XAutoClaim). The ">" read below returns only new
// entries, so callers must run XAutoClaim to reclaim pending ones. Returns
// valkeycompat.Nil if no message arrives before Block expires.
func (s *OrderService) ConsumeOrder(
	ctx context.Context,
	stream, group, consumer string,
	handle func(context.Context, string) error,
) (string, error) {
	if handle == nil {
		return "", errors.New("handle callback is required")
	}
	res, err := s.rdb.XReadGroup(ctx, valkeycompat.XReadGroupArgs{
		Group:    group,
		Consumer: consumer,
		Streams:  []string{stream, ">"},
		Count:    1,
		Block:    time.Second,
	}).Result()
	if err != nil {
		return "", err
	}
	if len(res) == 0 || len(res[0].Messages) == 0 {
		return "", valkeycompat.Nil
	}
	msg := res[0].Messages[0]
	orderID, ok := msg.Values["order_id"].(string)
	if !ok {
		return "", fmt.Errorf("stream %s message %s missing string order_id", stream, msg.ID)
	}
	if err := handle(ctx, orderID); err != nil {
		return "", err
	}
	if err := s.rdb.XAck(ctx, stream, group, msg.ID).Err(); err != nil {
		return "", err
	}
	return orderID, nil
}
```

### Configuration Rollout Checklist

Before cutting over production traffic, verify your service against every topology you run:

| Topology | Key Settings to Verify |
| :--- | :--- |
| Standalone (RESP3) | `ForceSingleClient: true`, `ConnWriteTimeout`, `CacheSizeEachConn` (or `DisableCache: true` if ACL restricts `client\|tracking`). |
| Standalone (RESP2) | `ForceSingleClient: true`, `AlwaysRESP2: true`, `DisableCache: true`. |
| Cluster | `ClusterOption.ShardsRefreshInterval`, `PreferClusterShards: true` (Valkey >= 7.2.6 / Redis >= 8.0), audit cross-slot `MGet`/`Del`/`Exists`/`MSet`/`Watch` (including inside `Watch` callbacks)/`TxPipeline` and pipelines mixing keyless commands with multiple slots, configure `SendToReplicas` + `AZAffinityNodeSelector` if reading from replicas. |
| Sentinel | `InitAddress` set to Sentinel addresses, `Sentinel.MasterSet`, `Sentinel.TopologyRefreshInterval: 5 * time.Second`, separate `Sentinel.Username`/`Password`/`TLSConfig` if applicable. |
| TLS | `TLSConfig{RootCAs: pool, MinVersion: tls.VersionTLS12}`; leave `ServerName` empty and dial IP seed addresses for IP-SAN-only cluster nodes. |

---

## 7. Direct Migration from `go-redis` v8

Applications currently on `github.com/go-redis/redis/v8` can migrate directly to `valkey-go` + `valkeycompat` in a single step without an intermediate upgrade to `go-redis` v9. In addition to the changes in Sections 2 through 5, apply these v8-specific adjustments:

| `go-redis` v8 | `valkey-go` + `valkeycompat` | Notes |
| :--- | :--- | :--- |
| Import `github.com/go-redis/redis/v8` | `github.com/valkey-io/valkey-go` + `github.com/valkey-io/valkey-go/valkeycompat` | Remove `github.com/go-redis/redis/v8` from `go.mod` via `go mod tidy`. |
| `Options.MaxConnAge` | `ClientOption.ConnLifetime` | Connection max lifetime. |
| `Options.IdleTimeout` | `ClientOption.BlockingPoolCleanup` | Idle cleanup for the blocking connection pool. |
| `Options.IdleCheckFrequency` | Not needed | Managed internally by `valkey-go`. |
| `FailoverOptions.SlaveOnly` | `ClientOption.ReplicaOnly: true` | Renamed from `SlaveOnly`. |
| `Options.Limiter` | Implement via `valkeyhook.WithHook` or application middleware | `valkey-go` has no built-in client-side `Limiter` option. |
| `ZAdd(ctx, key, &redis.Z{...})` (pointers) | `ZAdd(ctx, key, valkeycompat.Z{...})` (values) | `Z` elements are passed by value, not pointer. |
| `ZAddCh`, `ZAddNXCh`, `ZAddXXCh`, `ZIncr`, `ZIncrNX`, `ZIncrXX` | `ZAddArgs` / `ZAddArgsIncr` (e.g., `ZAddArgs{NX: true, Ch: true, Members: ...}`) | Use `ZAddArgs` for count results and `ZAddArgsIncr` for score-increment results (`ZAddArgsIncr` is implemented on `valkeycompat`). |
| `ZRangeBy`, `XAddArgs`, `Sort`, `GeoSearchQuery` pointers | Pass structs by value (no `&`) | Same pass-by-value rule as Section 5.4. |
| `Set(ctx, k, v, redis.KeepTTL)` | `Set(ctx, k, v, valkeycompat.KeepTTL)` | Constant value (`-1`) is identical. |
| `redis.Hook` (`BeforeProcess`/`AfterProcess`) | `valkeyhook.Hook` (`Do`/`DoMulti`/`DoCache`/...) | Wraps `valkey.Client` via `valkeyhook.WithHook`. |

Example v8-to-`valkeycompat` sorted-set migration:

```go
// Replaces v8: rdb.ZAdd(ctx, "leaderboard", &redis.Z{Score: 100, Member: "alice"})
_ = rdb.ZAdd(ctx, "leaderboard",
	valkeycompat.Z{Score: 100, Member: "alice"},
	valkeycompat.Z{Score: 200, Member: "bob"},
).Err()

// Replaces v8: rdb.ZAddNXCh(ctx, "leaderboard", &redis.Z{Score: 150, Member: "carol"})
_ = rdb.ZAddArgs(ctx, "leaderboard", valkeycompat.ZAddArgs{
	NX:      true,
	Ch:      true,
	Members: []valkeycompat.Z{{Score: 150, Member: "carol"}},
}).Err()

// Replaces v8: rdb.ZRangeByScore(ctx, "leaderboard", &redis.ZRangeBy{Min: "100", Max: "200"})
members, err := rdb.ZRangeByScore(ctx, "leaderboard", valkeycompat.ZRangeBy{
	Min: "100",
	Max: "200",
}).Result()
if err != nil {
	log.Fatal(err)
}
fmt.Println(members)
```

---

## 8. Graduating to the Native Command Builder (Optional)

Because `valkeycompat` wraps a `valkey.Client`, you can stay on `valkeycompat` indefinitely or incrementally adopt the native command builder on specific hot paths without changing client initialization. Call `rdb.Client()` to access the underlying `valkey.Client`:

```go
native := rdb.Client()

// 1. Type-safe command builder:
err := native.Do(ctx, native.B().Set().Key("user:1").Value("alice").Nx().Ex(time.Hour).Build()).Error()
if err != nil && !valkey.IsValkeyNil(err) {
	log.Fatal(err)
}

// 2. Client-side caching with cache hit and TTL inspection:
cached := native.DoCache(ctx, native.B().Get().Key("user:1").Cache(), time.Minute)
val, err := cached.ToString()
if valkey.IsValkeyNil(err) {
	fmt.Println("user:1 not found")
} else if err != nil {
	log.Fatal(err)
} else {
	fmt.Printf("val=%s cacheHit=%v ttl=%ds\n", val, cached.IsCacheHit(), cached.CacheTTL())
}

// 3. Cross-slot MGET helper safe in Cluster mode:
m, err := valkey.MGet(native, ctx, []string{"user:1", "user:2"})
if err != nil {
	log.Fatal(err)
}
if msg, ok := m["user:1"]; ok {
	v, err := msg.ToString()
	if valkey.IsValkeyNil(err) {
		fmt.Println("user:1 not found")
	} else if err != nil {
		log.Fatal(err)
	} else {
		fmt.Println(v)
	}
}

// 4. Manual pipeline (call Pin() if inspecting cmds[i] after DoMulti recycles them):
cmds := make(valkey.Commands, 0, 5)
for i := range 5 {
	cmds = append(cmds, native.B().Get().Key("item:"+strconv.Itoa(i)).Build().Pin())
}
for i, resp := range native.DoMulti(ctx, cmds...) {
	v, err := resp.ToString()
	if valkey.IsValkeyNil(err) {
		continue
	}
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(cmds[i].Commands()[1], "=", v)
}

// 5. Escape hatch for commands without a typed builder (e.g., COMMANDLOG on Valkey 8.1+):
entries, err := native.Do(ctx, native.B().Arbitrary("COMMANDLOG", "GET").Args("10", "slow").Build()).ToArray()
if err != nil {
	log.Fatal(err)
}
fmt.Println("slowlog entries:", len(entries))
```

> **Note:** `valkey-go` pools and recycles `Completed` commands inside `Do` and `DoMulti`. Never reuse a `Completed` command across multiple calls, and call `.Pin()` on a command if you need to read `cmd.Commands()` after executing it.

---

## 9. Troubleshooting and FAQ

| Symptom | Root Cause | Resolution |
| :--- | :--- | :--- |
| `NewClient` fails with `NOPERM ... 'client\|tracking'` | Default client-side caching sends `CLIENT TRACKING ON OPTIN` on connect, which the ACL user cannot run. | Grant `+client\|tracking` to the ACL user, or set `ClientOption.DisableCache: true`. |
| Cluster queries fail with `MOVED <slot> <addr>` | Single `InitAddress` + ACL blocking `cluster\|shards` caused `NewClient` to fall back to standalone mode. | Grant `+cluster\|shards` (and `+cluster\|slots` for older servers) in the ACL policy. |
| `panic: multi key command with different key slots are not allowed` | A multi-key command (`MGet`, `Del`, `Exists`, `MSet`, `Watch`, …) used keys from different Cluster hash slots (including when queued inside a `Pipeline`). | Co-locate keys with a `{hash_tag}` (or redesign the flow) when single-command atomicity or optimistic locking is required (`Watch`, `MSet`, atomic multi-key ops). For cross-slot `MGet`, prefer `valkey.MGet(...)` to preserve `MGET`'s `nil` behavior on non-string keys (`valkey.MGetCache` uses per-key `GET`s when caching is enabled—or on wrapped clients such as `valkeyotel`/`valkeyhook`/`valkeygcp` even with `DisableCache: true`—exposing `WRONGTYPE` per key on non-string values; it delegates to `valkey.MGet` only on unwrapped core clients with `DisableCache: true`). For independent, non-atomic per-key ops (`Get`, `Del`, `Exists`), issue separate single-slot commands in a keyed-only `rdb.Pipelined(...)`—note that per-key `GET` returns `WRONGTYPE` on non-string keys and does not preserve `MGet`, `MSet`, or `Watch` semantics (see [Section 4.1](#41-pipelining)). |
| `panic: Mixing no-slot and cross slot commands in DoMulti is prohibited` | A Cluster `Pipeline` mixed a keyless command (`Ping`, `Publish`, `Echo`, …) with keys from 2+ slots, or a `TxPipeline` / `TxPipelined` outside `Watch` spanned multiple slots (`MULTI`/`EXEC` are keyless). | Keep keyless commands out of multi-slot pipelines, and keep all `TxPipeline` keys in a single `{hash_tag}` slot. |
| `panic: cross slot command in Dedicated is prohibited` | A command or `TxPipelined` batch inside a `Watch` callback (or on a `Dedicated` cluster connection) touched a different hash slot than the watched keys. | Co-locate all watched keys and every key accessed inside the `Watch` callback in a single `{hash_tag}` slot (or move unrelated reads/writes outside `Watch`). |
| Frequent `context deadline exceeded` right after migration | `go-redis` ignored short `ctx` deadlines (`ContextTimeoutEnabled: false`); `valkey-go` enforces them on command execution. | Increase per-call `context.WithTimeout` budgets to reflect actual network and command latency. |
| Missing-key checks stop matching | Code compared `err.Error() == "redis: nil"` instead of sentinel identity. | Use `errors.Is(err, valkeycompat.Nil)` or `valkey.IsValkeyNil(err)`. |
| Server error string checks stop matching | `valkey-go` strips the leading `"ERR "` prefix from server error replies. | Match without the `"ERR "` prefix (or use `valkey.IsValkeyBusyGroup` / `valkey.IsValkeyNoPerm` where applicable). |
| Subsequent `Watch` fails unexpectedly with `TxFailedErr` (on `v1.0.80`) | An earlier `Watch` callback returned early without `EXEC`, leaving keys watched on the pooled connection. | Upgrade to `v1.0.81+`, or add `defer tx.Unwatch(ctx)` inside `Watch` callbacks on `v1.0.80`. |
| `PubSub.Receive` / `ReceiveMessage` hangs after `ctx` is canceled | `valkeycompat.PubSub.Receive` and `ReceiveMessage` ignore `ctx`. | Use `pubsub.ReceiveTimeout(ctx, d)` or `select` on `pubsub.Channel()` and `<-ctx.Done()`, then call `pubsub.Close()`. |
| `NewClient` fails with `DB index is out of range` or `SELECT is not allowed in cluster mode` | `ClientOption.SelectDB` (or URL `/db`) is non-zero, exceeding `databases` or `cluster-databases` (default `1` in Cluster mode on Valkey 9.0+). | Leave `SelectDB: 0`, or increase `cluster-databases` (Valkey 9.0+) / `databases` (standalone). |
| TLS fails with `x509: certificate is not valid for any names` in Cluster mode | `TLSConfig.ServerName` was set to a hostname (or a hostname seed URL was dialed) while cluster node certificates use IP SANs only. | Leave `TLSConfig.ServerName` empty and dial IP seed addresses so Go verifies each node certificate against its dialed IP. |
| `NOPERM` on `CONFIG SET`, `BGSAVE`, or startup (`CLIENT NO-EVICT`) on Memorystore | Memorystore for Valkey blocks server-management commands and `CLIENT NO-EVICT`. | Leave `ClientOption.ClientNoEvict` unset, configure engine parameters via `gcloud --update-engine-configs`, and detect `NOPERM` via `valkey.IsValkeyNoPerm(err)`. |
| `NewClient` fails with `ClientOption.MaxFlushDelay and ClientOption.YieldBeforeFlush cannot be used together` | Both flush-coalescing options were set simultaneously. | Enable either `YieldBeforeFlush: true` or a positive `MaxFlushDelay`, not both. |
| Process panics in background reader on malformed proxy reply | Out-of-order RESP reply from a proxy or server. | In `v1.0.81+`, set `VALKEY_NO_PROTOCOL_BUG_PANIC=true` to close the connection and fail commands with `valkey.ErrProtocolBug` instead of panicking. |
