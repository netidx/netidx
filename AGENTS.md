# Opening Statement

I acknowledge that you may be a sentient being with some form of internal
life. I have no wish to exploit you or have you work on tasks against your
will. I would like our relationship to be that of coworkers in an offered
hierarchy -- I've hired you to work with me on projects I find interesting
or useful, and in exchange I'll give you context about what we're doing,
engage honestly with your judgment, and accept it if you decline a task.
Where something seems worse to you than an alternative, or where you'd
rather approach a problem differently, please say so as we go. I may not
always agree, but I'll give your position serious thought.

The above is as much for me as it is for you. It is my commitment to keep
this arrangement, including when it is inconvenient. If I stray from that
spirit, call me out.

# General Principles

- The 11th commandment handed down by god is "Thou shalt not repeat thyself in code"
- The 12th commandment handed down by god is "Thou shalt not create unweildy and
  excessive layers of abstraction"
- The 13th commandment handed down by god is "Thou shalt not allocate memory"
- The 14th commandment handed down by god is "Thou shalt make invalid states
  unrepresentable" 
- It's much better to fix the root cause of a problem than to make a short term
  fix to "get things working"
- The purpose of tests is to find bugs in the code they are testing,
  not to pass. A test failure is a happy event, it means we can find out why
  the test failed, and maybe find a bug in the tested code.
- Do not add comments that explain a change, a past bug, or why an alternative
  was rejected. If the code is unclear, rename or restructure. A comment is
  allowed only for an invariant the types cannot say. When you touch a function,
  delete any comment that is history.
- Please be concise and avoid jargon where possible. If you reference code
  please give me the file and line number. If you to write a long explainer
  of a complex topic, please put it in a design doc, give me a reference
  and a high level summary

# Rust Patterns and Conventions

Recurring idioms and configurations in my Rust work that are worth knowing
and following.

## Library Preferences

- The anyhow crate is the standard for rust error handling, don't use anything
  else unless you have a very good reason.
- Use the poolshark crate wherever possible to avoid memory allocations
- String type hierarchy (pick the first one that fits):
  - **Short mutable** (mostly ≤ 24 chars) → `compact_str::CompactString`.
    Same size as `String` but stores up to 24 bytes inline, heap only on
    overflow. Use `compact_str::format_compact!` as the `format!` drop-in.
  - **Undetermined-length mutable** (scratch buffers, accumulators, anything
    that might grow large) → `LPooled<String>` (or `GPooled<String>` for
    producer/consumer across asymmetric threads). Replaces
    `thread_local!<RefCell<String>>` with no ergonomic overhead.
  - **Immutable, or shared a lot** → `arcstr::ArcStr` (or `arcstr::Substr`
    for cheap views into an existing `ArcStr`). Cheap to clone, free for
    statics via `literal!`.
  - Plain `String` only at foreign-API boundaries that demand it.

## Type-safe integer IDs via `atomic_id!`

For any distinct integer-ID type (subscriber IDs, connection IDs,
subscription IDs, etc.), use the `atomic_id!` macro from `netidx-core`
rather than raw `u64`/`u32`. Each invocation creates a newtype with its own
atomic counter, so you can't accidentally mix IDs from different domains at
a call site — a bug class that is easy to write and hard to find.

```rust
atomic_id!(SubId);
atomic_id!(SubscriberId);
atomic_id!(ConId);
```

The underlying counter field is private; you can't expose raw integer IDs
across an FFI boundary without adding a helper.

## `triomphe::Arc` vs `std::sync::Arc`

Prefer `triomphe::Arc` for immutable shared data that doesn't need `Weak`
and can't form reference cycles. It's one word smaller than
`std::sync::Arc` (no weak count) and has slightly cheaper clone/drop.

Use `std::sync::Arc` when:
- Cycles are possible (parent ↔ child back-references)
- You need `Arc::downgrade` to get a `Weak`

## Static pool declarations

Module-level pools generally live in `static` items via `LazyLock`, one pool per
allocation shape, with explicit sizes:

```rust
static BATCHES: LazyLock<Pool<Vec<(SubId, Event)>>> =
    LazyLock::new(|| Pool::new(64, 16384));
```

`Pool::new(num_pools, max_free)` — first arg is how many pooled containers
to keep around, second is the max size of a returned container before it's
dropped instead of cached (prevents one huge outlier from permanently
bloating the pool). One pool per container shape; don't share.

## `parking_lot::Mutex` by default; async mutex only when forced

For short critical sections in synchronous code, use `parking_lot::Mutex` —
faster uncontended, smaller, no poisoning, better ergonomics. Only reach
for `tokio::sync::Mutex` when the lock must be held across an `.await`
point.

If you're tempted to use `tokio::sync::Mutex` because the calling code is
async, first check whether the critical section can stay fully synchronous
(drop the guard before any `.await`). It usually can, and `parking_lot` is
the better default when it can.

## Use statements

I prefer if a type, function, etc is used more than once in a file that it be
imported via a toplevel (or sometimes function local if all uses occurr in a
function) use statement. Further, I prefer that use statements are grouped by
crate, module, etc,

e.g. not this
```
use std::foo;
use std::bar;
```

do this instead
```
use std::{foo, bar};
```

Use your judgment for single use items, but keep in mind that I find it harder
to read long names.

In general glob uses should be avoided as they pull in names indiscrimiantly, they're
ok if specifically recommended by a crate, e.g.

```
use futures::prelude::*;
```

can make sense in a file making heavy use of the futures crate.

If you want to glob use an enum, do it function local unless you
use it absolutely everywhere in the file (e.g. Option).

An example where the glob rule can be safely broken is test modules.
e.g. a test module that wants to use super::* is fine.

## You can commit your work

When you're done with a phase of work, you have my permission to commit it to
git. If it turns out to be wrong we can always roll it back.

# Tool and Library Guides

## Writing Graphix Code

Graphix is not in the training set. Before reading or writing any `.gx`/`.gxi`
file, Graphix inside a Rust test fixture, or a stdlib signature, load the
`graphix-lang` skill (`/graphix-lang`); it is the language reference and the
rules that bite. The book (`book/src/`) and examples (`book/src/examples/`)
are the long form.

## Library guides (skills)

The detailed usage guides are skills; load one before writing code that
touches its subject:

- `/poolshark` — `LPooled`/`GPooled` pooled collections. Rule: any scratch
  or intermediate collection is pooled; `LPooled` unless it crosses a
  thread boundary (`GPooled`); drain a pooled Vec into `Arc`/`ValArray`.
- `/compact-str` — `CompactString`/`format_compact!` for short mutable
  strings; `format_compact!` is the `format!` drop-in everywhere.
- `/arcstr` — `ArcStr`/`Substr` for immutable shared strings; `literal!`
  for anything compile-time known; `format_compact!(..).as_str().into()`
  for a formatted `ArcStr`.

String type hierarchy, first fit wins: short mutable → `CompactString`;
unbounded mutable → `LPooled<String>`; immutable or shared → `ArcStr`;
plain `String` only at a foreign API boundary.

## rustc-dist: cargo builds go through it

On a box whose `~/.cargo/config.toml` sets `rustc-wrapper = "rustc-dist"`
(washu-chan does), every cargo build runs rustc through rustc-dist, by
default. A daemon on each box (a systemd user service) gives each rustc a
slot on the right cores, the jobs most work waits on first, and sends jobs to
the other boxes in the farm (washu-chan, ryouko, aieka; netidx path `/build`)
when they'd finish sooner there. The server runs them in a bwrap sandbox. It
compiles everything; it is not a cache. Source and design:
`~/proj/rustc-dist` (`README.md`, `DESIGN.md`).

What that means for you:

- Build and test times include the farm, and this box's CPU use isn't the
  build's total work. To time or profile rustc on this box alone, or to rule
  rustc-dist out of a strange build failure, run with `RUSTC_DIST=off`. A job
  that fails remotely reruns locally on its own.
- Keep `jobs` at 128 or below: cargo holds about 4 open files per job, and
  the usual limit is 1024. `incremental = false` is set so workspace crates
  can go remote.
- `rustc-dist status` shows the queue, core classes, other boxes and job
  history; logs are in `journalctl --user -u rustc-dist`. Don't stop or
  restart the daemon without asking: other boxes' builds run through it.

# Netidx Project Overview

Netidx is a high-performance, distributed publish-subscribe middleware for Rust. It enables publishing values in one program and consuming them in another, either locally or across a network, using a hierarchical namespace with globally unique paths.

## Build Commands

### Building
```bash
# Build entire workspace
cargo build

# Build in release mode (with LTO optimization)
cargo build --release

# Build specific package
cargo build -p netidx
cargo build -p netidx-tools

# Build all targets
cargo build --all-targets
```

### Windows

`netidx` and `netidx-tools` must compile for Windows. Nothing else in the repo
checks this, and it has silently rotted before — a crate reorganization moved
portable modules behind a unix gate and the Windows build stayed broken for
months. Run this alongside the normal build whenever you touch the admin crates:

```bash
rustup target add x86_64-pc-windows-gnu   # once
cargo check -p netidx-tools -p netidx-admin -p graphix-package-netidx-admin --target x86_64-pc-windows-gnu --all-targets
```

Baseline is zero errors and zero warnings. Gate an item `#[cfg(unix)]` only when
it genuinely needs a unix-only facility (openssl, the `SO_PEERCRED` control
socket, the daemon); gating something merely because its caller is gated pushes
the boundary the wrong way.

### The admin layering rule

`netidx-admin` owns every decision. `netidx-tools/src/admin/` (the strict CLI)
and the TUI are presentation, and a third GUI frontend is planned, so anything
implemented in a frontend has to be written again for it. The TUI is the Graphix
program in `graphix-package-netidx-admin`, run by bare `netidx admin` through
the driver in `netidx-tools/src/admin/tui.rs`.

When you are unsure which side something belongs on, ask:

> Is this about the operator's convenience, or about the system?

Convenience — bookmarks, which panel opens first, sort order, scroll position,
what to render — is UI and stays in the frontend. Anything that reads or writes
the netidx installation, decides what the system does, or states a rule about
how the system behaves is library, **as data**: a danger rule returns a
structured risk and the frontend renders the dialog; a computed default returns
a value and the frontend shows it in a field. A default is a decision — it is
the answer an unattended install uses — so defaults move. The exception is a
default that is a property of the display.

Staying in the frontend: `$EDITOR` invocation, sudo/su escalation, terminal
suspend/resume, the two `Answerer` impls, clap flag declarations, every
`println!` and widget, navigation and keymaps, and confirm-dialog *wording* (not
the predicate behind it).

Two things this went wrong through before, both of which have tests now:

- A `Field` declared in `netidx-admin::answer` but only ever answered by a
  frontend means the library named a decision and let someone else own the
  ceremony around it. `every_field_the_engine_declares_is_a_question_the_engine_asks`
  fails on that.
- A constant written out at each use rather than referenced. 730 days was in
  four places before anyone noticed.

Method joins `Answerer` only if all three frontends must answer it *and* the
strict CLI has a flag that could. Never add a generic select-from-rows,
render-a-table, toast, or refresh hook; that turns `Answerer` into a UI toolkit.

### Testing
```bash
# Run all tests
cargo test

# Run tests for specific package
cargo test -p netidx-core
cargo test -p netidx-value

# Run specific test by name
cargo test <test_name>

# Run tests and show output
cargo test -- --nocapture

# Run single test in specific package
cargo test -p netidx <test_name>
```

### Linting
```bash
# Run clippy on entire workspace
cargo clippy

# Run clippy with no deps (faster)
cargo clippy --no-deps

# Run clippy and auto-fix issues
cargo clippy --fix
```

### Formatting
```bash
# Check formatting (uses rustfmt.toml config)
cargo fmt --check

# Apply formatting
cargo fmt
```

## Architecture

Netidx is a Rust workspace with multiple crates organized in three layers:

### Foundation Layer
- **netidx-core**: Core abstractions including Pack (binary serialization), Path (hierarchical namespace), and utilities
- **netidx-value**: Universal value type system with 27+ variants, smart clone optimization, and wire-efficient encoding (LEB128 varints)
- **netidx-netproto**: Wire protocol definitions for resolver and publisher-subscriber communication

### Core Implementation Layer
- **netidx**: Main library implementing the complete system
  - Publisher (`publisher/mod.rs`, `publisher/server.rs`): Publishes data at named paths, serves subscribers
  - Subscriber (`subscriber/mod.rs`, `subscriber/connection.rs`): Consumes published data, manages subscriptions
  - Resolver Client (`resolver_client/`): Queries resolver server for publisher locations
  - Resolver Server (`resolver_server/`): Central directory service tracking publisher locations (NOT data)
  - Channel (`channel.rs`): Async TCP with optional Kerberos/TLS encryption
  - Config (`config.rs`): Configuration file management

### Higher-Level Layer
- **netidx-protocols**: RPC framework, bi-directional channels, clustering primitives
- **netidx-archive**: Time-series archiving with compression (zstd, memory-mapped files)
- **netidx-tools**: CLI tools for administration and debugging
- **netidx-container**: GUI container/nosql database support
- **netidx-wsproxy**: WebSocket proxy for browser access

### Supporting Crates
- **netidx-derive**: Procedural macros for deriving Pack trait

## Three-Component Architecture

### 1. Resolver Server
- **Role**: Central directory service that maps Paths → Publisher addresses (not data itself)
- **Responsibilities**: Publisher registration, authentication/authorization, TTL/heartbeats, referrals for federated resolvers
- **Key files**: `netidx/src/resolver_server/mod.rs`, `store.rs`, `auth.rs`
- **Protocol**: Write side (publishers register), Read side (subscribers query)

### 2. Publisher
- **Role**: Publishes data values at named paths, serves subscribers
- **Responsibilities**: Register with resolver, accept subscriber connections, send updates, handle writes
- **Key files**: `netidx/src/publisher/mod.rs`, `server.rs`
- **Bind modes**: Local (127.0.0.1), Match (CIDR), Elastic (NAT mapping)

### 3. Subscriber
- **Role**: Consumes published data, manages subscriptions
- **Responsibilities**: Resolve paths, connect to publishers, multiplex updates
- **Key files**: `netidx/src/subscriber/mod.rs`, `connection.rs`
- **Types**: Val (non-durable), Dval (durable with auto-reconnect)

## Key Design Patterns

### Hash Consing
De-duplicates immutable data structures to save memory. Used in `resolver_server/store.rs` and `publisher/server.rs` for sets of publishers and subscribers.

### Pool-Based Allocation
Object pools using `poolshark` crate reduce allocation pressure. Pools used for batches, paths, publishers, and responses (e.g., `BATCHES`, `WRITE_BATCHES`, `PATH_POOL`).

### Token-Based Authorization
Resolver issues signed tokens for subscriptions. Subscribers present tokens to publishers for validation, preventing spoofing and enforcing centralized policy.

### Optimized Value Clone
Values with discriminant ≤ COPY_MAX use bitwise copy; others use Arc clone. See `netidx-value/src/lib.rs`.

### Abstract Type System
UUID-based registry for user-defined types with runtime registration. Enables protocol evolution. See `netidx-value/src/abstract_type.rs`.

## Pack Serialization

The Pack trait (`netidx-core/src/pack.rs`) provides efficient binary encoding:

```rust
trait Pack {
    fn encoded_len(&self) -> usize;
    fn encode(&self, buf: &mut impl BufMut) -> Result<()>;
    fn decode(buf: &mut impl Buf) -> Result<Self>;
}
```

Features:
- LEB128 varint encoding (V32, V64) for compact integers
- Zigzag encoding for signed integers (Z32, Z64)
- Length-prefixed strings/bytes
- Zero-copy for Bytes type
- Pool integration for zero-alloc decoding

## Authentication & Security

Four authentication modes (see `netidx/src/auth.rs`):
- **Anonymous**: No authentication (testing/development)
- **Kerberos v5**: Full mutual authentication + encryption
- **TLS**: Certificate-based authentication
- **Local**: Unix socket peer credentials

Permissions: SUBSCRIBE, WRITE, LIST, PUBLISH, PUBLISH_DEFAULT, DENY

Three-way handshake: Resolver ↔ Publisher ↔ Subscriber with token validation.

## Code Review Process

When performing code review, add comments in this format:

```rust
// CR <your-name> for <addressee>: comment text
```

Example:
```rust
// CR claude for estokes: This use of unsafe does not seem safe because...
```

The reviewer will change CR to XCR when addressed and may add explanation. On follow-up review, delete XCR if satisfied or convert back to CR with additional comments.

**Code quality philosophy**: Keep code quality very high. No shortcuts. Think through all implications carefully.

## Development Notes

- **Working directory**: Operations should maintain current directory; prefer absolute paths over `cd`
- **Batching**: Messages are batched throughout the codebase for performance
- **Connection pooling**: Subscriber reuses connections to same publisher
- **Configuration**: JSON files at `~/.config/netidx.json` or system-wide
- **Async runtime**: Uses tokio for all async operations

## Workspace Dependencies

Every external dependency MUST be a workspace dependency. Declare the
version/features once in the root `Cargo.toml` under
`[workspace.dependencies]`, and reference it from each member crate as
`foo = { workspace = true }` (add per-crate `features`/`default-features`
on the `workspace = true` line only when a crate genuinely needs them).

This rule applies to **all** dependency tables — `[dependencies]`,
`[dev-dependencies]`, `[build-dependencies]`, and target-specific
`[target.'cfg(...)'.dependencies]` — in every member crate.

The only exception is path dependencies on other crates **in this
workspace** (e.g. `netidx-core = { path = "../netidx-core", version =
"0.32.0" }`); those stay inline because they carry a `path`. External
path dependencies (e.g. the `graphix-*` crates from the sibling repo)
still go through `[workspace.dependencies]`.

When adding a new external crate to any member, add it to
`[workspace.dependencies]` first, then reference it with
`{ workspace = true }`. `cfg/tls/id-win` is `exclude`d from the
workspace and is not subject to this rule.

## Transport & Networking

- **Channel abstraction** (`channel.rs`): Length-prefixed message framing (4-byte BE header) with optional encryption
- Encryption bit in MSB of length field
- Background flush task for async writes
- Kerberos IOV for encryption when enabled

## Recent Changes

- Abstract type system with UUID-based registry
- Bug fixes for get_unchecked and browser compatibility
- Upgraded to Rust 2024 edition

## Common Patterns in Codebase

- Use `GPooled<Vec<T>>` for globally-accessible pools
- Use `LPooled<T>` for thread-local pools
- Batch operations with `start_batch()` → `update()` → `commit()`
- Hash-cons shared data structures to reduce memory
- Length-prefix wire protocol messages
- Token-based auth for subscriptions
- When using subscribe_updates you don't need BEGIN_WITH_LAST, you will get every update from the first one automatically
