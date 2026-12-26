# Checking the resolver write client

**Status:** proposed 2026-12-26, nothing built. Function names refer to 1b7a08de.
Start only when rv-client-56 and rv-client-57 are closed, since every phase edits
`write_client.rs`.

## Why

The write client decides which resolvers a publisher's paths are sent to while
clusters are split, merged, grown, shrunk and restarted. When it is wrong, paths
disappear and nobody is told. Since 23 December, reviewing one set of fixes after
another has found over forty problems (rv-client-14 to rv-client-55), and about half
of them lose paths.

The hammer (`test/republish/hammer.rs`) found many of those, and has three limits:

- **It samples.** Real sockets and real timers make a plan take seconds, and a
  seed repeats the steps but not the timing.
- **It is only as good as its rules.** In the last three rounds almost every new
  bug came from loosening a rule, not from running more plans.
- **Its idea of a right answer is complicated.** `certain` has seven conditions
  for when a path must be found, and several bugs were hiding behind them.

So this proposes, in order: say exactly what right means, make the client's
decisions a plain state machine, run that in memory, then check every order of
events for small trees. Lean comes last, if at all.

## What right means

### Words

- A server **keeps** a path if it would accept it, and **refers** it if it would
  answer with a referral. `Store::check_referral` decides, from the server's
  config alone.
- The **keepers** of a path, for one client: start at the servers in the client's
  config, ask each one that is up, follow every referral, and collect the servers
  that keep the path. This uses what the servers say now, not what the client
  remembers.
- A state is **settled** when nothing is left to happen but time passing:
  - no request, reply or event is on its way, and no connection is being made
  - every retry that is scheduled is for servers that are down
  - no server has changed its config by `Server::reload` since it last answered
    this client, unless the referrals it gave have expired since

The last condition is there because a reload can change a server's parent, or the
members of a child, without dropping a connection. The client can't know until it
asks again. Adding or removing a child takes a restart, which the client does see.

### The properties

| Name | In every settled state |
|---|---|
| **Found** | Every keeper of a path the client publishes lists it, with the right flags, unless it refused it. |
| **Gone** | No server lists a path the client doesn't publish, unless the client has stopped sending that server heartbeats, so that it expires. |
| **Told** | `NotPublished` was the last thing reported for a path exactly when no keeper lists it. |
| **Quiet** | The client only holds on to servers in its config, servers that list or should list one of its paths, servers it needs to ask whether a prefix has come back, and, for at most one ttl, servers it could not unpublish from. |
| **Clean** | `waves`, `member_ops`, `in_flight_keys`, `send_reqs` and `clear_reqs` are empty. |

Two more hold in every state, settled or not:

- **Answered:** each `send` and `clear` is answered exactly once, and a publish isn't
  answered with an error if every keeper has accepted its paths.
- **Settles:** if nothing else fails, the client reaches a settled state within a
  fixed number of steps.

**Settles** is the only one about the future. It can still be checked in one state
at a time: from there, stop all faults, run a fixed fair order of steps, and
require a settled state within the limit. That matters because model checkers are
weakest on "eventually", and because "nobody asks again" (rv-client-54) then shows
up as a settled state where **Found** is false.

### What each would have caught

| Property | Bugs it describes |
|---|---|
| Found | rv-client-15 to 17, 27 to 30, 36, 38 to 40, 42, 44 to 50, 52 to 54, 56, 57, rv-server-06 |
| Gone | rv-client-07, 08, 14, 32, 33, 41 |
| Told | rv-client-24, 43 |
| Quiet | rv-client-51, and the first fix for 54, which undid it |
| Answered | rv-client-23 |
| none | a missing timeout on a socket (09), a delay that ends by itself (31), speed and memory (25, 34, 35, 55), code and test structure (18 to 21, 37), readers (10, 22, 26) |

This is a judgment from the CRs, not a test. Phase 3 tests it: put a sample of
these bugs back one at a time and see whether the property fails.

### A cluster whose members disagree

**Found** says every keeper, and the client doesn't do that today. It shows when a
cluster is restarted one server at a time to add or remove a child.

`--delay-reads` is meant to cover restarts: a server refuses reads for one writer ttl
after it starts, so that publishers have republished before anyone asks. That holds
when the whole cluster restarts together. Measured with a root of r0 and r1, a ttl of
4 s and `--delay-reads`:

| | child added | child removed |
|---|---|---|
| both restarted together | nothing hidden | nothing hidden |
| r0, then r1 | r1 hides the paths until it restarts (rv-client-56) | r0 hides them from the end of its delay until after r1 restarts (rv-client-57) |
| r0, then r1, on 811bce7b | paths lost when r1 restarts | nothing hidden |

- **Adding.** r0 refers `/a/x` to the child. When the child accepts it,
  `handle_published_reply` calls `release_migrating`, which unpublishes it from r1.
  r1 still keeps it, and isn't delaying reads because it didn't start. While r0
  refuses reads, every lookup goes to r1 and fails.
- **Removing.** r0 keeps the path again, but isn't given it while r1 still refers it
  (`still_owned` in `finish_reclaim_wave`), so r0's delay ends with nothing there.
  When r1 restarts and refuses reads, every lookup goes to r0 and fails until the
  client has asked again.

So the client should do what **Found** says, and give a path to every server that
keeps it. Then one delay is enough for each restart, and `still_owned` goes away, and
with it the cause of rv-client-54. A path's servers can then span two clusters while
the restart lasts, which takes more requests. The property needs no exceptions, and
the hammer's `reached` no longer has to give up when members disagree, which is why it
missed this.

## Making the client a state machine

### Where it stands

`WriteMgr` is one task that handles one event at a time, which is most of the way.
In its 3,370 lines:

- 22 places read the clock
- 2 send to a connection (`launch_wave` and `send_fire_and_forget`)
- 1 starts a connection task (`spawn_member_con`)
- hash maps are iterated in about 50 places, and in some the order reaches the
  wire, for example `by_target.drain()` before `launch_wave`

The harder half is `Connection`. It looks like plumbing, but it decides things that
the manager never hears about:

| State in `Connection` | What it decides |
|---|---|
| `pending_clear`, `pending_unpublish` | what this server has still to be told |
| `degraded`, and `ttl_expired` from the hello | whether to republish everything |
| `refused` | what to report |
| `active`, `heartbeat`, `disconnect`, `retry_attempts`, `retry_at` | when to connect, and when to give up |
| `lagged` | which batches are dropped |

Three open bugs are in those decisions (rv-client-07, rv-client-08 and
rv-server-06), so a split that leaves them in the task would miss them.

### The interface

```rust
enum Input {
    Default(Arc<Referral>),
    Command(Command),
    Connected { con: ConId, ttl: u64, ttl_expired: bool },
    Replies { con: ConId, op: WaveId, replies: GPooled<Vec<FromWrite>> },
    Lost { con: ConId, reason: PublishError },
    Tick,
}

enum Output {
    Open { con: ConId, addr: SocketAddr, auth: Auth },
    Close { con: ConId },
    Send { con: ConId, op: WaveId, batch: Arc<GPooled<Vec<(u64, ToWrite)>>> },
    Republish { con: ConId, op: WaveId, published: MemberPublishedHandle },
    Finish { req: ReqId, result: Result<GPooled<Vec<FromWrite>>> },
    Report(GPooled<Vec<WriteEvent>>),
}

impl Core {
    fn step(&mut self, now: Instant, input: Input, out: &mut Vec<Output>);
    fn next_wakeup(&self) -> Option<Instant>;
}
```

The driver owns everything else: sockets, the hello, auth and secrets, timeouts,
the timer grid, and the callers' reply channels. It makes no decisions. If it can't
do something it says `Lost`.

### Details that decide whether this works

- **Order.** `AHashMap` seeds itself at random, so the same inputs give a different
  order of sends in each run. Wherever the order reaches an `Output`, iterate
  something ordered. Then a seed replays exactly, and the real program can only do
  what was checked.
- **Randomness.** The 1 to 12 s retry delay comes from a generator that the core
  owns and the driver seeds.
- **The shared maps.** Connections read `Published` directly when they republish,
  so that 400,000 paths aren't copied. Keep that. `Republish` hands over the same
  handle, and in memory the moment it is read is a step of its own, because the
  manager can change the map before then.
- **Full queues.** The core counts what each connection has outstanding and decides
  when one has fallen behind, so that `Send` can't fail and `lagged` goes away. The
  limit is a parameter: rv-client-33 took more than 100 paths to show, and a small
  tree has to be able to reach it.
- **Comparing states.** The checker has to see that two states are the same. The
  `atomic_id!` ids, `next_seq`, `next_hop_gen` and `next_wire_op` only grow, and
  times are absolute, so no two would ever be equal. For the checker, hash ids and
  sequence numbers by rank, and times relative to now.
- **Copying states.** The checker clones them, and a clone must not share a
  `Published` map with the original. That takes a `fork` for tests, not `Clone`.

## The simulated world

One type holds the core, the servers, the messages on their way and the clock, and
has a list of steps that are possible now:

- deliver the next message to or from a server, in order for each connection
- a connection is made, refused, or lost, with or without what was on its way
- a server stops, starts with the current config, or reloads it
- the publisher is killed, and a new one starts at the same address
- the config changes, using the hammer's `Layout::changed`
- the caller publishes, unpublishes or clears
- time moves to the next timer

**A server** is its config, its publishers with their deadlines, and what each has
published. The rule in `check_referral` moves to a function of the parent, the
children and the path that the real `Store` and the simulated server both call, so
there is one copy. The simulated server then also has rv-server-05 until that is
fixed.

The rest is a model and could be wrong: when a publisher expires, what
`ttl_expired` says, and what a new hello clears. A `proptest` test runs the same
random requests against it and a real `Server`, and requires the same replies.

## Phases

Each phase is its own commit or more, and leaves everything passing that passed
before. After each: the full suite, hammer plans 0 to 2559 and 512 new ones, and
the speed and memory check below.

1. **Time and outputs.** `now` comes in, `Output`s come out, and iteration that
   reaches them is ordered. `Connection` stays as it is. No change in behaviour.
2. **Connection decisions.** Move the table above into the core. Keep the three
   bugs, so that this too changes nothing, then fix them one commit each with the
   tests they already have.
3. **The simulator.** The simulated servers, the test against a real one, and the
   hammer's plans running in memory with the properties above in place of
   `certain`. Done when a failing seed replays exactly, and when the old bugs that
   we put back are found.
4. **Every order.** Stateright over the same world. Start with one writer, one
   path, a root of two and a child of one, one config change and one fault, and
   grow it until it no longer finishes.

The hammer on real sockets stays, because nothing else here covers the driver and
the real server. The long run before a release is that hammer, with hung servers
turned on, which needs rv-client-09 fixed first. It uses no logins, so those stay
untested by all of this.

**Speed and memory to hold,** release build, measured 2026-12-26 with the fixes for
rv-client-54 and rv-client-55:

| | |
|---|---|
| one publish with 400,000 paths already published | 0.06 to 0.08 ms |
| 400,000 paths, 10,000 at a time | 0.8 to 0.9 s, 265 to 269 MB afterwards |
| 200 children with 2,000 paths each, one publish | 0.08 to 0.12 ms |

### Why Stateright

[Stateright](https://docs.rs/stateright/0.31.0/stateright/trait.Model.html) checks
Rust code directly, so it would run our `Core` and not a description of it. Its
`Model` trait asks for the initial states, the actions possible in a state, and the
next state, and wants states that are `Hash + Clone + PartialEq + Send + Sync`,
which the simulator can give. The same model can be walked at random from a seed
(`spawn_simulation`) or completely (`spawn_bfs`, which finds the shortest failure
when it runs on one thread). It would be a dev-dependency only.

Its documentation calls "eventually" properties experimental, and none of ours is
one. The main risk is that even small trees have too many states. We won't know
until phase 4, and phases 1 to 3 are worth having without it.

## Lean

Checking every order for small trees says nothing about large ones. A proof would
cover any number of servers, paths and restarts. What it would not cover is our
Rust: [Aeneas](https://github.com/AeneasVerif/aeneas), the main way to bring Rust
into Lean, doesn't support interior mutability or concurrency. We would be proving
a model that we wrote by hand, and it would have to be kept in step with the code.

It is worth reconsidering when all of these are true:

- phase 4 is clean, and has been through at least one real change to the client
- the properties haven't changed for a while
- there is a question that small trees can't answer

The model would then be small: for one path, who keeps it, who lists it, what the
client believes, and what is on its way. **Found** and **Gone** are the theorems.
[Veil](https://github.com/verse-lab/veil) is the framework to look at first. It is
made for protocols like this, and can look for counterexamples before anyone tries
to prove anything. It doesn't do "eventually" yet either.

## What none of this covers

- **Readers.** `read_client.rs` and `Router` had bugs of their own (rv-client-10,
  22 and 26). They could run against the same simulated servers later.
- **`Publisher` and `Subscriber`,** and the server's shards.
- **Speed and memory,** which need measuring.
- **A property we didn't think of.** The first fix for rv-client-54 found every
  path and was still wrong. **Quiet** is on the list because the suite caught it.
