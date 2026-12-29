# Checking the resolver write client

**Status:** phases 1 to 4 are built (88c08d10 to 38e1412a) and were reviewed on
2026-12-27; [what they found](#what-phases-3-and-4-found) is below. The functions that
each decided which servers hold a path were then replaced by
[one walk](#after-the-single-walk). Lean isn't started. Where the text describes the
code before phase 1, it refers to 59dd8792.

## Why

The write client decides which resolvers a publisher's paths are sent to while
clusters are split, merged, grown, shrunk and restarted. When it is wrong, paths
disappear and nobody is told. Since 23 December, reviewing one set of fixes after
another has found over fifty problems (rv-client-14 to rv-client-65), and about half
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
  config, ask each one that is up, follow every referral (visiting each server at
  most once so rolling-restart cycles terminate), and collect the servers that keep
  the path. This uses what the servers say now, not what the client remembers.
- A state is **settled** when nothing is left to happen but time passing:
  - no request, reply or event is on its way, and no connection is being made
  - every retry that is scheduled is for servers that are down
  - no server has changed its config by `Server::reload` since it last answered
    this client, unless the referrals it gave have expired since
- A path is **cut off** while every server of some cluster on the way to it is down.
  Then nobody can say where it belongs, and the client leaves it where it was.

The last condition for settled is there because a reload can change a server's
parent, or the members of a child, without dropping a connection. The client can't
know until it asks again: when the referral expires, or when all of the cluster it
was sent to is down (rv-client-48). A referral with no ttl never expires, so while
that cluster is up the client is never told. Measured: 15 s after the root was
reloaded to name another cluster for `/a`, the path was still only on the old one,
and the root led to nothing. That is how such a config behaves and not something to
check, so the simulator gives every referral a ttl. Adding or removing a child takes
a restart, which the client does see.

### The properties

| Name | In every settled state |
|---|---|
| **Found** | Every keeper of a path the client publishes lists it, with the right kind (value or default) and flags, unless it would refuse it. |
| **Gone** | No server lists a path the client doesn't publish, unless the client has stopped sending that server heartbeats, so that it expires. |
| **Told** | For a published path, `NotPublished` was in the last report exactly when no server the client can reach lists it. If both a value and a default are published there, it is in the report when either is missing. Any other error in it is about a server the referrals lead to, up or down, unless the path is cut off. For a path no longer published, no error remains reported. |
| **Kept** | While a path is cut off, the servers behind the cluster that is down go on listing it if they did before, unless the client sent the unpublish before it was told of the outage. |
| **Quiet** | The client only holds on to servers in its config, servers that list or should list one of its paths, servers that referred a prefix under which it still publishes in another cluster (a down one only if no up server referred the same prefix), and, for at most one ttl, servers that a publish may have reached and that haven't confirmed the unpublish. |
| **Clean** | `waves`, `member_ops`, `in_flight_keys`, `send_reqs` and `clear_reqs` are empty. |

Two more hold in every state, settled or not:

- **Answered:** each `send` and `clear` is answered exactly once, and a publish isn't
  answered with an error if every keeper has accepted its paths.
- **Settles:** if nothing else fails, the client reaches a settled state within a
  fixed number of steps, some of which move time to the next timer.

**Settles** is the only one about the future. It can still be checked in one state
at a time: from there, stop all faults, run a fixed fair order of steps, and
require a settled state within the limit. That matters because model checkers are
weakest on "eventually", and because "nobody asks again" (rv-client-54) then shows
up as a settled state where **Found** is false. The run has to stop at the first
settled state. If it went on until the referrals expired, the paths would come back
and rv-client-54 would pass.

Three things that are right, and that a stricter wording would call wrong. Each was
run on 0338fb8b:

- **The root goes down and the child stays up.** The child still lists the path, and
  the publisher is told nothing. There are no keepers then, so neither **Gone** nor
  **Told** can be about keepers.
- **A member is taken out of a referral and goes on running.** It keeps the paths it
  had until it goes down (`apply_shrink_accept`), for subscribers that still ask it.
  An extra copy is harmless as long as the client remembers it, and **Gone** checks
  that when the path is unpublished.
- **A path is unpublished while its server is down.** The client goes on trying that
  server, though it lists nothing if it crashed, because it can't tell a crash from a
  lost connection.

### What each would have caught

| Property | Bugs it describes |
|---|---|
| Found | rv-client-15 to 17, 27 to 30, 36, 38 to 40, 42, 44 to 50, 52 to 54, 56, 57, 59, 60, 63 to 65, rv-server-06 |
| Gone | rv-client-07, 08, 14, 32, 33, 41 |
| Told | rv-client-24, 43 |
| Quiet | rv-client-51, and the first fix for 54, which undid it |
| Answered | rv-client-23 |
| Settles | rv-client-61 |
| none | a missing timeout on a socket (09), a delay that ends by itself (31), speed and memory (25, 34, 35, 55, 58), code and test structure (18 to 21, 37, 62), readers (10, 22, 26) |

This is a judgment from the CRs. What 26 of them did when they were put back is under
[What phases 3 and 4 found](#what-phases-3-and-4-found).

### A cluster whose members disagree

**Found** says every keeper. That matters when a cluster is restarted one server at a
time to add or remove a child, because until the last one has restarted, some of its
servers keep the child's paths and others refer them.

`--delay-reads` is meant to cover restarts: a server refuses reads for one writer ttl
after it starts, so that publishers have republished before anyone asks. That is
enough only if the client gives a path to every server that keeps it. Measured with a
root of r0 and r1, a ttl of 4 s and `--delay-reads`:

| | child added | child removed |
|---|---|---|
| both restarted together | nothing hidden | nothing hidden |
| r0, then r1 | nothing hidden | nothing hidden |
| r0, then r1, on 0338fb8b | r1 hides the paths until it restarts (rv-client-56) | r0 hides them from the end of its delay until after r1 restarts (rv-client-57) |
| r0, then r1, on 811bce7b | paths lost when r1 restarts | nothing hidden |

Nothing is hidden with a root of three either. While the servers disagree, a path's
group holds servers of both clusters, and the referral isn't in the router, only in
`MemberCon::referred`. That is a state the client didn't have before, and five of the
eight problems found since (rv-client-58, 59 and 62 to 64) are about it. The simulator
should start plans in it, and not only pass through it.

## Making the client a state machine

### Where it stood before phase 1

`WriteMgr` is one task that handles one event at a time, which is most of the way.
In its 4,003 lines:

- 25 places read the clock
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
| `refused` | what to report, and what to ask about again |
| `active`, `heartbeat`, `disconnect`, `retry_attempts`, `retry_at` | when to connect, and when to give up |
| `lagged` | which batches are dropped |

Three bugs were in those decisions (rv-client-07, rv-client-08 and rv-server-06, now
fixed), so a split that left them in the task would have missed them.

### The interface

```rust
enum Input {
    Default(Arc<Referral>),
    Send { req: ReqId, batch: GPooled<Vec<ToWrite>> },
    Clear { req: ReqId },
    Connected { con: ConId, ttl: u64, ttl_expired: bool },
    Replies { con: ConId, op: WaveId, replies: GPooled<Vec<FromWrite>> },
    RepublishReplies {
        con: ConId,
        op: WaveId,
        prefix_replies: GPooled<Vec<FromWrite>>,
        replies: GPooled<Vec<(PubKey, u64, FromWrite)>>,
        complete: bool,
    },
    Lost { con: ConId, reason: PublishError },
    Tick,
}

enum Output {
    Open { con: ConId, addr: SocketAddr, auth: Auth },
    Close { con: ConId },
    Send { con: ConId, op: WaveId, batch: Arc<GPooled<Vec<(u64, ToWrite)>>> },
    Republish {
        con: ConId,
        op: WaveId,
        prefix: GPooled<Vec<ToWrite>>,
        published: MemberPublishedHandle,
    },
    FinishSend { req: ReqId, result: Result<GPooled<Vec<FromWrite>>> },
    FinishClear { req: ReqId, result: Result<()> },
    Report(GPooled<Vec<WriteEvent>>),
}

impl Core {
    fn step(&mut self, now: Instant, input: Input, out: &mut Vec<Output>);
    fn next_wakeup(&self) -> Option<Instant>;
}
```

The driver owns everything else: sockets, the hello, auth and secrets, timeouts,
the timer grid, and the callers' `oneshot::Sender` reply channels (keyed by `ReqId`,
so `Core` holds no channels and can `fork`). It makes no decisions: even for
republish retries, it returns the raw `prefix_replies` and lets `Core` decide what
settled. If it can't do something it says `Lost`, which fails everything outstanding
on that connection. Each `Output::Open` mints a fresh `ConId` (including reconnects
after an idle `LINGER` `Output::Close`), so stale events from a closed socket are
discarded by `ConId`, and the driver's connection task needs no timers but its
timeouts, and no retry state.

The core sends only after `Connected`. Today a batch waits in the connection's queue
while it connects, so the core has to hold what callers are waiting for until then.

`replies` in `RepublishReplies` has only the answers that aren't `Published`. When
`complete` is set, the rest were accepted. `Connection` passes on only what changed
today, and handing over every answer would copy 400,000 keys for each server that
republishes, for one task to go through.

### Details that decide whether this works

- **Order.** `AHashMap` seeds itself at random, so the same inputs give a different
  order of sends in each run. Wherever the order reaches an `Output`, iterate
  something ordered. Then a seed replays exactly, and the real program can only do
  what was checked. The large maps can stay as they are, but it isn't only the
  scratch maps (`by_target`, `by_member`, `resend_pubs`) that matter:
  - `on_member_up` walks `desired`, and that is the order of the unpublishes it
    sends. It should walk `migrating`, which is small, and sort.
  - `ensure_member` walks `groups`, and that is the order a republish goes in.
  - `probe_reclaim_prefixes` walks `groups`, and `handle_clear_cmd` walks `groups`,
    `members` and `last_reported`.
- **Randomness.** The 1 to 12 s retry delay comes from a generator that the core
  owns and the driver seeds. For the exhaustive check, pin it so that delays don't
  multiply states, and run it twice, with the shortest and the longest. Its order
  against the 2 to 60 s group retries depends on it, so one value would leave out
  orders that happen. What lies between the two is left to the seeded runs.
- **The shared maps.** Connections read `Published` directly when they republish,
  so that 400,000 paths aren't copied. Keep that. `Republish` carries any pending
  `Clear` / `Unpublish` retries in `prefix` alongside the same handle, flushed
  together; in memory the moment the handle is read is a step of its own, because
  the manager can change the map before then. If the socket drops mid-republish, the
  driver sends `RepublishReplies { complete: false, .. }` with whatever replies
  arrived before `Lost`, as `republish` reports them today.
- **Full queues.** The core counts what each connection has outstanding and decides
  when one has fallen behind, so that `Send` can't fail and `lagged` goes away. The
  limit is a parameter: rv-client-33 took more than 100 paths to show, and a small
  tree has to be able to reach it.
- **Comparing states.** The checker has to see that two states are the same. The
  `atomic_id!` ids, `next_seq`, `next_hop_gen` and `next_wire_op` only grow, and times
  are absolute, so no two would ever be equal. For the checker, normalize ids and
  sequence numbers by rank and times relative to now in both `PartialEq` and `Hash` (and
  test that equal states always hash equal). Compare `published` as a sequence: `==` on
  an `IndexMap` ignores order, but a republish goes in that order, so two states that
  act differently would be taken for one. For the same reason nothing may be sent in an
  order that comes from hashing an id. In BFS mode, keep `dt = 0` on message, fault and
  command steps, advancing `now` only on an explicit timer step to the earliest wakeup
  (`core.next_wakeup()` or server expiry) so timestamps don't blow up the state space.
- **Copying states.** The checker clones them, and a clone must not share a
  `Published` map with the original. That takes a `fork` for tests, not `Clone`.

## The simulated world

One type holds the core, the servers, the messages on their way and the clock, and
has a list of steps that are possible now:

- deliver the next message to or from a server, in order for each connection
- a connection is made, refused, or lost, with or without what was on its way
- a server stops, starts with the current config, or reloads it
- a server denies a path that it allowed, or allows one that it denied
- the publisher is killed, and a new one starts at the same address
- the config changes, using the hammer's `Layout::changed`
- the caller publishes, unpublishes or clears
- time moves to the next timer

**A server** is its config (including an optional set of denied paths, checked after
`check_referral` as in `shard_store.rs`, so that rv-client-49 is covered), its
publishers with their deadlines, and what each has published. It drops a path when it
refuses to publish it again. The rule in
`check_referral` moves to a function of the parent, the children and the path that
the real `Store` and the simulated server both call, so there is one copy. The
simulated server then also has rv-server-05 until that is fixed.

The rest is a model and could be wrong: when a publisher expires, what `ttl_expired`
says, what a new hello clears, and how permissions interact with referrals. A
`proptest` test makes the same random requests (every kind of `ToWrite`) of it and of
a real `Server`, with some paths denied and some referred, and with reconnects and
`Server::reload` in between, and requires the same replies.

## Phases

Each phase is its own commit or more, and leaves everything passing that passed
before. After each: the full suite, hammer plans 0 to 2559 and 512 new ones, and
the speed and memory check below.

1. **Time and outputs.** `now` comes in, `Output`s come out, and iteration that
   reaches them is ordered. `Connection` stays as it is. No change in behaviour.
2. **Connection decisions.** Move the table above into the core, which gives the
   interface above. Keep the three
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
rv-client-54 and rv-client-55. Compare with the old version on the same day: on
2026-12-27 both ae14609e and 38e1412a took 1.2 to 1.6 s and 219 to 238 MB for the
second line, and 0.10 to 0.25 ms for the third.

| | |
|---|---|
| one publish with 400,000 paths already published | 0.06 to 0.08 ms |
| 400,000 paths, 10,000 at a time | 0.8 to 0.9 s, 265 to 269 MB afterwards |
| 200 children with 2,000 paths each, one publish | 0.08 to 0.12 ms |

### What phases 3 and 4 found

Checked on 2026-12-27, on 38e1412a.

**The simulator works.** A seed replays exactly. It runs about 1,300 seeds a second
on this 16 thread machine, each a random plan and a start in disagreement, so what the
hammer did in a night takes minutes. It found real failures that 512 new plans on real
sockets didn't: 12 of seeds 0 to 23999, and 106 of 320,000 runs before plans could
swap one member of a cluster. Its default range was 0 to 127, where nothing fails. It
is now 0 to 23999, which took 18 s.

| Property | Failures in 320,000 runs | |
|---|---|---|
| Found | 53 | rv-client-66, rv-client-70 |
| Quiet | 32 | rv-client-69 |
| Told | 11 | rv-client-69 |
| Settles | 9 | rv-client-67 |
| Gone | 1 | rv-client-70 |

**Old bugs put back.** 26 of them, one at a time, by turning off the code that fixed
them:

| | caught |
|---|---|
| seeds 0 to 127 | 9 |
| seeds 0 to 6999 | 20 |
| the exhaustive scenarios | 11 |
| neither, nor any other test | 2 (rv-client-71) |

So the random plans are the stronger check today, and passing the exhaustive ones says
little about clusters below the root (rv-client-72).

**What the simulator can't see:** anything that depends on the driver and `Core`
running at the same time. The driver reads the list to republish while `Core` changes
it, and paths are lost (rv-client-68). The simulator reads it in one step. An `Output`
that holds a shared map is outside the model, so since c09b0534 `Output::Republish`
holds the data itself.

**Settles and long referrals.** With referrals that last an hour, some scenarios reach
the limit of 2,000 steps only because heartbeats fill the time until they expire. That
is the limit and not the client.

### After the single walk

Checked on 2026-12-27, on 0df16488. `walk_path` follows each server's own last answer
from the default set, and every decision about who holds a path uses the result
(rv-client-70).

**It is much better.** The default range passes. Of 525,000 plans outside it, 12 fail,
and two of those lose a path:

| Property | Plans | |
|---|---|---|
| Found | 2 | rv-client-74 |
| Quiet | 8 | rv-client-77 |
| Answered | 1 | rv-client-77 |
| Told | 1 | rv-client-77 |

So the default range is enough to check a change while working on it, and not enough
to call one finished: the first lost path is seed 419972. A million plans take
between five and ten minutes in a release build.

**The code's parts, turned off.** 47 pieces of the new code, one at a time:

| noticed by | pieces |
|---|---|
| seeds 0 to 2499 | 13 |
| seeds 2500 to 23999 | 6 more |
| only the unit tests | 9 more |
| none of these | 19 (rv-client-78) |

Two of the 19 leave a path where it was while a cluster on the way to it is down. That
is what [cut off](#words) asks for, and no property checks it.

**Speed.** Two things take much longer than they have to with many paths:

| release build | 0df16488 | with the fixes tried |
|---|---|---|
| two batches of 40,000 paths, half under a child | 9.0 s | 0.2 to 0.4 s (rv-client-75) |
| 100 children with 40,000 paths restart, then a publish in each | 3.0 s | 0.09 s (rv-client-76) |

`bench_write_client_two_clusters` and `bench_write_client_children_restart` measure
them. 5db843b3 took 0.03 s for the second. The numbers under [Phases](#phases) haven't
changed.

### After rv-client-74 to rv-client-79

Checked on 2026-12-27, on e7c1c765. All six are fixed. No path is lost in 660,000 new
plans, seeds 625000 to 1284999. **Kept** is new, and says what [cut off](#words) asks
for. What still fails:

| Property | Plans | |
|---|---|---|
| Answered | 4 | rv-client-80, new in e7c1c765 |
| Kept | 11 | rv-client-81 |
| Told | 1 | rv-client-81 |

All 4 of the first row pass with the fix described in rv-client-80, and nothing new
fails with it. Kept failed 13 more until it allowed for an unpublish that was sent
before the client could know of the outage.

**The code's parts, turned off.** Of 33 pieces, 12 of them from the 19 that nothing
noticed before, 13 can still be turned off without seeds 0 to 83999 or a unit test
noticing (rv-client-82).

**Speed.** On a busy machine, two batches of 40,000 paths took 1.0 s, and a publish in
each of 100 children after they restart took 0.09 s.

### After rv-client-80 to rv-client-86

Checked on 2026-12-28. rv-client-80 to rv-client-83 are fixed in ba1e2100, where one of
200,000 new plans fails, seed 1800218. It is older than that commit, and is
rv-client-87. All three long exhaustive scenarios finish and pass, in three to eight
minutes each.

`sim_hammer_changing_permissions` found one of 160,000 plans, seed 600565, in which an
old copy stayed on a server that took a path back after it had refused it. That was
rv-client-84. With it fixed, 200,000 more plans pass, half of them with changing
permissions, and so do the long scenarios and 256 new plans on real sockets.

**The code's parts, turned off.** All 11 that are left of the 13 in rv-client-82 now fail
a unit test. Of 14 newer ones, eight were noticed by nothing (rv-client-88). They now have
unit tests, except two that weren't needed and are gone.

**Speed.** Telling the caller about each accepted path looked at every path of the
request that had failed, so a batch with half of its paths under a cluster that is down
took 17 s for 160,000 paths. It now takes 0.4 s, as it did in e384fbdc.
`bench_write_client_half_is_down` measures it.

### After rv-client-94

Checked on 2026-12-29, on de9ba542. A server that hasn't answered yet used to be given a
path that the other servers of its cluster refer elsewhere. Now it is only connected to
(`Core::open_unconfirmed_members`), and gets the path if it turns out not to refer it, or
if the referrals lead nowhere. In the same way, a cluster counts as [cut off](#words) when
none of its servers is up and one that is down had referred the path, even if another
hasn't answered yet.

200,000 new plans pass, half of them with changing permissions, and so do 256 on real
sockets and the long scenarios. Each part of the change, turned off, fails a unit test.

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
