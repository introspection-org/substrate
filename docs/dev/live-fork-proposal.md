# Proposal: fork a running actor into branches

Status: proposal. Nothing here is implemented. The measurements and probes
below ran on 2026-11-28 in one four-core VM without KVM.

## Why

Agents branch. A coding agent tries three fixes from the same checkout. An
evaluation fans one warmed-up session out to many trials. A planner runs a
risky tool call on a copy before it commits to it.

Substrate can already do this with snapshots: suspend the actor, `CreateTag`,
then `CreateActor` with `source_tag` once per branch, and resume the parent.
That works, and it has three costs that grow with the actor's state:

- The parent is down for a whole checkpoint and restore.
- Each branch holds a full copy of the parent's memory.
- Each branch takes a worker.

[TimeTravelContainer](https://github.com/NVlabs/TimeTravelContainer) is a
modified gVisor that forks a running sandbox in memory. The branches live in
the same Sentry and share pages copy-on-write. This proposal uses it to add
branches inside one actor.

## What we measured

One container holds N MiB of random data in tmpfs. Four branches are made from
it. Times are medians.

At the runtime alone, with `runsc` driven the way `ateworker-gvisor` drives it:

| State | Fork: first answer | Snapshot: first answer | Fork: parent paused | Snapshot: parent paused | Fork: memory per branch | Snapshot: memory per branch |
| --- | --- | --- | --- | --- | --- | --- |
| 0 MiB | 0.04 s | 0.04 s | 0.02 s | 0.02 s | 1 MiB | 9 MiB |
| 64 MiB | 0.04 s | 0.07 s | 0.03 s | 0.04 s | 2 MiB | 74 MiB |
| 256 MiB | 0.04 s | 0.10 s | 0.02 s | 0.12 s | 0 MiB | 261 MiB |
| 1024 MiB | 0.05 s | 0.23 s | 0.03 s | 0.43 s | 0 MiB | 1043 MiB |

Snapshot numbers are upstream gVisor 20261102.0. Fork numbers are
TimeTravelContainer `daily-20261125-02eca43eb1`. A branch pays for memory as it
writes: a branch that rewrote its 256 MiB cost the host 253 MiB.

Through Substrate on kind, with `CreateTag` and `source_tag`:

| State | Branch's first answer | `CreateTag` | Parent down |
| --- | --- | --- | --- |
| 0 MiB | 0.20 s | 0.02 s | 0.36 s |
| 64 MiB | 0.37 s | 0.17 s | 1.21 s |
| 256 MiB | 0.79 s | 0.60 s | 2.31 s |

With the sandbox demo's pool, a parent's fourth branch was refused with
`no free workers available`.

The fork is flat where the snapshot path grows. The gain is mostly memory and
the parent's pause. Latency improves too, but most of the snapshot path's
latency through Substrate is not gVisor.

## What a branch is

A branch is a copy of an actor's running state inside that actor's own
sandbox. It is not a new actor.

- It runs in the parent's Sentry, on the parent's worker, under the parent's
  memory limit.
- It has the parent's identity, atespace and egress policy.
- It has its own processes, memory and file system from the moment of the
  fork. A write in one branch is not seen by another.
- It is reached through the router by actor and branch name.

A caller that needs a branch to be its own actor, with its own identity and
worker, tags it and creates an actor from the tag, as today.

## How this fits Substrate's design

- **The actor stays the unit of isolation.** [Security](../security/security.md)
  lists multi-tenancy inside an actor as out of scope: "There is no meaningful
  security boundary inside an actor." Branches share a Sentry and have no
  boundary between them, so they belong inside one actor and nowhere else.
  Two actors never share a sandbox.
- **Density.** Substrate multiplexes many actors onto few workers. Snapshot
  branches work against that: N branches take N workers and N copies of
  memory. Branches in one sandbox take one worker and share every page they
  do not write.
- **Activation latency.** The north star is 100 ms at the 95th percentile. A
  fork answers in about 40 ms at any state size we tried.
- **Kubernetes stays off the hot path.** A fork is a call to the worker that
  already runs the actor. It creates no pod and schedules nothing.
- **The runtime is already pluggable.** A `SandboxConfig` version names the
  gVisor release by URL and hash. TimeTravelContainer runs as that release
  today: the golden snapshot, suspend and resume passed on kind with it in
  place of upstream `runsc`.
- **One lifecycle for both sandbox classes.** MicroVM has no in-memory fork.
  The snapshot path stays the way to branch there, and the way to branch
  across workers on either class.

## What has to change

Verified by running `runsc` from TimeTravelContainer against sandboxes built
like `ateworker-gvisor` builds them:

| Step | Result |
| --- | --- |
| Checkpoint and restore with Substrate's flags | Works unchanged |
| Golden snapshot, suspend, resume through Substrate on kind | Works. The upstream `gvisor-bin/` helpers must not sit beside it. |
| Fork an actor as launched today | Refused: the bundle has not opted in |
| Fork with `dev.timetravelcontainer.live-fork-eligible`, `--directfs=false --overlay2=all:memory`, and stdio on the Sentry's console | Works on `--network=none`, about 25 ms |
| Fork on the actor's veth (`--network=sandbox`) | Refused: a fork is allowed only on `--network=none` and `--network=ttc` |
| `--network=ttc --ttc-network-nat` inside a namespace wired like an actor's, one `runsc port-forward -branch` listener per branch | A peer on the veth reaches the parent and the branch on separate ports. Both dial out through the veth. |
| The same with `-no-root-container` | The fork and egress work. `port-forward` refuses the container because it looks for the kernel's init process. |
| The same with a root container that only sleeps and the workload as a subcontainer, each naming its own console | Works: the parent and the branch answer on their ports and both dial out |
| Destroy a branch that wrote 200 MiB and left a process running | Its processes are gone and the host gets the 200 MiB back |
| Destroy `main` while two branches run | The branches keep running with their own state |
| Destroy the last branch | Refused. `runsc delete` on the sandbox removes it, and no host process or memory is left. |
| Three branches write 150 MiB each of tmpfs under a 512 MiB cgroup limit | The host kills the Sentry at the limit. `main` and every branch are lost. |
| A process in one branch allocates without bound under the same limit | The host kills that process. `main` and the branch keep running. Its memory stays charged to the cgroup. |
| Restore upstream `runsc`'s image under TimeTravelContainer, and the reverse | Both refuse with an error that names the mismatch. Each restores its own. |
| `runsc checkpoint` on a sandbox with a branch, then restore | Only `main` comes back. No error. |
| `runsc timetravel <id> checkpoint <branch>`, then restore the image as a new sandbox | The new sandbox holds the branch's state. The branch stops; `main` keeps running. |

The forkable network costs some speed. A peer on the veth and the guest each
download 256 MiB; the peer also makes 300 small requests:

| Path | Into the guest | Small request, p50 / p99 | Out of the guest |
| --- | --- | --- | --- |
| Upstream gVisor, `--network=sandbox` on the veth | 2.3 to 2.7 GB/s | 3.4 ms / 6 ms | 0.9 to 1.3 GB/s |
| `--network=ttc --ttc-network-nat` with `port-forward` | 1.4 to 1.7 GB/s | 3.9 ms / 8 ms | 0.5 to 1.0 GB/s |

That is about 40% less throughput inbound and half a millisecond more per
request. The outbound numbers vary too much between runs to say more than
that it is slower.

We then patched the worker of an older Substrate revision (`ed6d2a1`, about
220 lines) to launch an actor this way, and ran it on kind:

- The golden snapshot, resume, a request through the router, suspend and
  resume from the actor's own snapshot pass.
- A live actor forked with `runsc timetravel _pause fork` in 39 ms. A
  forwarder for the branch answered an HTTP request with the branch's state,
  and the parent's forwarder with the parent's.

The same patch lets a request through the router fork the actor and reach a
branch, using two headers the worker's ingress reads in place of an API call.
Three parents with four branches each, p50, beside the tag path on the same
install:

| State | Live: fork | Live: branch's first answer | Tag: branch's first answer | Tag: parent down |
| --- | --- | --- | --- | --- |
| 0 MiB | 0.07 s | 0.12 s | 0.20 s | 0.36 s |
| 64 MiB | 0.07 s | 0.12 s | 0.37 s | 1.21 s |
| 256 MiB | 0.07 s | 0.13 s | 0.79 s | 2.31 s |

Each branch read the parent's state, wrote its own, and left the parent's as
it was. The parent was never suspended. Four branches fit on the parent's
worker, where the tag path ran out of workers at the fourth.

The patch also checks two things that otherwise fail without an error. After
every boot and restore it compares the Sentry's network namespace with the
actor's and fails the launch if they differ. It refuses to checkpoint an actor
that has branches.

With the parent and two branches each dialing an unroutable address on its own
port, the worker's egress tunnel logged all three connections as it tried to
hand them to the egress gateway. A branch's outbound traffic takes the actor's
egress path. That install had no egress gateway, so the allow list was not
exercised, and DNS was not tried.

The patch showed three things the probes had not:

- A subcontainer takes its configuration from `runsc start`, so the flags go
  on `start` as well as `create` and `restore`.
- On `--network=ttc` runsc leaves the Sentry in the network namespace of the
  command that boots it. The worker has to run that command inside the actor's
  namespace, or the Sentry dials out from the worker pod and skips the actor's
  egress path.
- The worker cannot bind a port below 1024 in the actor's namespace. The
  forwarders listen on high ports and the worker's dialer maps to them.

So a forkable actor needs:

1. A `SandboxConfig` version that says its runtime can fork.
2. `ateworker-gvisor` to launch such an actor with the opt-in annotation, the
   two file system flags, `--network=ttc`, and stdio on the Sentry's console.
   This changes how container logs are collected.
3. One `port-forward` listener per branch in the actor's network namespace,
   and a router that can address a branch.
4. A worker call that runs `runsc timetravel <id> fork`, and `-branch` on
   exec, kill and wait.
5. API: create, list and delete branches of an actor.
6. A root container in the sandbox. `ateworker-gvisor` creates the sandbox
   with `-no-root-container`, and `port-forward` refuses that. A forkable
   actor's sandbox gets a root container that only sleeps, and each container
   names its own console. This goes away if TimeTravelContainer accepts a
   sandbox with no root container
   ([NVlabs/TimeTravelContainer#6](https://github.com/NVlabs/TimeTravelContainer/issues/6)).

All of it sits behind a preview gate and is off unless a template asks for it.

## Decisions so far

Taken on 2026-11-29 to let the work proceed. Each can be revisited; the reason
is given so that a later reader can tell whether it still holds.

| Question | Decision | Why |
| --- | --- | --- |
| What a branch is | Part of its actor: the actor's identity, atespace and egress policy, and no boundary between branches | It is what lets branches share one sandbox under "no meaningful security boundary inside an actor". A branch that needs its own policy or identity is made into an actor from a tag. |
| Branches at suspend | `SuspendActor` is refused while the actor has branches, of any depth. The caller discards them first. | A suspend keeps an actor's work, and a branch is not in the snapshot: its work would be lost by a call that loses nothing else. The control API looks before the suspend starts, since a checkpoint the worker refuses crashes the actor; a branch forked after it looked is ended by the worker, because a plain checkpoint would drop it without an error. Parking a branch as its own actor would let a suspend keep them. |
| How long a branch lives | Until the caller discards it, or its actor is deleted. No TTL. | Substrate gives an actor no expiry either: the caller suspends or deletes it. A branch that is forgotten costs only its own actor, which has at most 8 and one memory limit for them all, and it is in the way of the actor's next suspend, which names it. A TTL enforced by the worker, renewed by use, was built and removed for this reason. |
| Forking a branch | Allowed (`source_branch`); the new branch outlives its source | The runtime forks any branch, and destroying one leaves those forked from it running. The actor itself is the exception: the runtime keeps its other branches in memory after its main branch is destroyed, but `runsc` then calls the container stopped and reaches none of them. So every branch ends with the actor. |
| How many branches | 8 per actor at most | The threat model's fork-bomb entry (T-33). |
| Memory | A fork is refused when the actor is above half its memory limit | tmpfs written past the limit gets the Sentry killed and every branch with it. Half leaves one full copy of the parent's writes. |
| The runtime as a boundary | Opt-in behind a preview gate, on a worker pool of its own, never for an actor whose template did not ask for it | TimeTravelContainer has not had a security review for hostile tenants. This needs the maintainers' agreement before it goes further. |
| The sandbox's root container | None, as today. The runtime has to accept `port-forward` on a sandbox with no root container (NVlabs/TimeTravelContainer#6), which a build with that change does. | With that build the `-no-root-container` layout passed create, checkpoint, restore, forwarding and fork. A root container that only sleeps works on a build without it, and the `ed6d2a1` prototype used one. |
| Where the code goes | Ported to `main` behind the gate. The patch against `ed6d2a1` stays a prototype. | |
| Upstream | Raised as agent-substrate/substrate#4209 while the port is written | The runtime question is the maintainers' to answer, and is better asked early. |

The limits (8 branches, half the memory limit) are first guesses
and have not been tested against a workload.

## Open questions

- **Suspend.** `runsc checkpoint` on a sandbox with branches saves `main` and
  drops the branches without an error. `runsc timetravel <id> checkpoint
  <branch>` saves one branch as an ordinary image, and that image restores as
  its own sandbox with the branch's state. The branch stops once it is saved.
  So a suspend has to save or discard each branch first, and a saved branch
  comes back as its own actor, without the shared memory. What an actor does
  with its branches on suspend, and how long a branch may live, are still to
  decide.
- **Memory limit.** Branches share the actor's limit, and what happens at the
  limit depends on what holds the memory. A runaway process is killed alone.
  Memory in the Sentry's own file systems, such as tmpfs, gets the Sentry
  killed and every branch with it. So a fork has to be refused when the
  actor is close to its limit, and a branch's writes have to count against a
  budget. The runtime reports private and shared bytes per branch, which is
  what such a check would read. TimeTravelContainer's `--sentry-oom-kill`
  needs cgroup v2 and was not tested here.
- **Crashes.** A Sentry crash takes every branch. The actor's status needs to
  say so.
- **Cleaning up.** Branches are not host processes. They live in the one
  Sentry, so deleting the sandbox removes all of them. Nothing in the runtime
  removes a branch that is idle or forgotten. Substrate has to: a lifetime
  per branch, and `DeleteActor` deleting the sandbox.
- **Falling back.** When a fork is refused for lack of memory, or the runtime
  cannot fork, the caller can use `CreateTag` and `source_tag`. One call that
  picks for the caller would return branches in one case and actors in the
  other. We would rather not add it until someone needs it.
- **Across nodes.** TimeTravelContainer can place a branch on another host
  and page memory from the parent. It needs a file system shared by the
  nodes, and its transport is plaintext. We do not propose it. Snapshots
  already cross nodes.
- **The runtime as a boundary.** TimeTravelContainer's docs say it has not had
  the security review needed to isolate hostile tenants. Using it makes a
  modified gVisor the sandbox boundary for the actors that opt in. That needs
  the maintainers' agreement and probably a review of its changes.
- **Snapshot compatibility.** Settled: neither runtime restores the other's
  image, and both say why. A forkable `SandboxConfig` version needs its own
  `sandboxRuntime` version so a restore is never tried on the wrong one.

## Steps

1. This document.
2. Written, unit tested only: a `SandboxConfig` version declares a forkable
   runtime with `liveFork`, and `ateworker-gvisor` launches its actors on
   `--network=ttc` behind the `LiveFork` preview gate.
3. Written, unit tested only: `ForkActor` and `DiscardActorBranch`, through
   ate-api, atelet and the worker. The worker holds the limits in the table
   above and ends branches before a checkpoint.
4. Written, unit tested only: a request names a branch with
   `Ate-Target-Branch`, which the router carries to the worker.
5. Not written: an e2e test, and a CI job that gives a kind cluster a forkable
   runtime to run it on. None of steps 2 to 4 has run on a cluster.
6. Not written: `kubectl ate` commands, listing an actor's branches, saving a
   branch at suspend, collecting container logs in this mode.

The router pools tunnels by a key that now holds the branch header, which a
client sets. A client can make the router open a tunnel per name it invents;
the worker refuses a name that is no branch of the actor.
