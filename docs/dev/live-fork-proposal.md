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
| Destroy a branch that wrote 200 MiB and left a process running | Its processes are gone and the host gets the 200 MiB back |
| Destroy `main` while two branches run | The branches keep running with their own state |
| Destroy the last branch | Refused. `runsc delete` on the sandbox removes it, and no host process or memory is left. |
| `runsc checkpoint` on a sandbox with a branch, then restore | Only `main` comes back. No error. |
| `runsc timetravel <id> checkpoint <branch>`, then restore the image as a new sandbox | The new sandbox holds the branch's state. The branch stops; `main` keeps running. |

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
6. In TimeTravelContainer: `port-forward` for a sandbox with no root container
   ([NVlabs/TimeTravelContainer#6](https://github.com/NVlabs/TimeTravelContainer/issues/6)).
   Until then a forkable actor has one container, run as the sandbox's root.

All of it sits behind a preview gate and is off unless a template asks for it.

## Open questions

- **Suspend.** `runsc checkpoint` on a sandbox with branches saves `main` and
  drops the branches without an error. `runsc timetravel <id> checkpoint
  <branch>` saves one branch as an ordinary image, and that image restores as
  its own sandbox with the branch's state. The branch stops once it is saved.
  So a suspend has to save or discard each branch first, and a saved branch
  comes back as its own actor, without the shared memory. What an actor does
  with its branches on suspend, and how long a branch may live, are still to
  decide.
- **Memory limit.** Branches share the actor's limit. A parent with a lot of
  state and many writing branches can reach it. We have not looked at how the
  Sentry reports or enforces this per branch.
- **Crashes.** A Sentry crash takes every branch. The actor's status needs to
  say so.
- **Cleaning up.** Branches are not host processes. They live in the one
  Sentry, so deleting the sandbox removes all of them. Nothing in the runtime
  removes a branch that is idle or forgotten. Substrate has to: a lifetime
  per branch, and `DeleteActor` deleting the sandbox.
- **How many.** The [threat model](../security/threat-model.md) lists a
  fork-bomb equivalent (T-33) and limits the child actors of an actor. Branches
  need a limit per actor too.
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
- **Snapshot compatibility.** We expect snapshots from upstream `runsc` and
  from TimeTravelContainer not to restore under each other. `sandboxRuntime`
  already keeps a restore on a compatible worker.

## Steps

1. This document.
2. A `SandboxConfig` version can declare a forkable runtime. `ateworker-gvisor`
   launches forkable actors on `--network=ttc` behind a preview gate. The
   existing e2e tests pass in that mode.
3. The worker forks, and runs and stops processes in a branch.
4. The API and the router expose branches.
5. Suspend with branches.
