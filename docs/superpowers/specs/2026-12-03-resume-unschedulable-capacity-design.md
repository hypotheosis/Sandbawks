# Resumes that can't be scheduled: re-park and same-pool eviction

Date: 2026-12-03

## Problem

A claimed sandbox can wait in `Resuming` forever when its resume Pod can't be
scheduled.

Observed sequence (one node fits exactly three sandbox Pods, warm pool
`minReady: 3`):

1. A pool member sits `Pending` because the node is full.
2. A claimed sandbox auto-pauses (filesystem mode): its Pod is deleted, freeing
   one slot.
3. The scheduler places the waiting pool member in that slot.
4. The client reconnects; the sandbox goes `Paused → Resuming` and its new Pod
   is `Unschedulable: Insufficient cpu`.
5. Nothing ever moves it on.

Why nothing moves it on:

- `filesystem_resuming_trigger` has a readiness deadline measured from
  `status.resumeLastAttempt`, but only `Action::CreateRestorePod` (snapshot
  mode) stamps that field. Filesystem resumes run `Action::CreatePod`, so the
  deadline is never measurable. The doc comment on `filesystem_resuming_trigger`
  says the opposite and is wrong.
- Filesystem resumes have no schedule deadline at all.
- `Resuming` has no edge for a pause request, and the idle timeout only runs in
  `Running`.
- Snapshot-mode resumes do have a schedule deadline, but they answer it by
  recreating the same Pod (which can't fit either) up to the restart budget and
  then `Failed (ResumeExhausted)`: terminal, for a sandbox that only lacked
  capacity.

Pod priority can't protect claimed sandboxes: `spec.priority` is immutable after
creation, and a claim keeps the pool member's Pod, so a low pool priority would
follow the sandbox for life and let a resume preempt an active sandbox.
Deleting `Pending` pool members to avoid step 3 was rejected because a `Pending`
Pod is what drives cluster-autoscaler scale-up.

## Goals

- A resume that can't be scheduled never hangs: it ends, within a bounded time,
  back in `Paused` with its data intact and a clear reason.
- When the sandbox's own warm pool is holding the capacity it needs, the
  controller frees one slot from that pool so the resume can proceed.
- No running or claimed sandbox is ever deleted to make room.

## Non-goals

- Changing Pod priority or PriorityClasses.
- Changing warm-pool sizing or the pool's treatment of `Pending` members.
- Evicting members of other pools or other templates (fairness across tenants).
- Changing the scheduled-but-never-ready recovery path (`ResumeExhausted`).

## Design

### A. Bounded resume scheduling (both persistence modes)

**A1. Arm the resume clock for filesystem resumes.** `Action::CreatePod`, when
it runs as a resume (pre-transition phase `Paused`), stamps
`resumeLastAttempt = now` and resets `resumeRestartCount` to 0, exactly as
`CreateRestorePod` does. Fix the wrong doc comment.

**A2. Legacy anchor.** When `resumeLastAttempt` is absent on a `Resuming`
sandbox, the resume deadlines measure from `status.lastTransitionTime` (the
instant it entered `Resuming`). Sandboxes stuck before this change therefore
recover on the first reconcile after upgrade.

> **Corrected (issue #113, 2026-12-03).** A1's `resumeLastAttempt` is the
> anchor for the schedule deadline only. The ready deadline
> (`resume_ready_deadline()`, `readyDeadlineSeconds`) now measures from the
> new `status.resumeBoundAt`, stamped on the first pass that sees the resume
> Pod bound (where `AwaitingCapacity` is cleared), so unbound time, which A3
> already bounds, never shortens the readiness budget. It falls back to
> `resumeLastAttempt`/`lastTransitionTime` (A2) only when the stamp is absent
> or malformed. `resumeBoundAt` is cleared whenever `resumeLastAttempt` is
> re-stamped, on promotion and on re-park. Applies to both persistence modes.

**A3. One Unschedulable probe for both modes.** A shared probe runs for every
`Resuming` sandbox whose resume Pod is not bound to a node:

- If the Pod's `PodScheduled=False` condition has reason `Unschedulable` and the
  Pod has waited at least the **eviction grace** (new tunable
  `SANDBAWKS_RESUME_EVICTION_GRACE_SECS`, default 10 s), set
  `AwaitingCapacity=True` and run the capacity eviction (section B).
- If the Pod is still unbound past `resume_schedule_deadline()` (existing
  tunable, default 120 s), emit the new trigger `ResumeUnschedulable`.

In snapshot mode this replaces the current "unbound past the schedule deadline
→ `RestorePodLost`" branch of `resuming_trigger`. Recreating an unbound Pod
gains nothing because placement constraints are unchanged. All other recovery
branches stay as they are.

**A4. Re-park.** New state-machine edge
`(Resuming, ResumeUnschedulable) → (Paused, Action::ReparkUnschedulable)`.
The action:

- deletes the resume Pod (waiting until the apiserver 404s it, as `delete_pod`
  already does);
- clears `podRef`, `podUid`, `envdAddress`, `assignedNode`;
- keeps PVCs, `snapshotRef` and every other piece of persisted state;
- sets condition `ResumeBlocked=True, reason=InsufficientCapacity` with the
  scheduler's message, clears `AwaitingCapacity`;
- clears `capacityEvictedMember`;
- stamps `status.resumeParkedAt = now`;
- emits a Warning event `ResumeUnschedulable` and increments a recovery metric.

The `(Paused, ResumeUnschedulable)` self-loop that re-drives a failed Pod delete
(see Error handling) emits a Warning event `ReparkCleanupRetried` instead, so
the two cases are distinguishable.

Nothing is staged in snapshot mode before the Pod is bound (`NodeAssigned`), so
re-parking loses nothing in either mode.

**A5. No resume loop.** `spec.desiredPhase` stays `Running` (the controller
doesn't write `spec`). `derive_trigger` withholds `(Paused, Running) →
ResumeRequested` while `resumeParkedAt >= lastActivityTimestamp`. `/connect`
already stamps `lastActivityTimestamp = now` before setting `desiredPhase`, so
the next connect makes a fresh attempt. This mirrors the issue #654 gate. A
successful promotion to `Running` clears `ResumeBlocked` and `resumeParkedAt`.

**A6. Client-visible message.** Where the envd proxy reports a `Paused` sandbox
as not ready, it uses "no capacity to resume this sandbox; call connect again
later" when `ResumeBlocked=True`, instead of the generic restoring message.
Status code is unchanged.

### B. Same-pool capacity eviction

**B1. Eligibility.** Runs from A3 only when the resuming sandbox has a
controller `ownerReference` to a `SandboxWarmPool`. Candidates are that pool's
**unclaimed** members (the pool's own membership: carries the pool label, no
claimed-at annotation, not being deleted) with the same `spec.templateRef` as
the resuming sandbox. Candidates whose Pod is bound to a node that satisfies the
resume Pod's `nodeSelector` are the only eligible ones: an unbound (`Pending`)
member is never deleted, because that frees no occupied capacity and would
interfere with autoscaler scale-up. Among eligible members the youngest wins (least
warm-up time lost). If there are no candidates, do nothing: the deadline in A3
still applies.

**B2. Claim-safe delete.** The member's Sandbox is deleted with a
`resourceVersion` precondition taken from the list read. A claim is a
`resourceVersion`-guarded patch, so a member claimed meanwhile makes the delete
fail with 409; the controller logs it, takes no further action this pass, and
reconsiders on the next requeue. The other ordering, a claim listed after the
delete started, is closed on the claim side: under foreground deletion the
member stays labelled and `Running` until its Pod is gone, so `claim_for`
skips every candidate with a `deletionTimestamp`.

**B3. One eviction at a time per resuming sandbox.** The guarantee is that
evictions never outnumber the resumes waiting for capacity: each resuming
sandbox has at most one eviction in flight. kube-runtime never runs two
reconciles of the same Sandbox at once, so one resume can't race itself. Two
*different* resumes in one pool may each evict a member concurrently; each
needs its own slot, so that is intended, and the pool is not serialized.
While any member of the pool carries a `deletionTimestamp`, no eviction runs.
That is the apiserver's own durable record, so it holds across a controller
crash, a failed status patch after the delete, and a lost delete response. As a
side effect it also makes a second resume wait (briefly, bounded by the A3
deadline) for capacity another resume's eviction is already freeing. Once the member is gone and the resume Pod is still `Unschedulable`,
another eviction may run (still bounded by the A3 deadline). On a successful
delete the resuming sandbox also records `status.capacityEvictedMember = <name>`
and a Normal event `CapacityEviction`; the field is informational only (the gate
never reads it), and promotion or re-park clears it.
The member is deleted with foreground propagation: its Pod's owner reference
sets `blockOwnerDeletion`, so the Sandbox object stays (with a
`deletionTimestamp`) until the garbage collector has removed the Pod. "The
member no longer exists" therefore means its Pod's resource requests are
released; background propagation would remove the Sandbox while the Pod was
still terminating and let a second eviction run early.

**B4. Pool refill hold.** `reconcile_pool` lists the Sandboxes the pool owns
(including claimed ones) and creates no new members while any of them is in
phase `Resuming`, is not being deleted, and has `AwaitingCapacity=True`. The
phase check means a stale condition on a sandbox that left `Resuming` some other
way (for example folded to `Failed`) can't hold refills forever. The pool controller watches only Sandboxes
labelled `WARM_POOL_LABEL`, and a claim removes that label, so a claimed
sandbox's `AwaitingCapacity` clearing (the resume Pod got bound, or the sandbox
re-parked) does not wake the pool. Refill resumes on the pool's next periodic
pass, `WARM_POOL_REQUEUE` (10 s). The eviction's own delete of a labelled
member does wake the pool. A prompt requeue is tracked in issue #104. A refill
member may then go `Pending`, which is the signal the autoscaler needs.

`AwaitingCapacity` is cleared on the first pass that finds the resume Pod bound,
on promotion, and on re-park.

### New and changed API surface

- `SandboxStatus`: `resumeParkedAt: Option<String>` (RFC 3339),
  `capacityEvictedMember: Option<String>`.
- Condition types: `ResumeBlocked`, `AwaitingCapacity`.
- `Trigger::ResumeUnschedulable`, `Action::ReparkUnschedulable`.
- Env var `SANDBAWKS_RESUME_EVICTION_GRACE_SECS`.
- CRD schema and Helm chart docs regenerated for the new status fields.

## Error handling

- Probe or list errors: log at debug and retry on the next requeue (existing
  pattern); never fire a re-park or eviction on an unreadable state.
- Delete 404 for an eviction candidate: already gone (removed by another actor
  after the list). It is not an eviction performed here, so it is neither
  counted nor announced.
- Delete 409: skip; the claim won.
- Delete transport error (outcome unknown) or a failed status patch after the
  delete: retry on requeue. If the delete did land, the member's
  `deletionTimestamp` blocks a second eviction (B3).
- Accounting is "acknowledged evictions": the `capacity_eviction` counter and
  the `CapacityEviction` Event fire once, right after the apiserver
  acknowledges the delete (before the informational status patch, so a failed
  patch cannot lose them). A 404 and a lost response (unknown outcome) are not
  counted, and the retry that finds the member terminating does not count it
  either. An unacknowledged eviction may therefore go uncounted; none is
  counted twice.
- Re-park `delete_pod` failure: status is patched before side effects (existing
  invariant), so the sandbox is already `Paused`. A self-loop edge
  `(Paused, ResumeUnschedulable) → (Paused, ReparkUnschedulable)` re-drives the
  delete on the next pass while a parked sandbox still has a `podRef`. This
  re-drive ranks above every desired-phase trigger (only a kill outranks it),
  so a fresh `/connect` that passes the A5 gate can't start a resume while the
  old Pod still exists. Each retry emits a Warning event `ReparkCleanupRetried`
  on the Sandbox; the first re-park emitted `ResumeUnschedulable`.
- Node match in B1 is approximated without reading Nodes: the member has an
  assigned node and the resume Pod's `spec.nodeSelector` is a subset of the
  member's bound Pod's. Both are read from the **actual Pods** (through their
  `podRef`s), not re-derived from the template, which may have changed since
  they were created. A candidate whose Pod can't be read is skipped; if the
  resume Pod can't be read, nothing is evicted that pass.

## Testing

- `state_machine`: the new edge exists for both modes; `(Resuming,
  PauseRequested)` is still absent.
- `derive_trigger`: resume withheld while `resumeParkedAt >= lastActivity`,
  allowed after a newer activity stamp.
- Pure clock-injected tests for the Unschedulable probe: before grace, between
  grace and deadline (eviction path), past deadline (re-park), legacy anchor
  fallback, bound Pod (no-op).
- `CreatePod` on resume stamps `resumeLastAttempt`.
- Fake-adapter tests for eviction: chooses only same-pool same-template
  unclaimed members whose Pod is bound to a matching node (an all-unbound set
  evicts nothing), picks the youngest, skips on 409, at most
  one in flight (including while the evicted member is still terminating, and
  after a failed bookkeeping patch or a lost delete response), no-op without
  a pool owner.
- Warm claim: a candidate with a `deletionTimestamp` is never claimed.
- Failed re-park delete, then fresh activity: the next pass re-drives the
  delete before any new resume.
- `warm_pool::reconcile_pool` / `plan_pool`: no creates while an owned sandbox
  is `Resuming` with `AwaitingCapacity=True`; refills once it clears, and also
  when the awaiting sandbox fails or is deleted with the condition still set.
- envd proxy: `ResumeBlocked` changes the not-ready message.
