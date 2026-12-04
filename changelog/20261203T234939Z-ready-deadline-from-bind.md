# Resume ready deadline counts from binding (issue #113)

Date: 2026-12-03T23:49:39Z

Found on 0.1.33: a filesystem resume that waited for capacity was recreated
through `RestorePodLost` before its Pod could start, because the ready
deadline (`readyDeadlineSeconds`, 120 s) measured from `resumeLastAttempt`
and so also covered the time the Pod was unbound.

- New `status.resumeBoundAt`: stamped on the first pass that sees the resume
  Pod bound (the same place `AwaitingCapacity` is cleared, one status patch),
  in both persistence modes.
- `filesystem_resuming_trigger` step (3) and `resuming_trigger` measure the
  ready deadline from it via `resume_ready_anchor`, falling back to
  `resume_wait_anchor` when absent or malformed. The schedule deadline and A3
  eviction grace still measure from `resumeLastAttempt`.
- Cleared when `resumeLastAttempt` is re-stamped (resume and recovery
  recreate), on promotion and on re-park.
- A resume already bound when the controller upgrades gets one fresh readiness
  window from the first reconcile, as the stamp lands then.
- CRD regenerated; chart comment, chart reference and Sandbox reference docs
  updated; chart version bumped to 0.1.34.
- Not done: a separate image-pull allowance. Pull time still counts as bound
  but not Ready.
- Tests: `filesystem_ready_deadline_counts_from_first_bound_pass`,
  `filesystem_bound_immediately_still_recovers_at_deadline`,
  `snapshot_ready_deadline_counts_from_first_bound_pass`,
  `resume_ready_anchor_prefers_bound_stamp_then_legacy_anchor`, and the
  restamp-clears assertion in `tests/resume_capacity.rs`.
