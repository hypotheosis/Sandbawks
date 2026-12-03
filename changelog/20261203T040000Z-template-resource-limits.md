# Templates can set CPU/memory limits apart from requests

Date: 2026-12-03

## Problem

`defaultResources.cpu` / `memory` became both the Pod container's
`resources.requests` and its `resources.limits`
(`pod_adapter.rs`, `pod_spec_for`). A sandbox could never use more than it
reserved: an operator who wants a few powerful sandboxes on a big node had to
reserve the whole node per sandbox, which blocks scheduling a second one.

## Change

- `sandbawks-types`: `ResourceLimit` (a quantity, or `none`) and two optional
  fields on `ResourceRequests`: `cpuLimit`, `memoryLimit`. Unit tests for
  parsing and for the wire shape (absent fields stay off the wire).
- Controller: `pod_spec_for` renders the limit from the field when set,
  omits it for `none`, and keeps limit = request when absent. A raised memory
  limit carries the gVisor relocate budget, like the request. Two
  `pod_adapter` tests.
- Docs: the `cpuLimit` / `memoryLimit` rows in the `Sandbox` and
  `SandboxTemplate` references (`cpu` / `memory` are now described as requests),
  and a how-to, "Run sandboxes with GPU access" (NVIDIA RuntimeClass,
  `Filesystem` persistence, `node.runtimeHandler`, kubelet reserve and eviction).
- CRDs regenerated (`crdgen`): the two fields on `SandboxTemplate.spec.defaultResources`
  and `Sandbox.spec.resources`.

Absent fields keep today's PodSpecs byte for byte.

## Review changes (PR #102)

Memory above the request is best-effort (Burstable QoS), so `memoryLimit` is a
ceiling the sandbox can be killed anywhere below, not memory it can count on.

- `ResourceRequests::validate_limits` (`sandbawks-types`), called by the gateway
  at create (400 `invalid_resource_limits`, naming the template) and by the
  controller in `resolve_pod_inputs` (hand-applied CRs, warm-pool members):
  - no limit below its request, and every value re-parsed (JSON skips `FromStr`);
  - a `memoryLimit` that differs from `memory` only on a non-gVisor runtime class
    in `Filesystem` persistence (a `Snapshot` restore is placed on the request
    alone, and gVisor bursting needs restore sizing first);
  - a `cpuLimit` that differs from `cpu` refused for gVisor in `Snapshot`
    persistence: gVisor may size vCPUs from the CPU limit, and a checkpoint
    restoring on another vCPU count is unverified.
- The gVisor branch for a raised memory limit is gone: under gVisor the limit is
  the request, relocate budget included.
- The OOM message no longer claims the sandbox exceeded its limit: the kubelet
  reports `OOMKilled` for a node-level OOM too.
- How-to: a realistic `memory` example (8Gi) and a caution that memory above the
  request can be reclaimed at any time and an evicted sandbox can be evicted
  again. The uncapped eviction/OOM recovery loop is #110.

- Without `cpuLimit` / `memoryLimit` nothing is validated, so requests in any
  syntax the CRD accepts keep working. When a limit is set, quantities are
  compared under the full Kubernetes grammar, decimal exponents (`1e9`)
  included. `resolve_pod_inputs` has a regression test for the guard with
  template-inherited runtime class and persistence.

## Example

```yaml
defaultResources:
  cpu: "1"          # reserved
  cpuLimit: none    # may use every core on the node
  memory: 8Gi       # reserved: the working set it can count on
  memoryLimit: 24Gi # may burst to 24Gi
```

Without a memory limit, a node needs kubelet `system-reserved` and
`eviction-hard` so the eviction manager, not the kernel OOM killer, picks the
victim.

## Tested

- `cargo test -p sandbawks-types -p sandbawks-controller -p sandbawks-api`:
  110 / 440 / 231 passed. `cargo fmt --check` clean.
- On a single-node k3s (images built from this branch): a sandbox with
  `cpuLimit: none` / `memoryLimit: 24Gi` used ~16 cores and touched 6 GiB with
  512Mi reserved; tests/e2b-sdk-compat 25 passed, 7 skipped.

## Not in this change

`cargo clippy -p sandbawks-api -- -D warnings` already fails on v0.1.31 at
`routes/sandboxes.rs:882` (`uninlined_format_args`), unrelated to this change.
