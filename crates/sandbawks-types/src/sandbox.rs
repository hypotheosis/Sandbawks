use std::collections::{BTreeMap, HashMap};

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::resources::{ResourceQuantity, ResourceRequests};

/// The primary resource: one Sandbox = one E2B sandbox = one Pod (when running).
///
/// Naming the CRD plural `sandboxes` matches the english spelling
/// expected by `kubectl get sandboxes` and by the E2B `/sandboxes`
/// endpoint. Short name `sbx` matches E2B's sandbox ID prefix.
#[derive(CustomResource, Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[kube(
    group = "sandbawks.dev",
    version = "v1alpha1",
    kind = "Sandbox",
    plural = "sandboxes",
    shortname = "sbx",
    namespaced,
    status = "SandboxStatus",
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    // Issue #624: a warm-pool member sits in `Running` both while unclaimed
    // and after it is handed out, so `Phase` alone cannot distinguish the
    // two. The claim path stamps `sandbawks.dev/claimed-at` (RFC 3339) at the
    // instant of claim, so this column is empty for an unclaimed pool member
    // and shows the claim time once it is in use. Placed next to `Phase` so
    // the claim distinction reads beside it.
    //
    // The annotation key contains a dot, so the JSONPath escapes it as `\.`
    // (backslash-dotted-field notation). This is the form `client-go`'s
    // `util/jsonpath` — the engine the apiserver's CR table printer uses for
    // `additionalPrinterColumns` — actually resolves. Verified empirically
    // against `kubectl` v1.31 (`kubectl create --dry-run=client -o jsonpath`):
    // this `\.` path yields the timestamp on a claimed object and empty on an
    // unclaimed one, whereas the bracket-quoted form
    // (`annotations['sandbawks.dev/claimed-at']`) renders empty for *every*
    // row — the silent-failure mode we must avoid. The `\\` in this Rust raw
    // string collapses to a single backslash when kube-rs JSON-parses the
    // `printcolumn` literal, so the emitted YAML carries exactly one.
    printcolumn = r#"{"name":"Claimed","type":"date","jsonPath":".metadata.annotations.sandbawks\\.dev/claimed-at"}"#,
    printcolumn = r#"{"name":"Template","type":"string","jsonPath":".spec.templateRef"}"#,
    printcolumn = r#"{"name":"Runtime","type":"string","jsonPath":".spec.runtimeClassName"}"#,
    printcolumn = r#"{"name":"Node","type":"string","jsonPath":".status.assignedNode"}"#,
    printcolumn = r#"{"name":"Age","type":"date","jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct SandboxSpec {
    /// Name of a `SandboxTemplate` in the same namespace.
    pub template_ref: String,

    /// Override the template's default RuntimeClass.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub runtime_class_name: Option<String>,

    pub resources: ResourceRequests,

    /// The **idle window** in seconds: how long the sandbox may go with no
    /// client activity before it is auto-paused (if `auto_pause`) or killed
    /// (if not). Issue #481.
    ///
    /// The controller measures the window from
    /// [`SandboxStatus::last_activity_timestamp`] (falling back to
    /// `creationTimestamp` until the first activity stamp lands), so this is
    /// the *raw configured duration* — it does not grow with elapsed time.
    /// The gateway writes the caller's requested value verbatim on create,
    /// `set_timeout`, and warm-claim, and refreshes the activity baseline at
    /// each of those engagement points so "`N` seconds from now" holds.
    ///
    /// `0` is the "idle timeout disabled" sentinel (warm-pool members are
    /// minted with `0` and never auto-pause while unclaimed).
    pub timeout_seconds: u32,

    /// If true, the timeout transitions the sandbox to `Paused`. If
    /// false, the timeout transitions to `Terminating`.
    #[serde(default)]
    pub auto_pause: bool,

    /// Phase the API gateway wants the controller to drive toward.
    ///
    /// `Some(Paused)` requests pause; `Some(Running)` requests resume.
    /// Replaces the legacy `sandbawks.dev/desired-phase` annotation; the
    /// annotation reader is kept for one plan for backwards compatibility
    /// and removed in Plan 05.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub desired_phase: Option<SandboxPhase>,

    /// Environment variables injected into the sandbox process.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,

    /// Opaque K/V passed through from the E2B API. Not interpreted by
    /// the controller — surfaced back via `GET /sandboxes`.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,

    /// Optional egress policy. The controller materializes a
    /// `networking.v1.NetworkPolicy` selecting this sandbox's Pod for
    /// **every** sandbox (issue #443); `None` here — like an empty
    /// `egressAllow` — leaves that policy at its default-deny-egress
    /// baseline. A non-empty `egressAllow` opens the listed destinations.
    /// Enforcement requires a NetworkPolicy-aware CNI (Cilium).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub network_policy: Option<NetworkPolicy>,

    /// How long to retain this sandbox's snapshot in the snapshot store
    /// after the controller writes it. Encoded as an ISO-8601 duration
    /// string (`P7D`, `PT24H`, `PT30M`, …) so the wire shape is the
    /// same one Kubernetes uses for `pod.spec.activeDeadlineSeconds`-
    /// adjacent time fields without locking us into a single unit.
    ///
    /// Resolution order at GC time:
    ///
    /// 1. `Sandbox.spec.snapshotRetention` (this field).
    /// 2. Per-namespace annotation `sandbawks.dev/snapshot-retention`.
    /// 3. Controller-wide default
    ///    (`snapshotStore.retention.defaultDuration` Helm value).
    ///
    /// `None` means "fall through to the namespace / controller
    /// default"; explicit `Some` always wins.
    ///
    /// Parsed by [`crate::snapshot::parse_iso8601_duration`].
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub snapshot_retention: Option<String>,

    /// How long a *paused* [`PersistenceMode::Filesystem`] sandbox may keep its
    /// retained PVC(s) before the controller garbage-collects the whole Sandbox
    /// (cascading the PVCs via their ownerReferences) — epic #603 Phase 5 /
    /// issue #608. The `filesystem`-mode analog of [`Self::snapshot_retention`]:
    /// a snapshot-mode pause parks state as an S3 object under the existing
    /// snapshot retention sweep, but a filesystem-mode pause keeps a live PVC
    /// whose storage bills until something reclaims it.
    ///
    /// Encoded as an ISO-8601 duration string (`P7D`, `PT24H`, …), same wire
    /// shape as [`Self::snapshot_retention`]. The window is measured from the
    /// moment the sandbox finished suspending (the `Suspended` status
    /// condition's transition time), not from creation, so an actively
    /// resumed-and-re-paused sandbox keeps resetting its clock.
    ///
    /// Resolution order at GC time:
    ///
    /// 1. `Sandbox.spec.pvcRetention` (this field).
    /// 2. Controller-wide default (`pvcRetention.defaultDuration` Helm value),
    ///    gated behind the controller's `pvcRetention.enabled` switch.
    ///
    /// `None` means "fall through to the controller default"; explicit `Some`
    /// always wins. When PVC retention is disabled controller-wide (the
    /// default), paused filesystem sandboxes are never auto-collected and this
    /// field is inert.
    ///
    /// Parsed by [`crate::snapshot::parse_iso8601_duration`].
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub pvc_retention: Option<String>,

    /// Scheduling tolerations stamped onto the sandbox Pod's
    /// `spec.tolerations` so it can land on tainted nodes (e.g. a dedicated
    /// Kata/Azure node pool that repels untolerated Pods) — issue #592.
    ///
    /// Resolved from the template's [`crate::SandboxTemplateSpec::tolerations`]
    /// at the controller's pod-creation edge ([`resolve_pod_inputs`] in
    /// `sandbawks-controller`), so both cold-start and warm-pool members
    /// inherit it. An explicit value on the CR wins; the template default only
    /// fills an empty slot — the same override precedence as
    /// [`Self::runtime_class_name`].
    ///
    /// `None` (the default) leaves the Pod with no extra tolerations, scheduled
    /// exactly as before. `Option<T>` keeps the field non-required in the
    /// generated CRD schema and `skip_serializing_if` keeps `None` out of
    /// serialized YAML rather than emitting `tolerations: null`.
    ///
    /// [`resolve_pod_inputs`]: ../../sandbawks_controller/reconcile/fn.resolve_pod_inputs.html
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tolerations: Option<Vec<Toleration>>,

    /// Node-selector labels stamped onto the sandbox Pod's
    /// `spec.nodeSelector` so it is constrained to a labeled node pool
    /// (issue #592). Resolved from the template's
    /// [`crate::SandboxTemplateSpec::node_selector`] alongside
    /// [`Self::tolerations`]; same override precedence and `None`-default
    /// semantics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_selector: Option<BTreeMap<String, String>>,

    /// Pod-level security context stamped onto the sandbox Pod's
    /// `spec.securityContext` (issue #617) — most importantly `fsGroup`, so a
    /// non-root container can write to a dynamically provisioned
    /// `volumeClaimTemplates` PVC (which otherwise mounts `root:root`).
    ///
    /// Resolved from the template's
    /// [`crate::SandboxTemplateSpec::security_context`] at the controller's
    /// pod-creation edge ([`resolve_pod_inputs`]) alongside [`Self::tolerations`]
    /// / [`Self::node_selector`]; same override precedence (an explicit value on
    /// the CR wins; the template default only fills an empty slot) and
    /// `None`-default semantics — `None` leaves the Pod with no `securityContext`,
    /// exactly as before.
    ///
    /// [`resolve_pod_inputs`]: ../../sandbawks_controller/reconcile/fn.resolve_pod_inputs.html
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security_context: Option<PodSecurityContext>,

    /// Security context of the workload container (issue #61, epic #65):
    /// `privileged`, `capabilities.add` / `drop` and `allowPrivilegeEscalation`,
    /// needed to run a Docker daemon inside the sandbox.
    ///
    /// Resolved from the template's
    /// [`crate::SandboxTemplateSpec::container_security_context`] at
    /// [`resolve_pod_inputs`] with the same override precedence as
    /// [`Self::security_context`] (explicit CR value wins; the template only
    /// fills an empty slot). `None` leaves the container with no
    /// `securityContext`, exactly as before.
    ///
    /// Gated on the resolved runtime class: `privileged: true` and capability
    /// adds beyond Docker's default set are rejected unless the class is Kata
    /// (see [`ContainerSecurityContext::validate_for_runtime_class`]).
    ///
    /// [`resolve_pod_inputs`]: ../../sandbawks_controller/reconcile/fn.resolve_pod_inputs.html
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_security_context: Option<ContainerSecurityContext>,

    /// Extra `emptyDir` volumes mounted in the workload container (issue #62,
    /// epic #65). The use is Docker on Kata, which needs `/var/lib/docker` on a
    /// memory-backed `emptyDir` (Kata's virtio-fs rootfs makes overlayfs fail
    /// with `invalid argument`).
    ///
    /// Resolved from the template's
    /// [`crate::SandboxTemplateSpec::volumes`] at [`resolve_pod_inputs`] with
    /// the same precedence as [`Self::container_security_context`]: an explicit
    /// CR value (even an empty list) replaces the template's list wholesale;
    /// the template only fills an absent slot. See [`validate_volumes`] for
    /// what is rejected.
    ///
    /// A `medium: Memory` volume counts against the pod's memory limit. An
    /// `emptyDir` is lost when the pod is deleted, which `filesystem`-mode
    /// pause does.
    ///
    /// [`resolve_pod_inputs`]: ../../sandbawks_controller/reconcile/fn.resolve_pod_inputs.html
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volumes: Option<Vec<EmptyDirVolume>>,

    /// Background services envd starts at boot and supervises (issue #64, epic
    /// #65), for example `dockerd`. Resolved from the template's
    /// [`crate::SandboxTemplateSpec::services`] with the same precedence as
    /// [`Self::volumes`]: an explicit CR value (even an empty list) replaces the
    /// template's list wholesale. See [`ServiceSpec`] and [`validate_services`].
    ///
    /// envd starts them one at a time in list order: each has started and
    /// passed its readiness check before the next is started.
    ///
    /// Rejected when the effective persistence mode is `snapshot`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub services: Option<Vec<ServiceSpec>>,

    /// The user SDK commands and file operations run as (issue #64, epic #65).
    /// The SDK sends the username `user` on every request, so envd treats a
    /// request naming `user` as naming nobody and runs it as this user; any
    /// other name is honoured as requested (an account literally named `user`
    /// cannot be asked for by name once this is set to something else).
    /// Resolved from the template's
    /// [`crate::SandboxTemplateSpec::default_user`] (the CR value wins) and
    /// handed to envd as `SANDBAWKS_ENVD_DEFAULT_USER`. `None` leaves envd's own
    /// default (`user`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_user: Option<String>,

    /// How this sandbox's writable state survives a pause/resume cycle
    /// (epic #603). `None` inherits the template's
    /// [`crate::SandboxTemplateSpec::persistence_mode`] at the controller's
    /// pod-creation edge ([`resolve_pod_inputs`]); if neither is set the
    /// effective mode is [`PersistenceMode::Snapshot`] — the current behavior,
    /// unchanged. An explicit value on the CR always wins, the same override
    /// precedence as [`Self::runtime_class_name`] / [`Self::tolerations`].
    ///
    /// `Option<T>` keeps the field non-required in the generated CRD schema and
    /// `skip_serializing_if` keeps `None` out of serialized YAML rather than
    /// emitting `persistenceMode: null`.
    ///
    /// [`resolve_pod_inputs`]: ../../sandbawks_controller/reconcile/fn.resolve_pod_inputs.html
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persistence_mode: Option<PersistenceMode>,

    /// Sandbox-owned `PersistentVolumeClaim` requests whose volumes outlive the
    /// Pod across a `filesystem`-mode pause (epic #603). `None` inherits the
    /// template's [`crate::SandboxTemplateSpec::volume_claim_templates`] at the
    /// pod-creation edge alongside [`Self::persistence_mode`]; an explicit value
    /// on the CR wins and the template default only fills an empty slot — same
    /// precedence as the scheduling hints.
    ///
    /// No controller behavior yet: the PVC objects are provisioned and mounted
    /// in #603 Phase 2. `None` (the default) leaves a sandbox with no extra
    /// volumes, exactly as today.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_claim_templates: Option<Vec<VolumeClaimTemplate>>,

    /// Clone-from-snapshot: stand this *new* sandbox up from the saved state of
    /// a *different* sandbox rather than cold-booting (issue #416).
    ///
    /// When set on a freshly-created sandbox, the controller — instead of
    /// booting a fresh container — restores the referenced source's last-good
    /// state, then transitions straight to `Running`. The mechanism follows the
    /// sandbox's [resolved persistence mode](resolve_effective_persistence_mode):
    ///
    /// - **`snapshot` mode** (gVisor S3 snapshot): the controller resolves the
    ///   source's `status.snapshotRef` / digests, stamps them onto this
    ///   sandbox's status, and drives the existing scheduler-placed restore flow
    ///   (`Creating → Resuming → Stage → CreateRestorePod → Running`, epic #484).
    /// - **`filesystem` mode** (retained PVC, epic #603): each PVC this sandbox
    ///   provisions is CSI-cloned from the source sandbox's correspondingly-named
    ///   retained PVC via the PVC `dataSource`, then a fresh Pod cold-boots over
    ///   the cloned volumes. The source must be `Suspended` (filesystem-paused)
    ///   so its PVC is quiescent.
    ///
    /// The value is parsed by [`RestoreSource::parse`]:
    ///
    /// - a **source sandbox ID** (e.g. `sbx-warm-l5dkn`) — the controller looks
    ///   up that Sandbox CR in the same namespace and reads the artifact it needs
    ///   for the resolved mode. Works even if the source is `Failed`, as long as
    ///   the source CR still exists with a snapshot recorded (snapshot mode) or
    ///   its retained PVC(s) (filesystem mode).
    /// - a raw **`s3://…/manifest.json` URL** (snapshot mode, recovery path for a
    ///   *deleted* source) — recognized but not yet actioned by the controller;
    ///   it folds the sandbox to `Failed` with a message directing the operator
    ///   to pass the source sandbox ID instead.
    ///
    /// Before restoring, the controller validates the source against this sandbox
    /// (runtime class; template image, warn-only for legacy snapshots) and
    /// refuses (`Failed` + condition) on mismatch. `None` (the default) is a
    /// normal cold-booted sandbox, unchanged.
    ///
    /// # Known limitation: cloned guest identity (snapshot mode)
    ///
    /// A gVisor `snapshot`-mode restore reconstructs the entire Sentry (guest
    /// kernel) from the checkpoint, so the **source's** in-kernel identity rides
    /// along: `gethostname(2)` / `uname -n`, the netstack interface MAC + IP, and
    /// any captured `/etc/machine-id` / boot-id all return the *source's* values
    /// in the clone. Meanwhile the kubelet-managed furniture binds
    /// (`/etc/hostname`, `/etc/hosts`, `/etc/resolv.conf`) reflect the *new*
    /// Pod — see [`RUNTIME_MANAGED_BIND_DESTS`] in the node's gVisor adapter — so
    /// a clone sees a split between its kernel hostname (source) and `/etc/hostname`
    /// (destination). This does **not** fail the restore (the resume path already
    /// restores into a fresh Pod with a different IP/MAC), but a workload that
    /// keys on hostname / machine-id / MAC (service registration, clustering,
    /// licensing) inherits the source's identity rather than getting a unique one.
    /// v1 avoids live *collisions* because a clone source is always quiescent
    /// (`Paused` / `Failed` for snapshot, `Suspended` for filesystem), so two
    /// identical identities are never on the wire at once.
    ///
    /// The reconciliation strategy for this is decided in the design spec
    /// `docs/superpowers/specs/2026-06-24-clone-guest-identity-reconcile-design.md`
    /// (issue #643): an `envd`-driven one-shot reset on snapshot-mode clones that
    /// rewrites the UTS hostname and regenerates `/etc/machine-id` & friends,
    /// while *accepting* the inherited netstack MAC/IP (the host veth carries the
    /// real L2/L3 identity). The controller marks a clone needing this reset with
    /// [`crate::labels::CLONE_IDENTITY_RESET_ANNOTATION`], gated by the pure
    /// predicate [`clone_needs_guest_identity_reset`].
    ///
    /// [`RUNTIME_MANAGED_BIND_DESTS`]: ../../sandbawks_node/gvisor/index.html
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore_from: Option<String>,
}

/// A parsed [`SandboxSpec::restore_from`] reference (issue #416).
///
/// `restore_from` accepts two disambiguated-by-prefix forms; this enum is the
/// pure classifier the controller branches on. Borrowing from the input keeps
/// it allocation-free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreSource<'a> {
    /// A source Sandbox **CR name** in the same namespace (e.g.
    /// `sbx-warm-l5dkn`). The controller reads the artifact it needs (snapshot
    /// digests, or retained PVCs) from that sibling CR.
    SandboxId(&'a str),

    /// A raw `s3://bucket/key/manifest.json` snapshot-manifest URL — the
    /// recovery path decoupled from the source CR's lifetime (snapshot mode
    /// only).
    SnapshotUrl(&'a str),
}

impl<'a> RestoreSource<'a> {
    /// Classify a [`SandboxSpec::restore_from`] value.
    ///
    /// An `s3://` prefix (case-insensitive scheme, per RFC 3986) selects
    /// [`Self::SnapshotUrl`]; anything else is treated as a
    /// [`Self::SandboxId`]. The raw value is carried through unmodified — the
    /// caller validates the sandbox ID against the cluster and parses the URL's
    /// bucket/key downstream.
    ///
    /// # Examples
    ///
    /// ```
    /// use sandbawks_types::sandbox::RestoreSource;
    ///
    /// assert_eq!(
    ///     RestoreSource::parse("sbx-warm-l5dkn"),
    ///     RestoreSource::SandboxId("sbx-warm-l5dkn"),
    /// );
    /// assert_eq!(
    ///     RestoreSource::parse("s3://snaps/snapshots/sbx-x/manifest.json"),
    ///     RestoreSource::SnapshotUrl("s3://snaps/snapshots/sbx-x/manifest.json"),
    /// );
    /// // The scheme match is case-insensitive.
    /// assert!(matches!(
    ///     RestoreSource::parse("S3://snaps/m.json"),
    ///     RestoreSource::SnapshotUrl(_),
    /// ));
    /// ```
    pub fn parse(value: &'a str) -> Self {
        // A fixed 5-byte case-insensitive scheme compare is the cheapest
        // correct check (cheaper than building a lowercased copy).
        let scheme = "s3://";
        if value.len() >= scheme.len() && value[..scheme.len()].eq_ignore_ascii_case(scheme) {
            RestoreSource::SnapshotUrl(value)
        } else {
            RestoreSource::SandboxId(value)
        }
    }
}

/// A pod scheduling toleration: a serde/schemars-friendly mirror of
/// `k8s_openapi::api::core::v1::Toleration` (issue #592).
///
/// We mirror rather than reuse the `k8s_openapi` type because this crate's
/// CRDs derive [`schemars::JsonSchema`] to emit their OpenAPI v3 schema, and
/// the `k8s-openapi` types do not implement `JsonSchema` under the features
/// this workspace enables. The field set and wire shape (camelCase
/// `tolerationSeconds`) match the upstream type exactly, so the controller
/// converts losslessly into the `k8s_openapi` `Toleration` when building the
/// `PodSpec`. See the same mirror rationale on [`NetworkPolicy`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct Toleration {
    /// Taint effect to match. Empty matches all effects. One of
    /// `NoSchedule`, `PreferNoSchedule`, `NoExecute`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub effect: Option<String>,

    /// Taint key the toleration applies to. Empty (with `operator: Exists`)
    /// matches all keys.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub key: Option<String>,

    /// Relationship between key and value. `Exists` (value must be empty) or
    /// `Equal` (the default when unset, per Kubernetes).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub operator: Option<String>,

    /// For a `NoExecute` toleration, how long (seconds) the Pod stays bound
    /// after the taint is added. Unset means tolerate forever.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub toleration_seconds: Option<i64>,

    /// Taint value the toleration matches (empty with `operator: Exists`).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub value: Option<String>,
}

/// Pod-level security context: a serde/schemars-friendly mirror of the subset
/// of `k8s_openapi::api::core::v1::PodSecurityContext` a sandbox needs
/// (issue #617).
///
/// We mirror rather than reuse the `k8s_openapi` type for the same reason as
/// [`Toleration`] / [`VolumeClaimTemplate`]: this crate's CRDs derive
/// [`schemars::JsonSchema`] to emit their OpenAPI v3 schema, and the
/// `k8s-openapi` types do not implement `JsonSchema` under the features this
/// workspace enables. The field set and wire shape (camelCase) match the
/// upstream type, so the controller converts losslessly into the `k8s_openapi`
/// `PodSecurityContext` when building the `PodSpec`.
///
/// The load-bearing field is [`Self::fs_group`]: with a dynamically provisioned
/// `volumeClaimTemplates` PVC, the kubelet chowns the volume to that GID (with
/// setgid) and adds it to every container's supplemental groups, so a non-root
/// workload can write to its own workspace volume. Without it the PVC mounts
/// `root:root` and a non-root container cannot write (epic #603 filesystem
/// mode). Applied by the kubelet/CSI before the container starts, so it is
/// runtime-agnostic (works under gVisor `runsc` and Kata alike).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct PodSecurityContext {
    /// Supplemental GID that owns the Pod's volumes. The kubelet recursively
    /// chowns each volume to `root:fsGroup` with the setgid bit, so a container
    /// running as any UID that has this GID can write — the fix for a
    /// root-owned `volumeClaimTemplates` PVC.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub fs_group: Option<i64>,

    /// UID every container in the Pod runs as (unless a container overrides it).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub run_as_user: Option<i64>,

    /// Primary GID every container in the Pod runs as.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub run_as_group: Option<i64>,

    /// Require all containers to run as a non-root user; the kubelet refuses to
    /// start the Pod if a container would run as UID 0.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub run_as_non_root: Option<bool>,

    /// When the kubelet applies [`Self::fs_group`] ownership: `Always` (chown
    /// every mount) or `OnRootMismatch` (skip when the top-level dir already
    /// matches — far cheaper for large, already-correct volumes).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub fs_group_change_policy: Option<String>,

    /// Extra GIDs added to every container's process, beyond the primary group.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub supplemental_groups: Vec<i64>,
}

/// Egress policy for the sandbox pod.
///
/// The controller materializes a default-deny-egress
/// `networking.v1.NetworkPolicy` for every sandbox (issue #443); this
/// struct's `egress_allow` list expands the permitted destinations on top
/// of that baseline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct NetworkPolicy {
    /// Egress destinations to permit. Empty means deny-all egress (the
    /// default-deny baseline is unchanged).
    ///
    /// IP/CIDR entries (`10.0.0.0/8`, `2001:db8::1`) become exact `ipBlock`
    /// egress rules. DNS-name entries cannot be encoded as destinations in a
    /// standard NetworkPolicy, so their presence instead opens DNS egress
    /// (port 53) and relies on the cluster's name-aware CNI layer (Cilium
    /// FQDN policy) to enforce the resolved destination.
    #[serde(default)]
    pub egress_allow: Vec<String>,
}

/// Combine a baseline egress policy with an overlay, taking the **union** of
/// their `egress_allow` destinations (issue #537).
///
/// This layers a per-create egress override (design option 2) over a
/// template-level baseline (option 1): the result authorizes every destination
/// either side names, so a sandbox reaches the template's standing allow-list
/// *plus* anything the create request added. Precedence is union, not replace —
/// neither side can revoke the other's destinations.
///
/// Order is preserved with `base`'s entries first, then any `overlay` entries
/// not already present, and exact-string duplicates are dropped so the
/// materialized `NetworkPolicy` carries no redundant egress rules. Returns
/// `None` when the union is empty (both inputs absent or carrying empty
/// allow-lists) so an egress-free sandbox keeps the `None` default-deny shape
/// rather than serializing an empty `networkPolicy: {}`.
///
/// The allow-lists are expected to hold a handful of destinations, so the
/// `contains` membership check stays O(n·m) on tiny `n`/`m` and avoids
/// allocating a `HashSet` (which would also lose insertion order).
///
/// # Examples
///
/// ```
/// use sandbawks_types::sandbox::{merge_egress_policies, NetworkPolicy};
///
/// let template = NetworkPolicy { egress_allow: vec!["git.example.com".into()] };
/// let per_create = NetworkPolicy {
///     egress_allow: vec!["git.example.com".into(), "10.0.0.0/8".into()],
/// };
/// let merged = merge_egress_policies(Some(template), Some(per_create)).unwrap();
/// assert_eq!(merged.egress_allow, vec!["git.example.com", "10.0.0.0/8"]);
/// ```
pub fn merge_egress_policies(
    base: Option<NetworkPolicy>,
    overlay: Option<NetworkPolicy>,
) -> Option<NetworkPolicy> {
    match (base, overlay) {
        (None, None) => None,
        // At most one side present: hand it back as-is, still normalizing an
        // empty allow-list to `None` so the result is canonical. No new `Vec`.
        (Some(np), None) | (None, Some(np)) => (!np.egress_allow.is_empty()).then_some(np),
        (Some(base), Some(overlay)) => {
            let mut egress_allow = base.egress_allow;
            egress_allow.reserve(overlay.egress_allow.len());
            for dest in overlay.egress_allow {
                // De-dup against what's already accumulated; preserves the
                // baseline-first ordering the doc promises.
                if !egress_allow.contains(&dest) {
                    egress_allow.push(dest);
                }
            }
            (!egress_allow.is_empty()).then_some(NetworkPolicy { egress_allow })
        }
    }
}

/// How a sandbox's writable state is persisted across a pause/resume cycle
/// (epic #603).
///
/// Selected on the [`SandboxSpec`] / [`crate::SandboxTemplateSpec`] and resolved
/// at the controller's pod-creation edge. The default, [`Self::Snapshot`],
/// reproduces the pre-#603 behavior exactly, so an existing template that never
/// sets the field keeps snapshotting.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, JsonSchema)]
pub enum PersistenceMode {
    /// Memory + filesystem checkpoint via the runtime's snapshot path (gVisor
    /// `runsc checkpoint`), restored in place on resume. The current behavior
    /// and the default — selecting it changes nothing.
    #[default]
    Snapshot,

    /// Runtime-agnostic filesystem persistence: pause deletes the Pod but
    /// retains the sandbox-owned PVC(s); resume cold-boots a fresh Pod that
    /// re-mounts the same PVC(s). No live-memory capture — state survives on
    /// disk, not in RAM. The only pause mechanism available on Kata (whose
    /// VMM-level snapshot the shim cannot drive) and an opt-in alternative on
    /// gVisor. Behavior lands across #603 Phases 2-4; this field is the
    /// selector only.
    Filesystem,
}

/// Linux capabilities to add to / drop from the workload container: a mirror of
/// `k8s_openapi::api::core::v1::Capabilities` (issue #61).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct ContainerCapabilities {
    /// Capabilities to add (e.g. `SYS_ADMIN`, `NET_ADMIN`).
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub add: Vec<String>,

    /// Capabilities to drop (e.g. `ALL`). Dropping is always permitted.
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub drop: Vec<String>,
}

/// Container-level security context: a serde/schemars-friendly mirror of the
/// subset of `k8s_openapi::api::core::v1::SecurityContext` a sandbox needs
/// (issue #61, epic #65). Mirrored rather than reused for the same reason as
/// [`PodSecurityContext`].
///
/// Running `dockerd` in a sandbox needs `privileged` (or `SYS_ADMIN` and
/// `NET_ADMIN` on top of Docker's default capability set). That is root on the
/// node under runc and meaningless under gVisor, so it is only admitted on a
/// Kata runtime class, where it applies inside the guest VM. See
/// [`Self::validate_for_runtime_class`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct ContainerSecurityContext {
    /// Run the container privileged. Kata-only.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub privileged: Option<bool>,

    /// Capabilities to add and drop. Adds beyond Docker's default set are
    /// Kata-only.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub capabilities: Option<ContainerCapabilities>,

    /// Whether a process may gain more privileges than its parent. Not gated.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub allow_privilege_escalation: Option<bool>,
}

/// The capabilities a Docker container gets by default. Adding any of these is
/// not an escalation over what a container runtime already grants, so it is
/// permitted on every runtime class.
const DOCKER_DEFAULT_CAPABILITIES: &[&str] = &[
    "AUDIT_WRITE",
    "CHOWN",
    "DAC_OVERRIDE",
    "FOWNER",
    "FSETID",
    "KILL",
    "MKNOD",
    "NET_BIND_SERVICE",
    "NET_RAW",
    "SETFCAP",
    "SETGID",
    "SETPCAP",
    "SETUID",
    "SYS_CHROOT",
];

/// Canonical Kubernetes spelling of a capability name: trimmed, upper-case, no
/// `CAP_` prefix (containerd adds the prefix itself). `ALL` stays `ALL`.
///
/// Admission and the Pod builder both go through this, so what is validated is
/// exactly what reaches the runtime.
pub fn canonical_capability_name(capability: &str) -> String {
    let upper = capability.trim().to_ascii_uppercase();
    upper.strip_prefix("CAP_").unwrap_or(&upper).to_owned()
}

/// True if `capability` (any accepted spelling) is in Docker's default set.
fn is_docker_default_capability(capability: &str) -> bool {
    DOCKER_DEFAULT_CAPABILITIES.contains(&canonical_capability_name(capability).as_str())
}

/// A [`ContainerSecurityContext`] that is not allowed on the sandbox's resolved
/// runtime class (issue #61).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UnsupportedContainerSecurityContext {
    /// `privileged: true` on a non-Kata runtime class.
    #[error(
        "containerSecurityContext.privileged is only allowed on a Kata runtime class, but the \
         resolved runtime class is {runtime_class:?}: privileged on runc is root on the node. \
         Set runtimeClassName (or defaultRuntimeClass) to a Kata class."
    )]
    PrivilegedOnNonKata {
        /// The resolved runtime class (`"<default>"` when none is set).
        runtime_class: String,
    },
    /// `capabilities.add` beyond Docker's default set on a non-Kata runtime class.
    #[error(
        "containerSecurityContext.capabilities.add {capabilities:?} goes beyond Docker's default \
         capability set, which is only allowed on a Kata runtime class; the resolved runtime \
         class is {runtime_class:?}. Set runtimeClassName (or defaultRuntimeClass) to a Kata \
         class."
    )]
    CapabilitiesOnNonKata {
        /// The offending capabilities, as written.
        capabilities: Vec<String>,
        /// The resolved runtime class (`"<default>"` when none is set).
        runtime_class: String,
    },
}

impl ContainerSecurityContext {
    /// Validate this *already-resolved* context against the *already-resolved*
    /// runtime class (issue #61). `None` means the cluster default applies,
    /// which is never Kata.
    ///
    /// On a Kata class (see [`is_kata_runtime_class`]) everything is allowed.
    /// Elsewhere `privileged: true` and any `capabilities.add` entry outside
    /// Docker's default set is rejected; `privileged: false`, drops and
    /// `allowPrivilegeEscalation` are always fine.
    ///
    /// # Errors
    ///
    /// Returns the matching [`UnsupportedContainerSecurityContext`] variant.
    pub fn validate_for_runtime_class(
        &self,
        runtime_class_name: Option<&str>,
    ) -> Result<(), UnsupportedContainerSecurityContext> {
        if runtime_class_name.is_some_and(is_kata_runtime_class) {
            return Ok(());
        }
        let class = || runtime_class_name.unwrap_or("<default>").to_owned();
        if self.privileged == Some(true) {
            return Err(UnsupportedContainerSecurityContext::PrivilegedOnNonKata {
                runtime_class: class(),
            });
        }
        let extra: Vec<String> = self
            .capabilities
            .iter()
            .flat_map(|c| &c.add)
            .filter(|c| !is_docker_default_capability(c))
            .cloned()
            .collect();
        if !extra.is_empty() {
            return Err(UnsupportedContainerSecurityContext::CapabilitiesOnNonKata {
                capabilities: extra,
                runtime_class: class(),
            });
        }
        Ok(())
    }
}

/// True if `runtime_class_name` selects a Kata Containers runtime (a
/// hardware-virtualized guest) — epic #603 Phase 4 / issue #607.
///
/// Deployments name the Kata `RuntimeClass` variously: `kata` and `kata-fc`
/// (the node adapter's selectors) and `kata-vm-isolation` (the AKS pool's
/// name). Rather than bake an environment-specific exact name into the binary
/// — which would need re-editing per cluster — membership keys off the shared
/// `kata` handler family: the exact name `kata`, or any `kata-` prefixed class.
///
/// Normalized case- and whitespace-insensitively: a `RuntimeClass` name is a
/// DNS label so production values are already lowercase, but normalizing keeps
/// the guard robust against a hand-applied CR with stray casing or padding.
pub fn is_kata_runtime_class(runtime_class_name: &str) -> bool {
    let normalized = runtime_class_name.trim().to_ascii_lowercase();
    normalized == "kata" || normalized.starts_with("kata-")
}

/// A [`PersistenceMode`] that is incompatible with the sandbox's resolved
/// runtime class (epic #603 Phase 4 / issue #607).
///
/// Returned by [`PersistenceMode::validate_for_runtime_class`] so the
/// pod-materializing edges (the E2B gateway at create, the controller at
/// pod-input resolution) can reject the pairing up front with an actionable
/// message rather than letting it fail-closed deep in the node's pause path.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UnsupportedPersistenceMode {
    /// `snapshot` (live-memory checkpoint) requested on a Kata runtime class.
    /// Kata's VMM-level snapshot cannot be driven by the `containerd-shim-kata`
    /// — the out-of-band Cloud-Hypervisor path destroys the VM (epic #603
    /// findings) — so the only pause mechanism on Kata is `filesystem`.
    #[error(
        "persistenceMode 'snapshot' is unsupported on Kata runtime class {runtime_class:?}: \
         Kata's live-memory checkpoint cannot be driven by the containerd shim. Set \
         persistenceMode 'filesystem' on the SandboxTemplate or Sandbox so this sandbox \
         is pausable via the runtime-agnostic Pod-lifecycle path."
    )]
    SnapshotOnKata {
        /// The offending Kata runtime class name, echoed back for the operator.
        runtime_class: String,
    },
}

impl PersistenceMode {
    /// Validate this *already-resolved* persistence mode against the sandbox's
    /// *already-resolved* runtime class (epic #603 Phase 4 / issue #607).
    ///
    /// `runtime_class_name` is `None` when the cluster default applies (gVisor
    /// in this deployment) — never Kata, so always permitted. The only rejected
    /// pairing is [`PersistenceMode::Snapshot`] on a Kata class (see
    /// [`is_kata_runtime_class`]); every other combination — including the
    /// default `snapshot` on gVisor and `filesystem` on any runtime — is valid.
    ///
    /// Callers must pass the values *after* template-default resolution, since
    /// the default mode is `snapshot`: a Kata template that omits
    /// `persistenceMode` resolves to `snapshot` and is correctly rejected,
    /// forcing the operator to opt into `filesystem` to make Kata pausable.
    ///
    /// # Errors
    ///
    /// Returns [`UnsupportedPersistenceMode::SnapshotOnKata`] if `self` is
    /// [`PersistenceMode::Snapshot`] and `runtime_class_name` is a Kata class.
    pub fn validate_for_runtime_class(
        self,
        runtime_class_name: Option<&str>,
    ) -> Result<(), UnsupportedPersistenceMode> {
        if self == PersistenceMode::Snapshot {
            if let Some(class) = runtime_class_name {
                if is_kata_runtime_class(class) {
                    return Err(UnsupportedPersistenceMode::SnapshotOnKata {
                        runtime_class: class.to_owned(),
                    });
                }
            }
        }
        Ok(())
    }
}

/// Resolve the effective [`PersistenceMode`] for a sandbox, inferring
/// `filesystem` from a declared `volumeClaimTemplates` set when the mode is left
/// unset (epic #603 / issue #616).
///
/// `volumeClaimTemplates` and `persistenceMode` are independent fields, and
/// `persistenceMode` defaults to [`PersistenceMode::Snapshot`]. But VCTs are
/// *only* meaningful in [`PersistenceMode::Filesystem`] — in `snapshot` mode a
/// declared PVC is provisioned yet never part of the runtime checkpoint, and on
/// Kata the resolved `snapshot` is rejected outright by the #607 guard. So a
/// template/Sandbox that declares storage but omits the mode almost certainly
/// means `filesystem`. This helper makes declaring `volumeClaimTemplates` itself
/// the signal for filesystem persistence, removing the footgun of having to set
/// a second, separate field.
///
/// Resolution order — the *first* explicit value wins, inference fills only the
/// otherwise-`snapshot` default:
///
/// 1. an explicit `sandbox_mode` (the Sandbox CR's `persistenceMode`), else
/// 2. an explicit `template_mode` (the SandboxTemplate's `persistenceMode`), else
/// 3. `filesystem` if `has_volume_claims`, else the `snapshot` default.
///
/// Centralizing the rule here keeps the two callers — the controller's
/// `resolve_pod_inputs` and the gateway's `admit_persistence_mode` — from
/// drifting: if they applied the inference independently they could disagree
/// (gateway admits, controller rejects, or vice-versa).
///
/// `has_volume_claims` is the *effective* VCT set's non-emptiness (after the
/// Sandbox-over-template merge), not the raw template list: an explicit value
/// short-circuits before it is consulted, so it only matters in the inference
/// arm where the two callers must compute it the same way.
pub fn resolve_effective_persistence_mode(
    sandbox_mode: Option<PersistenceMode>,
    template_mode: Option<PersistenceMode>,
    has_volume_claims: bool,
) -> PersistenceMode {
    sandbox_mode
        .or(template_mode)
        .unwrap_or(if has_volume_claims {
            PersistenceMode::Filesystem
        } else {
            PersistenceMode::Snapshot
        })
}

impl SandboxSpec {
    /// Resolve the mode used to resume this sandbox against its current template.
    /// Template claims always survive the merge; tenant claims count only if admitted.
    pub fn resume_mode(&self, template: &crate::SandboxTemplateSpec) -> PersistenceMode {
        let has_claims = template
            .volume_claim_templates
            .as_ref()
            .is_some_and(|v| !v.is_empty())
            || (template.volume_claim_templates_policy.unwrap_or_default()
                != VolumeClaimTemplatesPolicy::Disallowed
                && self
                    .volume_claim_templates
                    .as_ref()
                    .is_some_and(|v| !v.is_empty()));
        resolve_effective_persistence_mode(
            self.persistence_mode,
            template.persistence_mode,
            has_claims,
        )
    }
}

/// Whether a sandbox is a **snapshot-mode clone** whose inherited guest identity
/// must be reconciled on first boot (issue #643).
///
/// A gVisor `snapshot`-mode restore reconstructs the entire Sentry (guest kernel)
/// from the *source's* checkpoint, so the clone inherits the source's in-kernel
/// identity — UTS hostname (`uname -n`) and any `/etc/machine-id` / boot-id
/// captured in the overlay. Meanwhile the kubelet re-materializes `/etc/hostname`
/// & friends from the *destination* Pod (see `RUNTIME_MANAGED_BIND_DESTS` in the
/// node's gVisor adapter), so a clone runs with a hostname split and a machine-id
/// duplicated across the source and every clone of it. The reconciliation
/// strategy and its rationale live in the design spec
/// `docs/superpowers/specs/2026-06-24-clone-guest-identity-reconcile-design.md`.
///
/// This is the pure predicate the controller branches on to decide whether to
/// stamp [`crate::labels::CLONE_IDENTITY_RESET_ANNOTATION`] on the restore Pod.
/// It is `true` iff **both** hold:
///
/// 1. `restore_from` is set — the sandbox is a clone, not a cold boot; and
/// 2. `effective_mode` is [`PersistenceMode::Snapshot`] — the inherited-identity
///    problem is specific to the in-kernel checkpoint restore. A *filesystem*-mode
///    clone cold-boots a fresh Pod over CSI-cloned volumes, so its kernel identity
///    is freshly generated and only on-disk state (which a workload owns) carries
///    over; nothing to reconcile at the runtime layer.
///
/// Callers pass the *resolved* mode (after the Sandbox-over-template merge and
/// `volumeClaimTemplates` inference — see [`resolve_effective_persistence_mode`]),
/// matching the values the pod-materializing edge already computes.
///
/// # Examples
///
/// ```
/// use sandbawks_types::sandbox::{clone_needs_guest_identity_reset, PersistenceMode};
///
/// // A snapshot-mode clone needs reconciliation.
/// assert!(clone_needs_guest_identity_reset(
///     Some("sbx-warm-l5dkn"),
///     PersistenceMode::Snapshot,
/// ));
/// // A filesystem-mode clone cold-boots fresh identity — no reset.
/// assert!(!clone_needs_guest_identity_reset(
///     Some("sbx-warm-l5dkn"),
///     PersistenceMode::Filesystem,
/// ));
/// // A plain cold boot (no restoreFrom) is never a clone.
/// assert!(!clone_needs_guest_identity_reset(None, PersistenceMode::Snapshot));
/// ```
pub fn clone_needs_guest_identity_reset(
    restore_from: Option<&str>,
    effective_mode: PersistenceMode,
) -> bool {
    restore_from.is_some() && effective_mode == PersistenceMode::Snapshot
}

/// A request for a sandbox-owned `PersistentVolumeClaim`, modeled on a
/// StatefulSet's / `kubernetes-sigs/agent-sandbox`'s `volumeClaimTemplates`
/// (epic #603). Each entry yields one PVC the controller provisions and mounts
/// into the sandbox Pod (#603 Phase 2); the PVC outlives the Pod across a
/// `filesystem`-mode pause so the sandbox's files survive resume.
///
/// [`Self::spec`] is a serde/schemars-friendly mirror of the subset of
/// `k8s_openapi::api::core::v1::PersistentVolumeClaimSpec` a dynamically
/// provisioned workspace volume needs. We mirror rather than embed the upstream
/// type for the same reason as [`Toleration`] / [`NetworkPolicy`]: this crate's
/// CRDs derive [`schemars::JsonSchema`] to emit their OpenAPI v3 schema, and the
/// `k8s-openapi` types do not implement `JsonSchema` under the features this
/// workspace enables. The field semantics match the upstream type, so the
/// controller converts into a `k8s_openapi` PVC spec when provisioning
/// (#603 Phase 2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct VolumeClaimTemplate {
    /// PVC object metadata. The `name` distinguishes this claim within the
    /// sandbox and seeds the materialized PVC's name (#603 Phase 2).
    pub metadata: VolumeClaimTemplateMetadata,

    /// The volume's provisioning spec (size, access modes, storage class).
    pub spec: VolumeClaimSpec,
}

/// Object metadata for a [`VolumeClaimTemplate`] — the `name`/`labels`/
/// `annotations` subset of `ObjectMeta` carried onto the materialized PVC.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct VolumeClaimTemplateMetadata {
    /// Volume name, unique within the sandbox. Combined with the sandbox name
    /// to form the materialized PVC's name and used as the Pod volume name when
    /// mounted (#603 Phase 2).
    ///
    /// Constrained to a **DNS-1123 label** (lowercase alphanumerics plus `-`,
    /// starting/ending alphanumeric, ≤63 chars) by the `pattern`/`maxLength`
    /// emitted into the CRD schema (#605 review). This is the *stricter* of the
    /// two downstream Kubernetes name rules the value must satisfy — it is used
    /// verbatim as the Pod **volume name** (a DNS-1123 label, no dots) and, with
    /// the `sbx-<id>` suffix, as the **PVC name** (a DNS-1123 subdomain) — so
    /// validating it as a label keeps both valid. Rejecting an invalid name at
    /// `kubectl apply` (admission) makes the failure diagnosable instead of
    /// surfacing later as an opaque apiserver rejection when the controller
    /// creates the PVC/Pod; the controller re-checks it (and cross-entry
    /// uniqueness) as defense in depth.
    #[schemars(regex(pattern = r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"), length(max = 63))]
    pub name: String,

    /// Extra labels stamped onto the materialized PVC.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,

    /// Extra annotations stamped onto the materialized PVC.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: BTreeMap<String, String>,
}

/// Provisioning spec for a [`VolumeClaimTemplate`] — the dynamically
/// provisioned subset of `PersistentVolumeClaimSpec`.
///
/// No `Default`: [`Self::storage`] is required (a PVC must request a size) and
/// [`ResourceQuantity`] has no meaningful empty default.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct VolumeClaimSpec {
    /// Requested storage size, mapped to `resources.requests.storage` on the
    /// materialized PVC (e.g. `10Gi`). Reuses [`ResourceQuantity`] so the
    /// lexical Kubernetes quantity form round-trips without precision loss.
    pub storage: ResourceQuantity,

    /// Access modes (e.g. `ReadWriteOnce`). Empty defers to the
    /// StorageClass/provisioner default.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub access_modes: Vec<String>,

    /// StorageClass to provision from. `None` uses the cluster's default class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_class_name: Option<String>,

    /// Volume mode (`Filesystem` or `Block`). `None` defers to the Kubernetes
    /// default (`Filesystem`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_mode: Option<String>,
}

/// Backing medium of an [`EmptyDirSource`]. Absent means the node's disk (the
/// Kubernetes default); `Memory` is a tmpfs, charged to the pod's memory limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
pub enum EmptyDirMedium {
    /// A tmpfs. Its contents count against the pod's memory limit.
    Memory,
}

impl EmptyDirMedium {
    /// The Kubernetes `emptyDir.medium` string.
    pub fn as_k8s_str(self) -> &'static str {
        match self {
            Self::Memory => "Memory",
        }
    }
}

/// The `emptyDir` half of an [`EmptyDirVolume`]; mirrors the Kubernetes
/// `EmptyDirVolumeSource` fields we support.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct EmptyDirSource {
    /// `Memory` for a tmpfs. Absent uses the node's disk, which Kata shares
    /// into the guest over virtio-fs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub medium: Option<EmptyDirMedium>,

    /// Upper bound on the volume's size (e.g. `4Gi`). For `medium: Memory` it
    /// also caps how much of the pod's memory limit the volume can use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_limit: Option<ResourceQuantity>,
}

/// An extra `emptyDir` volume and where it is mounted (issue #62).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EmptyDirVolume {
    /// Pod volume name: a DNS-1123 label, unique among the sandbox's volumes
    /// and `volumeClaimTemplates` names.
    #[schemars(regex(pattern = r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"), length(max = 63))]
    pub name: String,

    /// Absolute path the volume is mounted at in the workload container. Must
    /// not equal another volume's or a `volumeClaimTemplate`'s mount path, nor
    /// overlap envd's own paths (`/sandbawks/bin`, `/var/tmp/envd/run`).
    pub mount_path: String,

    /// The `emptyDir` settings.
    #[serde(default)]
    pub empty_dir: EmptyDirSource,
}

/// A set of [`EmptyDirVolume`]s that cannot be mounted (issue #62).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid volumes: {0}")]
pub struct InvalidVolumes(pub String);

/// Whether `s` is a valid DNS-1123 label: 1..=63 chars, lowercase `[a-z0-9-]`,
/// starting and ending alphanumeric. Mirrors the `pattern`/`maxLength` the CRD
/// schema emits for volume names.
pub fn is_dns1123_label(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return false;
    }
    let is_alnum = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    is_alnum(bytes[0])
        && is_alnum(bytes[bytes.len() - 1])
        && bytes.iter().all(|&b| is_alnum(b) || b == b'-')
}

/// The container mount path of one `volumeClaimTemplate`: the
/// [`crate::VCT_MOUNT_PATH_ANNOTATION`] annotation, else `/<name>`. A blank
/// annotation falls back, so an empty override never yields an empty path.
pub fn vct_mount_path(template: &VolumeClaimTemplate) -> String {
    template
        .metadata
        .annotations
        .get(crate::VCT_MOUNT_PATH_ANNOTATION)
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("/{}", template.metadata.name))
}

/// Split an absolute path into its components, dropping empty and `.` ones.
/// `None` when it is relative, has a `..`, or has a NUL or `:`.
fn mount_components(path: &str) -> Option<Vec<&str>> {
    if !path.starts_with('/') || path.contains(['\0', ':']) {
        return None;
    }
    let mut parts = Vec::new();
    for c in path.split('/') {
        match c {
            "" | "." => {}
            ".." => return None,
            c => parts.push(c),
        }
    }
    Some(parts)
}

impl PersistenceMode {
    /// Reject extra `emptyDir` volumes in `snapshot` mode (issue #62). The
    /// node's pause-time mount-set gate (#237) fails any writable mount that is not
    /// overlay or tmpfs backed, and a kubelet `emptyDir` is a gofer-backed bind, so
    /// it fails every `runsc checkpoint`. `filesystem` mode
    /// deletes the Pod on pause and is fine.
    ///
    /// # Errors
    ///
    /// [`InvalidVolumes`] when `has_volumes` and `self` is `Snapshot`.
    pub fn validate_volumes(self, has_volumes: bool) -> Result<(), InvalidVolumes> {
        if has_volumes && self == PersistenceMode::Snapshot {
            return Err(InvalidVolumes(
                "volumes are not allowed with persistenceMode 'snapshot': the node's pause-time \
                 mount-set check fails on a writable emptyDir, so every pause would fail. Set \
                 persistenceMode 'filesystem' (or declare volumeClaimTemplates, which implies it)."
                    .into(),
            ));
        }
        Ok(())
    }
}

/// Whether `s` is a non-negative Kubernetes quantity: digits with an optional
/// fraction (`.5` and `1.` are valid), then no suffix, a binary (`Ki`..`Ei`) or
/// decimal (`n`, `u`, `m`, `k`, `M`..`E`) SI suffix, or a decimal exponent
/// (`1e9`, `12E-3`). [`ResourceQuantity`]'s own parser is shape-only and would
/// accept `4Bananas` and reject `1e9`.
fn is_k8s_quantity(s: &str) -> bool {
    let s = s.strip_prefix('+').unwrap_or(s);
    let digits = |t: &str| t.bytes().take_while(u8::is_ascii_digit).count();
    let int = digits(s);
    let rest = &s[int..];
    let (frac, rest) = match rest.strip_prefix('.') {
        Some(r) => (digits(r), &r[digits(r)..]),
        None => (0, rest),
    };
    if int + frac == 0 {
        return false;
    }
    if matches!(
        rest,
        "" | "Ki"
            | "Mi"
            | "Gi"
            | "Ti"
            | "Pi"
            | "Ei"
            | "n"
            | "u"
            | "m"
            | "k"
            | "M"
            | "G"
            | "T"
            | "P"
            | "E"
    ) {
        return true;
    }
    rest.strip_prefix(['e', 'E']).is_some_and(|e| {
        let e = e.strip_prefix(['+', '-']).unwrap_or(e);
        !e.is_empty() && e.bytes().all(|b| b.is_ascii_digit())
    })
}

/// Validate the extra `emptyDir` volumes of a *resolved* sandbox against its
/// `volumeClaimTemplates` (issue #62).
///
/// Rejects an invalid or duplicate name (also against the claim names and envd's
/// own volume), a `mountPath` that is not absolute or has `..`, one equal to
/// another volume's or a claim's mount path, one that is, contains or lies under
/// an envd path (including `/`), and a malformed `sizeLimit`. Both the gateway
/// at create and the controller at pod-input resolution call it, so a
/// hand-applied CR gets the same answer.
///
/// # Errors
///
/// [`InvalidVolumes`] naming the first offending volume.
pub fn validate_volumes(
    volumes: &[EmptyDirVolume],
    claims: &[VolumeClaimTemplate],
) -> Result<(), InvalidVolumes> {
    let err = |m: String| Err(InvalidVolumes(m));
    let reserved: [(&str, Vec<&str>); 2] = [
        (
            crate::ENVD_BIN_DIR,
            mount_components(crate::ENVD_BIN_DIR).unwrap_or_default(),
        ),
        (
            crate::ENVD_RUN_DIR,
            mount_components(crate::ENVD_RUN_DIR).unwrap_or_default(),
        ),
    ];
    let mut names: Vec<&str> = claims.iter().map(|c| c.metadata.name.as_str()).collect();
    names.push(crate::ENVD_BIN_VOLUME);
    let claim_paths: Vec<(String, Vec<String>)> = claims
        .iter()
        .filter_map(|c| {
            let p = vct_mount_path(c);
            let parts = mount_components(&p)?
                .into_iter()
                .map(str::to_owned)
                .collect();
            Some((p, parts))
        })
        .collect();
    let mut seen_paths: Vec<Vec<&str>> = Vec::with_capacity(volumes.len());

    for v in volumes {
        let name = v.name.as_str();
        if !is_dns1123_label(name) {
            return err(format!(
                "volume name {name:?} is not a lowercase DNS-1123 label (alphanumerics and \
                 '-', starting and ending alphanumeric, at most 63 characters)"
            ));
        }
        if names.contains(&name) {
            return err(format!(
                "volume name {name:?} is already used by another volume, a \
                 volumeClaimTemplate or envd's own volume"
            ));
        }
        names.push(name);

        let Some(parts) = mount_components(&v.mount_path) else {
            return err(format!(
                "volume {name:?}: mountPath {:?} must be an absolute path without '..'",
                v.mount_path
            ));
        };
        if let Some((path, _)) = reserved
            .iter()
            .find(|(_, r)| parts.starts_with(r) || r.starts_with(&parts))
        {
            return err(format!(
                "volume {name:?}: mountPath {:?} overlaps envd's {path}",
                v.mount_path
            ));
        }
        if seen_paths.contains(&parts) {
            return err(format!(
                "volume {name:?}: mountPath {:?} is already used by another volume",
                v.mount_path
            ));
        }
        if let Some((path, _)) = claim_paths.iter().find(|(_, c)| c.iter().eq(parts.iter())) {
            return err(format!(
                "volume {name:?}: mountPath {:?} collides with a volumeClaimTemplate \
                 mounted at {path:?}",
                v.mount_path
            ));
        }
        seen_paths.push(parts);

        if let Some(limit) = &v.empty_dir.size_limit {
            if !is_k8s_quantity(limit.as_str()) {
                return err(format!(
                    "volume {name:?}: sizeLimit {:?} is not a Kubernetes quantity",
                    limit.as_str()
                ));
            }
        }
    }
    Ok(())
}

/// How envd decides a [`ServiceSpec`] is ready (issue #64). Exactly one of
/// `unixSocket` and `tcpPort` is set.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct ServiceReady {
    /// Absolute path of a Unix socket the service listens on. Ready once a
    /// connection to it succeeds (a stale socket file does not count).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unix_socket: Option<String>,

    /// TCP port the service listens on at `127.0.0.1`. Ready once a connection
    /// succeeds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 65535))]
    pub tcp_port: Option<u16>,

    /// How long envd waits for the check to pass before it fails startup.
    /// Defaults to 60, at most 600.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 600))]
    pub timeout_seconds: Option<u32>,
}

/// A background daemon envd starts at boot, before it accepts connections, and
/// restarts with backoff when it exits (issue #64).
///
/// envd stops it with `SIGTERM` (then `SIGKILL` after a grace period) when it
/// shuts down. Its output goes to envd's log and to
/// `/var/tmp/envd/run/services/<name>.log`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServiceSpec {
    /// Unique DNS-1123 label; names the log file.
    #[schemars(regex(pattern = r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$"), length(max = 63))]
    pub name: String,

    /// Executable, resolved through `PATH` unless it contains a `/`.
    pub command: String,

    /// Arguments.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,

    /// Extra environment variables, on top of envd's own.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,

    /// User to run as. Unset runs as envd itself (root in the Docker case).
    /// Naming a user other than envd's own needs envd to be root, and the user
    /// must exist in the image. When a root envd switches to the user, the
    /// service gets that account's `HOME`, `USER` and `LOGNAME` and starts in
    /// its home directory; `env` can override those variables.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,

    /// Readiness check. Without one the service counts as ready once started.
    /// envd starts the next service only after this one is ready, and reports
    /// ready only after every check passes, so a sandbox is never handed out
    /// before, say, `/var/run/docker.sock` exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<ServiceReady>,
}

/// Most services one sandbox may declare.
pub const MAX_SERVICES: usize = 16;

/// Longest `timeoutSeconds` of a readiness check.
pub const MAX_SERVICE_READY_TIMEOUT_SECS: u32 = 600;

/// A set of [`ServiceSpec`]s envd cannot run (issue #64).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid services: {0}")]
pub struct InvalidServices(pub String);

impl PersistenceMode {
    /// Reject `services` in `snapshot` mode (issue #64). A gVisor checkpoint
    /// captures the daemons' process state, but the pause-time rootfs
    /// fingerprint (#236) assumes a quiescent filesystem, and a daemon such as
    /// dockerd keeps writing to it. In `filesystem` mode the Pod is deleted on
    /// pause and envd starts the services again on resume, which is well
    /// defined.
    ///
    /// # Errors
    ///
    /// [`InvalidServices`] when `has_services` and `self` is `Snapshot`.
    pub fn validate_services(self, has_services: bool) -> Result<(), InvalidServices> {
        if has_services && self == PersistenceMode::Snapshot {
            return Err(InvalidServices(
                "services are not allowed with persistenceMode 'snapshot': a daemon keeps \
                 writing to the rootfs the pause-time fingerprint must see quiescent. Set \
                 persistenceMode 'filesystem' (or declare volumeClaimTemplates, which implies \
                 it); envd then restarts the services on every resume."
                    .into(),
            ));
        }
        Ok(())
    }
}

/// Validate a sandbox's [`ServiceSpec`]s (issue #64): at most [`MAX_SERVICES`];
/// unique DNS-1123 names; a non-empty `command` and `user`; no NUL in any
/// string; environment names that are non-empty and have no `=`; a readiness
/// check with exactly one of an absolute `unixSocket` and a non-zero `tcpPort`,
/// and a `timeoutSeconds` of 1 to [`MAX_SERVICE_READY_TIMEOUT_SECS`]. The gateway
/// at create and the controller at pod-input resolution both call it.
///
/// # Errors
///
/// [`InvalidServices`] naming the first offending service.
pub fn validate_services(services: &[ServiceSpec]) -> Result<(), InvalidServices> {
    let err = |m: String| Err(InvalidServices(m));
    if services.len() > MAX_SERVICES {
        return err(format!(
            "at most {MAX_SERVICES} services, got {}",
            services.len()
        ));
    }
    let mut seen: Vec<&str> = Vec::with_capacity(services.len());
    for s in services {
        let name = s.name.as_str();
        if !is_dns1123_label(name) {
            return err(format!(
                "service name {name:?} is not a lowercase DNS-1123 label"
            ));
        }
        if seen.contains(&name) {
            return err(format!("service name {name:?} is used twice"));
        }
        seen.push(name);
        if s.command.trim().is_empty() {
            return err(format!("service {name:?}: command is empty"));
        }
        let strings = std::iter::once(s.command.as_str())
            .chain(s.args.iter().map(String::as_str))
            .chain(s.user.as_deref())
            .chain(s.env.iter().flat_map(|(k, v)| [k.as_str(), v.as_str()]));
        if strings.into_iter().any(|t| t.contains('\0')) {
            return err(format!("service {name:?}: a NUL byte is not allowed"));
        }
        if s.env.keys().any(|k| k.is_empty() || k.contains('=')) {
            return err(format!(
                "service {name:?}: environment names must be non-empty and have no '='"
            ));
        }
        if s.user.as_deref().is_some_and(|u| u.trim().is_empty()) {
            return err(format!("service {name:?}: user is empty"));
        }
        if let Some(r) = &s.ready {
            match (&r.unix_socket, r.tcp_port) {
                (Some(_), Some(_)) | (None, None) => {
                    return err(format!(
                        "service {name:?}: ready needs exactly one of unixSocket and tcpPort"
                    ))
                }
                (Some(p), None) if !p.starts_with('/') => {
                    return err(format!(
                        "service {name:?}: ready.unixSocket {p:?} must be an absolute path"
                    ))
                }
                (None, Some(0)) => {
                    return err(format!("service {name:?}: ready.tcpPort must not be 0"))
                }
                _ => {}
            }
            if r.timeout_seconds
                .is_some_and(|t| t == 0 || t > MAX_SERVICE_READY_TIMEOUT_SECS)
            {
                return err(format!(
                    "service {name:?}: ready.timeoutSeconds must be 1 to \
                     {MAX_SERVICE_READY_TIMEOUT_SECS}"
                ));
            }
        }
    }
    Ok(())
}

/// Platform-owner control over whether a tenant-authored `Sandbox` may
/// contribute its own [`VolumeClaimTemplate`]s on top of the ones its
/// `SandboxTemplate` defines (epic #603 Phase 5 / issue #608).
///
/// Mirrors `kubernetes-sigs/agent-sandbox`'s `volumeClaimTemplatesPolicy`. Set
/// on the [`crate::SandboxTemplateSpec`] (the platform owner's surface) and
/// enforced at the controller's pod-creation edge by
/// [`merge_volume_claim_templates`], the single place a Sandbox's explicit
/// claims meet the template baseline. Claims the policy forbids are
/// *suppressed* — dropped from the effective set and surfaced as a status
/// condition, never a hard failure — so a tenant over-reaching its grant
/// degrades to the template baseline instead of wedging the Sandbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, JsonSchema)]
pub enum VolumeClaimTemplatesPolicy {
    /// Tenant claims are ignored entirely: the effective set is exactly the
    /// template's. The safe default — a tenant cannot provision storage the
    /// platform owner did not sanction, which matters once a namespace is
    /// shared across tenants (ties into multi-namespace tenancy, #442).
    #[default]
    Disallowed,

    /// Tenant may *add* claims under names the template does not use, but may
    /// not redefine a template-owned claim. A tenant claim whose name collides
    /// with a template claim is suppressed (the template's definition wins).
    Allowed,

    /// Tenant may both add new-named claims and override template-owned claims
    /// by name. Nothing is suppressed — the most permissive grant.
    Overrides,
}

/// Why a tenant-supplied [`VolumeClaimTemplate`] was dropped from the effective
/// set by [`merge_volume_claim_templates`] (issue #608).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VctSuppressionReason {
    /// The template's policy is [`VolumeClaimTemplatesPolicy::Disallowed`]: no
    /// tenant claims are honored at all.
    PolicyDisallowed,

    /// Policy is [`VolumeClaimTemplatesPolicy::Allowed`] and the tenant claim's
    /// name collides with a template-owned claim it is not permitted to
    /// override.
    OverrideForbidden,
}

impl VctSuppressionReason {
    /// Stable machine-readable label for the status-condition message and for
    /// log/metric attribution. Kept distinct from the `Display`/`Debug` form so
    /// downstream string-matching never breaks if the doc comments change.
    pub const fn label(self) -> &'static str {
        match self {
            Self::PolicyDisallowed => "PolicyDisallowed",
            Self::OverrideForbidden => "OverrideForbidden",
        }
    }
}

/// One tenant claim that [`merge_volume_claim_templates`] suppressed, paired
/// with the reason — the raw material for the `VolumeClaimTemplatesPolicy`
/// status condition the controller stamps (issue #608).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VctSuppression {
    /// The suppressed claim's [`VolumeClaimTemplateMetadata::name`].
    pub name: String,
    /// Why it was dropped.
    pub reason: VctSuppressionReason,
}

/// Outcome of merging a Sandbox's explicit claims onto its template baseline
/// under a [`VolumeClaimTemplatesPolicy`] (issue #608).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VctMergeOutcome {
    /// The claims the controller will actually provision, in a deterministic
    /// order: template claims first (in template order, keeping their
    /// position), then any tenant additions the policy admitted (in tenant
    /// order). Under [`VolumeClaimTemplatesPolicy::Overrides`] a tenant claim
    /// that overrides a template-owned claim keeps the template claim's
    /// *position* but carries the tenant's spec.
    pub effective: Vec<VolumeClaimTemplate>,

    /// Tenant claims the policy dropped, for the status condition. Empty on the
    /// permissive paths (`Overrides`, or any policy when the tenant supplied
    /// nothing).
    pub suppressed: Vec<VctSuppression>,
}

/// Merge a Sandbox's explicit [`VolumeClaimTemplate`]s onto the template
/// baseline under the given [`VolumeClaimTemplatesPolicy`] (issue #608).
///
/// This is the policy choke point — the controller calls it at the single edge
/// (`resolve_pod_inputs`) where a Sandbox's claims meet its template's, so
/// cold-start, warm-pool, and hand-applied-CR paths all enforce the same rule.
/// It never errors: a forbidden tenant claim is recorded in
/// [`VctMergeOutcome::suppressed`] (for a status condition) and the effective
/// set degrades to what the policy permits, so an over-reaching tenant gets the
/// template baseline rather than a wedged Sandbox.
///
/// The result is deterministic regardless of map iteration order: template
/// claims hold their input positions and admitted tenant additions append in
/// tenant order. Duplicate names *within* the tenant list collapse the same way
/// a tenant-vs-template collision does (second occurrence suppressed under
/// `Allowed`, last-wins under `Overrides`), which keeps the materialized PVC
/// set free of the duplicate volume names Kubernetes would otherwise reject.
///
/// # Examples
///
/// ```
/// use sandbawks_types::{
///     merge_volume_claim_templates, VolumeClaimSpec, VolumeClaimTemplate,
///     VolumeClaimTemplateMetadata, VolumeClaimTemplatesPolicy,
/// };
///
/// fn vct(name: &str) -> VolumeClaimTemplate {
///     VolumeClaimTemplate {
///         metadata: VolumeClaimTemplateMetadata { name: name.into(), ..Default::default() },
///         spec: VolumeClaimSpec {
///             storage: "1Gi".parse().unwrap(),
///             access_modes: vec![],
///             storage_class_name: None,
///             volume_mode: None,
///         },
///     }
/// }
///
/// // Disallowed (the default): the tenant's `cache` claim is dropped.
/// let out = merge_volume_claim_templates(
///     &[vct("workspace")],
///     &[vct("cache")],
///     VolumeClaimTemplatesPolicy::Disallowed,
/// );
/// assert_eq!(out.effective.len(), 1);
/// assert_eq!(out.suppressed.len(), 1);
/// ```
pub fn merge_volume_claim_templates(
    template_vcts: &[VolumeClaimTemplate],
    tenant_vcts: &[VolumeClaimTemplate],
    policy: VolumeClaimTemplatesPolicy,
) -> VctMergeOutcome {
    // Template claims are the baseline and keep their order/position. Clone them
    // once into the effective set; index by name so a tenant claim can either
    // collide (Allowed), replace in place (Overrides), or extend (both) in O(1).
    let mut effective: Vec<VolumeClaimTemplate> = template_vcts.to_vec();
    let mut position: HashMap<&str, usize> = template_vcts
        .iter()
        .enumerate()
        .map(|(i, v)| (v.metadata.name.as_str(), i))
        .collect();
    let mut suppressed = Vec::new();

    for tenant in tenant_vcts {
        let name = tenant.metadata.name.as_str();
        match policy {
            // No tenant claim is honored — record each as suppressed so the
            // condition message can name what was dropped.
            VolumeClaimTemplatesPolicy::Disallowed => suppressed.push(VctSuppression {
                name: name.to_owned(),
                reason: VctSuppressionReason::PolicyDisallowed,
            }),
            // Additions allowed, redefinitions are not. `contains_key` (rather
            // than `get`) keeps the immutable borrow off the mutating arm.
            VolumeClaimTemplatesPolicy::Allowed => {
                if position.contains_key(name) {
                    suppressed.push(VctSuppression {
                        name: name.to_owned(),
                        reason: VctSuppressionReason::OverrideForbidden,
                    });
                } else {
                    position.insert(name, effective.len());
                    effective.push(tenant.clone());
                }
            }
            // Override-by-name in place (preserving position) or append a new
            // claim. `pos` is copied out, so the borrow ends before the push.
            VolumeClaimTemplatesPolicy::Overrides => {
                if let Some(&pos) = position.get(name) {
                    effective[pos] = tenant.clone();
                } else {
                    position.insert(name, effective.len());
                    effective.push(tenant.clone());
                }
            }
        }
    }

    VctMergeOutcome {
        effective,
        suppressed,
    }
}

/// Lifecycle phase. See spec §5 for transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize, JsonSchema)]
pub enum SandboxPhase {
    #[default]
    Creating,
    Running,
    Pausing,
    Paused,
    Resuming,
    Terminating,
    Failed,
}

/// Observed state of a Sandbox, written by the controller.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SandboxStatus {
    #[serde(default)]
    pub phase: SandboxPhase,

    /// Node currently hosting the sandbox Pod (None when Paused or
    /// Creating before scheduling).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub assigned_node: Option<String>,

    /// Reference to the backing Pod, if any.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub pod_ref: Option<String>,

    /// UID stamped onto the Pod by the kube API server (mirrored from
    /// `Pod.metadata.uid` once the controller observes the Pod). Lets
    /// the gateway disambiguate Pods if the CR name is reused.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub pod_uid: Option<String>,

    /// `host:port` of the in-sandbox envd agent when running.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub envd_address: Option<String>,

    /// S3 URL of the snapshot when Paused.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub snapshot_ref: Option<String>,

    /// Aggregate sha256 of the snapshot referenced by `snapshot_ref`.
    /// Folded in from the completing Pause `SnapshotJob`'s
    /// `status.manifest.sha256` so the controller has a stable
    /// fingerprint to commit to when dispatching the next Resume job
    /// (issue #171 hardening — binds the snapshot URL to a value the
    /// node DaemonSet can cross-check against the re-fetched manifest).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub snapshot_sha256: Option<String>,

    /// sha256 of the node-staged envd binary the snapshot referenced by
    /// `snapshot_ref` was checkpointed against. Folded in from the
    /// completing Pause `SnapshotJob`'s `status.manifest.envd_sha256` so
    /// the controller has a stable value to commit when dispatching the
    /// next Resume/Stage job (issue #278 hardening — binds the envd
    /// dimension to a value the node DaemonSet cross-checks against the
    /// re-fetched manifest before `verify_envd_digest`, mirroring
    /// `snapshot_sha256` / issue #171 for the aggregate digest).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub snapshot_envd_sha256: Option<String>,

    /// Host `runsc` (gVisor) release token the snapshot referenced by
    /// `snapshot_ref` was checkpointed against (e.g. `release-20260525.0`).
    /// Folded in from the completing Pause `SnapshotJob`'s
    /// `status.manifest.runsc_version` (#545, Capability B).
    ///
    /// gVisor checkpoint/restore requires the *exact* same runsc build on
    /// both ends, so on the next Resume the controller constrains the
    /// restore Pod's `nodeAffinity` to nodes advertising this version via
    /// [`crate::RUNSC_VERSION_LABEL`]. A mismatched fleet then leaves the
    /// restore Pod `Pending` (diagnosable, recoverable) instead of
    /// crash-looping `runsc restore` with a fatal version mismatch.
    ///
    /// `None` for Sandboxes paused before this field existed and for a
    /// pause whose node could not read its host runsc version; the restore
    /// gate then degrades to envd-staged affinity only, matching the
    /// pre-#545 ungated placement.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub snapshot_runsc_version: Option<String>,

    /// Name of the in-flight `SnapshotJob` CR driving the current
    /// pause or resume, when one exists. Cleared by the controller
    /// when the job reaches a terminal phase.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub snapshot_job_ref: Option<String>,

    /// Local filesystem path on the staging node where a `Stage`
    /// `SnapshotJob` materialized the snapshot's parts, copied from the
    /// completing job's [`crate::SnapshotJobStatus::local_path`] (Plan 07
    /// T9). The controller threads this into the restore Pod's
    /// `io.sandbawks/restore-image-path` annotation so the
    /// `containerd-shim` performs a start-time `runsc restore` from it —
    /// the sandbox is born restored rather than restored after boot.
    /// Set on the `(Resuming, StageComplete)` edge and consumed by
    /// `Action::CreateRestorePod`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub restore_staging_path: Option<String>,

    /// Number of times the controller has (re)created the restore Pod for
    /// the *current* resume, used by the bounded `Resuming` recovery loop
    /// (epic #484). A fresh `Paused → Resuming` transition resets this to
    /// `0`; each `RestorePodLost` recovery increments it. Once it exceeds
    /// `RESUME_MAX_RESTARTS` the controller folds the Sandbox to `Failed`
    /// with [`crate::FailureReason`]`::ResumeExhausted` rather than retrying
    /// forever (the `resumingforever` hang this epic fixes).
    ///
    /// `u32`, not `Option<u32>`: the count is meaningful (and zero) the
    /// moment a Sandbox enters `Resuming`, so a sentinel "unset" state
    /// would be indistinguishable from "no restarts yet". `#[serde(default)]`
    /// makes a `SandboxStatus` deserialized from an older controller's CR
    /// (which never wrote the field) read back as `0`.
    #[serde(default)]
    pub resume_restart_count: u32,

    /// RFC 3339 timestamp of the most recent restore-Pod (re)creation
    /// attempt for the current resume — the anchor the recovery loop's
    /// capped exponential backoff measures its delay from (epic #484), and
    /// an observability breadcrumb for how long a `Resuming` Sandbox has
    /// been retrying. `None` until the first attempt is stamped.
    ///
    /// Stored as an RFC 3339 string to match the sibling
    /// [`Self::last_transition_time`] / [`Self::last_activity_timestamp`]
    /// convention (the controller parses it back via
    /// `DateTime::parse_from_rfc3339`) rather than a typed `Time`, so all
    /// status timestamps round-trip through one code path.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub resume_last_attempt: Option<String>,

    /// RFC 3339 instant the controller first saw the current resume Pod bound
    /// to a node (issue #113). The readiness deadline
    /// (`controller.restore.readyDeadlineSeconds`) measures from it, so time
    /// spent unbound (capacity wait, eviction grace) never counts against it;
    /// the schedule deadline bounds that time. `None` until the Pod is seen
    /// bound, and for resumes written by a controller predating this field,
    /// in which case the deadline measures from
    /// [`Self::resume_last_attempt`]. Cleared whenever
    /// [`Self::resume_last_attempt`] is re-stamped, on promotion to `Running`
    /// and on re-park.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub resume_bound_at: Option<String>,

    /// Number of times the controller has re-dispatched the pause checkpoint
    /// for the *current* `Pausing` cycle, used by the bounded pause-checkpoint
    /// retry loop (issue #510, tier 1). A fresh `Running → Pausing` transition
    /// resets this to `0`; each `PauseRetry` recovery increments it. Once it
    /// reaches `PAUSE_MAX_RETRIES` the controller folds the Sandbox to `Failed`
    /// with [`crate::FailureReason`]`::PauseCheckpointFailed` instead of
    /// retrying forever — but, unlike a genuine create/terminate failure, that
    /// fold stays *recoverable* (see [`Self::failure_reason`]).
    ///
    /// `u32`, not `Option<u32>`, for the same reason as
    /// [`Self::resume_restart_count`]: the count is meaningful (and zero) the
    /// moment a Sandbox enters `Pausing`. `#[serde(default)]` makes a
    /// `SandboxStatus` deserialized from an older controller's CR read back as
    /// `0`.
    #[serde(default)]
    pub pause_restart_count: u32,

    /// RFC 3339 timestamp of the most recent pause-checkpoint (re)dispatch for
    /// the current `Pausing` cycle — the anchor the tier-1 retry loop's capped
    /// exponential backoff measures from (issue #510). `None` until the first
    /// attempt is stamped. Stored as an RFC 3339 string to match the sibling
    /// [`Self::resume_last_attempt`] convention.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub pause_last_attempt: Option<String>,

    /// Stable [`crate::FailureReason`] label of the fold that last drove this
    /// Sandbox into `phase=Failed` (issue #510). Distinguishes the
    /// *recoverable* pause-checkpoint failure class
    /// (`pause_checkpoint_failed`) — where the workload Pod may still be alive
    /// and the checkpoint simply did not happen — from genuinely terminal
    /// create/terminate failures, so the controller's `Failed`-phase recovery
    /// probe can scope its retry/recover/GC behavior to the former and leave
    /// the latter terminal. `None` for a Sandbox that has never folded to
    /// `Failed` (and for CRs written by a controller predating this field).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub failure_reason: Option<String>,

    /// RFC 3339 timestamp the Sandbox most recently entered `phase=Failed`
    /// (issue #510) — the anchor the tier-3 grace-period GC measures from when
    /// deciding whether an orphaned-but-unreachable Pod has been stuck long
    /// enough to reclaim. Stamped alongside [`Self::failure_reason`] at every
    /// `Failed` fold; cleared when a recoverable Sandbox is recovered back to
    /// `Running`. Stored as an RFC 3339 string to match the sibling timestamp
    /// fields. `None` until the first fold.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub failed_at: Option<String>,

    /// RFC 3339 timestamp of the last phase transition.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub last_transition_time: Option<String>,

    /// RFC 3339 timestamp of the last observed client activity against the
    /// sandbox (issue #481). The API gateway stamps this (throttled) on
    /// every proxied envd request — filesystem, process, exec/pty streams —
    /// so the controller can treat `spec.timeoutSeconds` as an *idle*
    /// window rather than an absolute deadline: a `Running` sandbox is
    /// auto-paused / auto-terminated only once `now - lastActivityTimestamp`
    /// exceeds the window, not once `creationTimestamp + timeoutSeconds`
    /// elapses regardless of use.
    ///
    /// `None` means "no activity stamped yet"; the controller then falls
    /// back to `creationTimestamp` as the idle baseline so a
    /// freshly-claimed-but-untouched sandbox still ages out (no regression
    /// for abandoned claims). Stored as an RFC 3339 string to match the
    /// sibling [`Self::last_transition_time`] convention (the controller
    /// parses it back via `DateTime::parse_from_rfc3339`).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub last_activity_timestamp: Option<String>,

    /// Projection of the backing Pod's observed phase while the Sandbox is
    /// not yet serving envd, written by the controller for the API gateway's
    /// "still starting / not ready yet" notice (issue #625).
    ///
    /// The gateway watches `Sandbox` CRs but deliberately holds no pod-read
    /// RBAC (#442), so it cannot inspect the Pod itself. The controller —
    /// which already observes the Pod every reconcile — distills the
    /// pod-level signal the gateway needs to turn a tool call racing a
    /// not-yet-ready sandbox into an actionable notice (and to tell a
    /// transient "still starting, retry shortly" apart from a stuck
    /// `ImagePullBackOff` / `CrashLoopBackOff` that will not recover without
    /// intervention).
    ///
    /// `None` once envd is serving (the gateway routes normally and never
    /// consults it) and for CRs written by a controller predating this field.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub pod_status: Option<PodStatusSummary>,

    /// RFC 3339 instant the controller last re-parked this sandbox because its
    /// resume Pod could not be scheduled (resume-unschedulable design A4).
    ///
    /// While this is at or after [`Self::last_activity_timestamp`] the
    /// controller withholds a new resume, so a `desiredPhase=Running` sandbox
    /// doesn't loop through resumes that can't be placed. The API gateway's
    /// `/connect` stamps fresher activity, which allows exactly one new attempt.
    /// Cleared when a resume reaches `Running`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub resume_parked_at: Option<String>,

    /// Name of the warm-pool member the controller deleted to free capacity
    /// for this sandbox's resume (resume-unschedulable design B3).
    ///
    /// Informational: it shows operators which member made room. The
    /// controller doesn't read it; it holds further evictions while any pool
    /// member is terminating. Cleared on promotion to `Running` and on re-park.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub capacity_evicted_member: Option<String>,

    /// Free-form conditions in the conventional Kubernetes style.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<SandboxCondition>,
}

/// Condition type set to `"True"` when a resume was abandoned because no node
/// had capacity for the resume Pod and the sandbox went back to `Paused`
/// (resume-unschedulable design A4). Flipped to `"False"` on the next
/// successful promotion to `Running`.
pub const RESUME_BLOCKED_CONDITION: &str = "ResumeBlocked";

/// Condition type set to `"True"` while a resume Pod is `Unschedulable` and the
/// controller is trying to free capacity for it (design A3 and B). The owning
/// warm pool holds its refills while any sandbox it owns carries this
/// condition (design B4).
pub const AWAITING_CAPACITY_CONDITION: &str = "AwaitingCapacity";

/// Condition reason used on [`RESUME_BLOCKED_CONDITION`] and
/// [`AWAITING_CAPACITY_CONDITION`] when the scheduler reports no capacity.
pub const INSUFFICIENT_CAPACITY_REASON: &str = "InsufficientCapacity";

impl SandboxStatus {
    /// Whether `conditions` holds a condition of type `kind` with status
    /// `"True"`.
    ///
    /// The controller never removes a condition. It "clears" one by flipping
    /// its status to `"False"`, because an empty `conditions` array is skipped
    /// when serialized and a merge patch would then leave the old entries in
    /// place. So checking only for presence would be wrong.
    ///
    /// # Parameters
    ///
    /// - `kind`: the condition type to look up, for example
    ///   [`RESUME_BLOCKED_CONDITION`].
    ///
    /// # Returns
    ///
    /// `true` only when a condition of that type exists with status `"True"`.
    pub fn condition_is_true(&self, kind: &str) -> bool {
        self.conditions
            .iter()
            .any(|c| c.kind == kind && c.status == "True")
    }
}

/// Distilled projection of the backing Pod's observed phase, written by the
/// controller into [`SandboxStatus::pod_status`] (issue #625).
///
/// Built from `Pod.status.phase` plus the dominant blocking container
/// `reason`, this is the minimal pod-level signal the API gateway needs to
/// surface an actionable notice on per-sandbox tool calls that race a Pod
/// which is not yet serving envd — without the gateway needing pod-read RBAC
/// of its own.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PodStatusSummary {
    /// `Pod.status.phase` verbatim — `Pending` / `Running` / `Succeeded` /
    /// `Failed` / `Unknown`. `Unknown` when the kubelet has not reported a
    /// phase yet (the Pod exists but has no `status.phase`).
    pub phase: String,

    /// The most significant container *waiting* or *terminated* reason that
    /// is blocking the Pod from serving, when one exists — e.g.
    /// `ImagePullBackOff`, `ErrImagePull`, `CrashLoopBackOff`,
    /// `CreateContainerError`, `RunContainerError`. `None` while the Pod is
    /// merely scheduling / pulling with no error reported yet (a healthy,
    /// still-progressing cold start or restore).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub reason: Option<String>,

    /// Human-readable detail accompanying [`Self::reason`] — the kubelet's
    /// container `state.waiting.message` / `state.terminated.message` — when
    /// present. Carried verbatim into the gateway notice so the LLM driving a
    /// harness sees the concrete cause (e.g. the unpullable image ref).
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub message: Option<String>,
}

/// Conventional Kubernetes-style status condition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SandboxCondition {
    #[serde(rename = "type")]
    pub kind: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub last_transition_time: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::{
        is_kata_runtime_class, merge_volume_claim_templates, PersistenceMode,
        UnsupportedPersistenceMode, VctSuppressionReason, VolumeClaimSpec, VolumeClaimTemplate,
        VolumeClaimTemplateMetadata, VolumeClaimTemplatesPolicy,
    };
    use super::{validate_services, ServiceReady, ServiceSpec, MAX_SERVICES};
    use std::collections::BTreeMap;

    /// Build a minimal claim with `name` and a `storage` size, so tests can
    /// assert the merge picked the *template's* vs the *tenant's* spec by size.
    fn vct(name: &str, storage: &str) -> VolumeClaimTemplate {
        VolumeClaimTemplate {
            metadata: VolumeClaimTemplateMetadata {
                name: name.to_owned(),
                ..Default::default()
            },
            spec: VolumeClaimSpec {
                storage: storage.parse().expect("valid quantity"),
                access_modes: Vec::new(),
                storage_class_name: None,
                volume_mode: None,
            },
        }
    }

    fn names(vcts: &[VolumeClaimTemplate]) -> Vec<&str> {
        vcts.iter().map(|v| v.metadata.name.as_str()).collect()
    }

    #[test]
    fn pod_security_context_serializes_camel_case_and_omits_empty() {
        use super::PodSecurityContext;

        // A fsGroup-only context: camelCase key, and every unset Option /
        // empty Vec is omitted from the wire form.
        let sc = PodSecurityContext {
            fs_group: Some(1000),
            ..Default::default()
        };
        let json = serde_json::to_value(&sc).expect("serialize");
        assert_eq!(json, serde_json::json!({ "fsGroup": 1000 }));

        // Full round-trip preserves every field with camelCase keys.
        let full = PodSecurityContext {
            fs_group: Some(1000),
            run_as_user: Some(1001),
            run_as_group: Some(1002),
            run_as_non_root: Some(true),
            fs_group_change_policy: Some("OnRootMismatch".into()),
            supplemental_groups: vec![2000, 3000],
        };
        let round: PodSecurityContext =
            serde_json::from_value(serde_json::to_value(&full).expect("serialize"))
                .expect("deserialize");
        assert_eq!(round, full);
    }

    #[test]
    fn resume_mode_inherits_the_template_and_admitted_claims() {
        let mut spec: super::SandboxSpec = serde_json::from_value(serde_json::json!({
            "templateRef": "local", "resources": {"cpu": "1", "memory": "1Gi"}, "timeoutSeconds": 300
        })).expect("valid sandbox spec");
        let mut template: crate::SandboxTemplateSpec = serde_json::from_value(serde_json::json!({
            "image": "local", "defaultRuntimeClass": "gvisor", "defaultTimeoutSeconds": 300,
            "defaultResources": {"cpu": "1", "memory": "1Gi"}
        }))
        .expect("valid template spec");
        spec.volume_claim_templates = Some(vec![vct("data", "1Gi")]);
        assert_eq!(spec.resume_mode(&template), PersistenceMode::Snapshot);
        template.volume_claim_templates_policy = Some(VolumeClaimTemplatesPolicy::Allowed);
        assert_eq!(spec.resume_mode(&template), PersistenceMode::Filesystem);
        template.persistence_mode = Some(PersistenceMode::Snapshot);
        assert_eq!(spec.resume_mode(&template), PersistenceMode::Snapshot);
        spec.persistence_mode = Some(PersistenceMode::Filesystem);
        assert_eq!(spec.resume_mode(&template), PersistenceMode::Filesystem);
    }

    #[test]
    fn policy_default_is_disallowed() {
        assert_eq!(
            VolumeClaimTemplatesPolicy::default(),
            VolumeClaimTemplatesPolicy::Disallowed
        );
    }

    #[test]
    fn disallowed_keeps_only_template_claims_and_suppresses_tenant() {
        let template = [vct("workspace", "10Gi")];
        let tenant = [vct("cache", "1Gi"), vct("scratch", "2Gi")];
        let out = merge_volume_claim_templates(
            &template,
            &tenant,
            VolumeClaimTemplatesPolicy::Disallowed,
        );
        // Effective set is exactly the template's — no tenant claim survives.
        assert_eq!(names(&out.effective), ["workspace"]);
        // Both tenant claims recorded as suppressed for the status condition.
        assert_eq!(out.suppressed.len(), 2);
        assert!(out
            .suppressed
            .iter()
            .all(|s| s.reason == VctSuppressionReason::PolicyDisallowed));
        assert_eq!(
            names(&out.effective).len() + out.suppressed.len(),
            template.len() + tenant.len()
        );
    }

    #[test]
    fn allowed_admits_new_names_but_forbids_overrides() {
        let template = [vct("workspace", "10Gi")];
        // `cache` is a new name (admitted); `workspace` collides (suppressed).
        let tenant = [vct("cache", "1Gi"), vct("workspace", "99Gi")];
        let out =
            merge_volume_claim_templates(&template, &tenant, VolumeClaimTemplatesPolicy::Allowed);
        // Template first (unchanged spec), then the admitted tenant addition.
        assert_eq!(names(&out.effective), ["workspace", "cache"]);
        assert_eq!(
            out.effective[0].spec.storage.as_str(),
            "10Gi",
            "template `workspace` must not be overridden under Allowed"
        );
        assert_eq!(out.suppressed.len(), 1);
        assert_eq!(out.suppressed[0].name, "workspace");
        assert_eq!(
            out.suppressed[0].reason,
            VctSuppressionReason::OverrideForbidden
        );
    }

    #[test]
    fn overrides_replaces_in_place_and_appends() {
        let template = [vct("workspace", "10Gi"), vct("data", "5Gi")];
        // Override `workspace` by name, add a new `cache`.
        let tenant = [vct("workspace", "99Gi"), vct("cache", "1Gi")];
        let out =
            merge_volume_claim_templates(&template, &tenant, VolumeClaimTemplatesPolicy::Overrides);
        // `workspace` keeps its leading position but carries the tenant's spec;
        // `data` untouched; `cache` appended. Nothing suppressed.
        assert_eq!(names(&out.effective), ["workspace", "data", "cache"]);
        assert_eq!(out.effective[0].spec.storage.as_str(), "99Gi");
        assert_eq!(out.effective[1].spec.storage.as_str(), "5Gi");
        assert!(out.suppressed.is_empty());
    }

    #[test]
    fn empty_tenant_list_never_suppresses_under_any_policy() {
        let template = [vct("workspace", "10Gi")];
        for policy in [
            VolumeClaimTemplatesPolicy::Disallowed,
            VolumeClaimTemplatesPolicy::Allowed,
            VolumeClaimTemplatesPolicy::Overrides,
        ] {
            let out = merge_volume_claim_templates(&template, &[], policy);
            assert_eq!(names(&out.effective), ["workspace"]);
            assert!(out.suppressed.is_empty(), "{policy:?} suppressed nothing");
        }
    }

    #[test]
    fn duplicate_tenant_names_collapse_to_one_volume() {
        // Two tenant claims share a new name. Kubernetes would reject duplicate
        // volume names, so the merge must not emit both.
        let tenant = [vct("cache", "1Gi"), vct("cache", "2Gi")];
        let allowed =
            merge_volume_claim_templates(&[], &tenant, VolumeClaimTemplatesPolicy::Allowed);
        // First admitted, second suppressed as a redefinition.
        assert_eq!(names(&allowed.effective), ["cache"]);
        assert_eq!(allowed.effective[0].spec.storage.as_str(), "1Gi");
        assert_eq!(allowed.suppressed.len(), 1);

        let overrides =
            merge_volume_claim_templates(&[], &tenant, VolumeClaimTemplatesPolicy::Overrides);
        // Last-wins, single volume, nothing suppressed.
        assert_eq!(names(&overrides.effective), ["cache"]);
        assert_eq!(overrides.effective[0].spec.storage.as_str(), "2Gi");
        assert!(overrides.suppressed.is_empty());
    }

    fn svc(name: &str) -> ServiceSpec {
        ServiceSpec {
            name: name.into(),
            command: "dockerd".into(),
            args: vec![],
            env: BTreeMap::new(),
            user: None,
            ready: None,
        }
    }

    #[test]
    fn services_validation() {
        let sock = |p: &str| ServiceReady {
            unix_socket: Some(p.into()),
            ..Default::default()
        };
        let mut ok = svc("dockerd");
        ok.user = Some("root".into());
        ok.ready = Some(sock("/var/run/docker.sock"));
        assert!(validate_services(&[ok.clone(), svc("other")]).is_ok());
        assert!(validate_services(&[]).is_ok());

        let bad = |f: &dyn Fn(&mut ServiceSpec)| {
            let mut s = ok.clone();
            f(&mut s);
            validate_services(&[s]).unwrap_err().to_string()
        };
        assert!(bad(&|s| s.name = "Docker_D".into()).contains("DNS-1123"));
        assert!(bad(&|s| s.command = "  ".into()).contains("command"));
        assert!(bad(&|s| s.args = vec!["a\0b".into()]).contains("NUL"));
        assert!(bad(&|s| {
            s.env.insert("A=B".into(), "x".into());
        })
        .contains("environment"));
        assert!(bad(&|s| s.user = Some(" ".into())).contains("user"));
        assert!(bad(&|s| s.ready = Some(ServiceReady::default())).contains("exactly one"));
        assert!(bad(&|s| {
            s.ready = Some(ServiceReady {
                tcp_port: Some(80),
                ..sock("/x")
            })
        })
        .contains("exactly one"));
        assert!(bad(&|s| s.ready = Some(sock("relative.sock"))).contains("absolute"));
        assert!(bad(&|s| {
            s.ready = Some(ServiceReady {
                tcp_port: Some(0),
                ..Default::default()
            })
        })
        .contains("tcpPort"));
        assert!(bad(&|s| {
            s.ready = Some(ServiceReady {
                timeout_seconds: Some(601),
                ..sock("/x")
            })
        })
        .contains("timeoutSeconds"));
        let dup = validate_services(&[svc("a"), svc("a")]).unwrap_err();
        assert!(dup.to_string().contains("twice"));
        let many: Vec<_> = (0..=MAX_SERVICES).map(|i| svc(&format!("s{i}"))).collect();
        assert!(validate_services(&many).is_err());
    }

    #[test]
    fn services_need_filesystem_persistence() {
        use PersistenceMode::{Filesystem, Snapshot};
        assert!(Snapshot.validate_services(true).is_err());
        assert!(Snapshot.validate_services(false).is_ok());
        assert!(Filesystem.validate_services(true).is_ok());
    }

    #[test]
    fn services_serialize_camel_case_and_omit_empty() {
        let mut s = svc("dockerd");
        s.ready = Some(ServiceReady {
            unix_socket: Some("/var/run/docker.sock".into()),
            tcp_port: None,
            timeout_seconds: Some(30),
        });
        let v = serde_json::to_value(&s).unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "name": "dockerd",
                "command": "dockerd",
                "ready": {"unixSocket": "/var/run/docker.sock", "timeoutSeconds": 30}
            })
        );
        assert_eq!(serde_json::from_value::<ServiceSpec>(v).unwrap(), s);
    }

    #[test]
    fn container_security_context_gated_on_kata() {
        use super::{
            ContainerCapabilities, ContainerSecurityContext, UnsupportedContainerSecurityContext,
        };
        let caps = |add: &[&str]| ContainerSecurityContext {
            capabilities: Some(ContainerCapabilities {
                add: add.iter().map(|s| (*s).to_owned()).collect(),
                drop: vec!["ALL".into()],
            }),
            ..Default::default()
        };
        let privileged = ContainerSecurityContext {
            privileged: Some(true),
            ..Default::default()
        };
        // Kata allows everything.
        assert!(privileged
            .validate_for_runtime_class(Some("kata-qemu"))
            .is_ok());
        assert!(caps(&["SYS_ADMIN", "NET_ADMIN"])
            .validate_for_runtime_class(Some("kata"))
            .is_ok());
        // Elsewhere privileged and non-default adds are rejected.
        for class in [None, Some("gvisor"), Some("runc")] {
            assert!(matches!(
                privileged.validate_for_runtime_class(class),
                Err(UnsupportedContainerSecurityContext::PrivilegedOnNonKata { .. })
            ));
            assert!(matches!(
                caps(&["NET_ADMIN"]).validate_for_runtime_class(class),
                Err(UnsupportedContainerSecurityContext::CapabilitiesOnNonKata { .. })
            ));
        }
        // Docker-default adds (any case, CAP_ prefix), drops, privileged:false
        // and allowPrivilegeEscalation are fine everywhere.
        assert!(caps(&["chown", "CAP_NET_RAW", "KILL"])
            .validate_for_runtime_class(None)
            .is_ok());
        let benign = ContainerSecurityContext {
            privileged: Some(false),
            allow_privilege_escalation: Some(true),
            ..Default::default()
        };
        assert!(benign.validate_for_runtime_class(Some("gvisor")).is_ok());
        let err = caps(&["SYS_ADMIN", "CHOWN"])
            .validate_for_runtime_class(Some("gvisor"))
            .unwrap_err();
        assert_eq!(
            err,
            UnsupportedContainerSecurityContext::CapabilitiesOnNonKata {
                capabilities: vec!["SYS_ADMIN".into()],
                runtime_class: "gvisor".into(),
            }
        );
    }

    fn dir(name: &str, path: &str) -> super::EmptyDirVolume {
        super::EmptyDirVolume {
            name: name.into(),
            mount_path: path.into(),
            empty_dir: super::EmptyDirSource::default(),
        }
    }

    #[test]
    fn volumes_accept_docker_memory_volume_and_roundtrip() {
        let json = r#"{"name":"docker","mountPath":"/var/lib/docker",
            "emptyDir":{"medium":"Memory","sizeLimit":"4Gi"}}"#;
        let v: super::EmptyDirVolume = serde_json::from_str(json).expect("parses");
        assert_eq!(v.empty_dir.medium, Some(super::EmptyDirMedium::Memory));
        assert_eq!(
            v.empty_dir.size_limit.as_ref().map(|q| q.as_str()),
            Some("4Gi")
        );
        super::validate_volumes(std::slice::from_ref(&v), &[vct("workspace", "1Gi")])
            .expect("valid");
        let back: super::EmptyDirVolume =
            serde_json::from_str(&serde_json::to_string(&v).unwrap()).unwrap();
        assert_eq!(back, v);
        // `emptyDir` may be omitted: a node-disk emptyDir.
        let bare: super::EmptyDirVolume =
            serde_json::from_str(r#"{"name":"scratch","mountPath":"/scratch"}"#).unwrap();
        assert_eq!(bare.empty_dir, super::EmptyDirSource::default());
    }

    #[test]
    fn volumes_rejected_in_snapshot_mode_only() {
        use super::PersistenceMode::{Filesystem, Snapshot};
        assert!(Snapshot.validate_volumes(true).is_err());
        assert!(Snapshot.validate_volumes(false).is_ok());
        assert!(Filesystem.validate_volumes(true).is_ok());
    }

    #[test]
    fn volumes_reject_bad_names_and_paths() {
        let bad = |vols: Vec<super::EmptyDirVolume>, claims: &[VolumeClaimTemplate]| {
            super::validate_volumes(&vols, claims)
                .expect_err("must be rejected")
                .0
        };
        assert!(bad(vec![dir("Bad_Name", "/a")], &[]).contains("DNS-1123"));
        assert!(bad(vec![dir("a", "/x"), dir("a", "/y")], &[]).contains("already used"));
        assert!(
            bad(vec![dir("workspace", "/x")], &[vct("workspace", "1Gi")]).contains("already used")
        );
        assert!(bad(vec![dir("sandbawks-envd-bin", "/x")], &[]).contains("already used"));
        assert!(bad(vec![dir("a", "relative")], &[]).contains("absolute"));
        assert!(bad(vec![dir("a", "/x/../etc")], &[]).contains("absolute"));
        assert!(bad(vec![dir("a", "/x"), dir("b", "/x/")], &[]).contains("another volume"));
        // `/workspace` is the default mount path of the claim named `workspace`.
        assert!(
            bad(vec![dir("a", "/workspace")], &[vct("workspace", "1Gi")])
                .contains("volumeClaimTemplate")
        );
        // envd's own paths: equal, under, and an ancestor (including `/`).
        for p in [
            "/sandbawks/bin",
            "/sandbawks/bin/x",
            "/sandbawks",
            "/",
            "/var/tmp/envd/run",
            "/var/tmp",
        ] {
            assert!(bad(vec![dir("a", p)], &[]).contains("envd"), "{p}");
        }
        let limit = |q: &str| {
            let mut v = dir("a", "/x");
            // `ResourceQuantity` deserializes any string, so `4Bananas` is representable.
            v.empty_dir.size_limit = Some(serde_json::from_value(q.into()).unwrap());
            super::validate_volumes(&[v], &[])
        };
        for ok in [
            "4Gi", "512Mi", "1e9", "12E-3", "1.5G", "100", ".5", "1.", "+4Gi", "3E", "250m",
        ] {
            assert!(limit(ok).is_ok(), "{ok} should be accepted");
        }
        for bad in [
            "4Bananas", "", "Gi", "-4Gi", "1e", "1e+", "4gi", "1.2.3", "4 Gi", "1ee9", "0x10",
        ] {
            assert!(limit(bad).is_err(), "{bad:?} should be rejected");
        }
    }

    #[test]
    fn container_security_context_serializes_camel_case_and_omits_empty() {
        use super::{ContainerCapabilities, ContainerSecurityContext};
        assert_eq!(
            serde_json::to_value(ContainerSecurityContext::default()).unwrap(),
            serde_json::json!({})
        );
        let sc = ContainerSecurityContext {
            privileged: Some(true),
            capabilities: Some(ContainerCapabilities {
                add: vec!["SYS_ADMIN".into()],
                drop: vec![],
            }),
            allow_privilege_escalation: Some(false),
        };
        let v = serde_json::to_value(&sc).unwrap();
        assert_eq!(
            v,
            serde_json::json!({
                "privileged": true,
                "capabilities": {"add": ["SYS_ADMIN"]},
                "allowPrivilegeEscalation": false
            })
        );
        assert_eq!(
            serde_json::from_value::<ContainerSecurityContext>(v).unwrap(),
            sc
        );
    }

    #[test]
    fn kata_runtime_class_matches_handler_family() {
        // The three names seen across the node adapter and the AKS pool.
        for class in ["kata", "kata-fc", "kata-vm-isolation"] {
            assert!(is_kata_runtime_class(class), "{class} should be Kata");
        }
        // Case- and whitespace-insensitive for hand-applied CRs.
        assert!(is_kata_runtime_class("  Kata-FC  "));
    }

    #[test]
    fn non_kata_runtime_classes_are_not_kata() {
        // gVisor, the cluster default (empty), and a look-alike that is not a
        // `kata-` member must all read as non-Kata so snapshot stays allowed.
        for class in ["gvisor", "runc", "", "katalog", "my-kata"] {
            assert!(!is_kata_runtime_class(class), "{class} must not be Kata");
        }
    }

    #[test]
    fn snapshot_on_kata_is_rejected() {
        let err = PersistenceMode::Snapshot
            .validate_for_runtime_class(Some("kata-vm-isolation"))
            .expect_err("snapshot on Kata must be rejected");
        assert_eq!(
            err,
            UnsupportedPersistenceMode::SnapshotOnKata {
                runtime_class: "kata-vm-isolation".to_owned(),
            }
        );
    }

    #[test]
    fn filesystem_on_kata_is_allowed() {
        assert!(PersistenceMode::Filesystem
            .validate_for_runtime_class(Some("kata-vm-isolation"))
            .is_ok());
    }

    #[test]
    fn snapshot_on_gvisor_and_default_runtime_is_allowed() {
        // The default mode (`snapshot`) on gVisor, and on the cluster-default
        // runtime (`None`), are the unchanged pre-#603 paths.
        assert!(PersistenceMode::Snapshot
            .validate_for_runtime_class(Some("gvisor"))
            .is_ok());
        assert!(PersistenceMode::Snapshot
            .validate_for_runtime_class(None)
            .is_ok());
    }

    #[test]
    fn filesystem_on_any_runtime_is_allowed() {
        // filesystem is runtime-agnostic — valid on gVisor and the default too.
        assert!(PersistenceMode::Filesystem
            .validate_for_runtime_class(Some("gvisor"))
            .is_ok());
        assert!(PersistenceMode::Filesystem
            .validate_for_runtime_class(None)
            .is_ok());
    }

    /// Issue #616: an explicit `persistenceMode` always wins over the inference
    /// — on the Sandbox CR or the template — including an explicit `snapshot`
    /// alongside declared `volumeClaimTemplates` (a deliberate, if unusual,
    /// choice). The inference fills only the otherwise-`snapshot` default slot.
    #[test]
    fn explicit_persistence_mode_wins_over_vct_inference() {
        use super::resolve_effective_persistence_mode;

        // Explicit Sandbox mode wins even with VCTs present, both directions.
        assert_eq!(
            resolve_effective_persistence_mode(Some(PersistenceMode::Snapshot), None, true),
            PersistenceMode::Snapshot,
        );
        assert_eq!(
            resolve_effective_persistence_mode(Some(PersistenceMode::Filesystem), None, false),
            PersistenceMode::Filesystem,
        );

        // Explicit template mode wins (Sandbox unset) even with VCTs present.
        assert_eq!(
            resolve_effective_persistence_mode(None, Some(PersistenceMode::Snapshot), true),
            PersistenceMode::Snapshot,
        );

        // Sandbox precedence over the template when both are explicit.
        assert_eq!(
            resolve_effective_persistence_mode(
                Some(PersistenceMode::Filesystem),
                Some(PersistenceMode::Snapshot),
                false,
            ),
            PersistenceMode::Filesystem,
        );
    }

    /// Issue #616: an *unset* mode with non-empty effective
    /// `volumeClaimTemplates` infers `filesystem`; without VCTs it stays
    /// `snapshot` (no behavior change for the default case).
    #[test]
    fn unset_persistence_mode_infers_filesystem_from_vcts() {
        use super::resolve_effective_persistence_mode;

        // Declaring storage opts into filesystem.
        assert_eq!(
            resolve_effective_persistence_mode(None, None, true),
            PersistenceMode::Filesystem,
        );
        // No storage declared ⇒ unchanged `snapshot` default.
        assert_eq!(
            resolve_effective_persistence_mode(None, None, false),
            PersistenceMode::Snapshot,
        );
    }

    /// Issue #624: the generated CRD must carry a `Claimed` printer column
    /// keyed on the `sandbawks.dev/claimed-at` annotation so `kubectl get
    /// sandbox` can distinguish an unclaimed warm-pool member (empty column)
    /// from a claimed sandbox (a claim timestamp).
    ///
    /// The dotted annotation key must reach the apiserver's CR table printer
    /// (`client-go util/jsonpath`) as `…annotations.sandbawks\.dev/claimed-at`
    /// — exactly one backslash before the dot. kube-rs JSON-parses the
    /// `printcolumn` literal, collapsing the `\\` in the Rust raw string to a
    /// single backslash; a double backslash would make the engine read the key
    /// as a nested path (`sandbawks` → `dev/claimed-at`) and the column would
    /// silently render empty for everyone.
    ///
    /// This asserts the column exists, is typed `date`, and carries the
    /// single-backslash path built from the shared const. It does **not** prove
    /// the apiserver projects the annotation into the column at runtime — that
    /// end-to-end behavior was checked manually against `kubectl` v1.31 (see
    /// the PR's manual test plan / review thread) since this crate has no
    /// cluster harness.
    #[test]
    fn sandbox_crd_has_claimed_printer_column() {
        use crate::warm_pool::CLAIMED_AT_ANNOTATION;
        use kube::CustomResourceExt;

        let crd = super::Sandbox::crd();
        let version = crd
            .spec
            .versions
            .first()
            .expect("at least one served version");
        let columns = version
            .additional_printer_columns
            .as_ref()
            .expect("printer columns declared");

        let claimed = columns
            .iter()
            .find(|c| c.name == "Claimed")
            .expect("a `Claimed` printer column is present");
        assert_eq!(claimed.type_, "date");

        // Single-backslash escape of the dotted key, derived from the const so
        // a rename of the annotation moves this assertion in lockstep.
        let (head, tail) = CLAIMED_AT_ANNOTATION
            .split_once('.')
            .expect("annotation key contains a dot");
        let expected = format!(".metadata.annotations.{head}\\.{tail}");
        assert_eq!(claimed.json_path, expected);
        // The escape must collapse to exactly one backslash: a double backslash
        // breaks resolution under the apiserver's JSONPath (column empty for
        // all rows).
        assert!(
            !claimed.json_path.contains("\\\\"),
            "claimed column JSONPath must not contain a double backslash: {}",
            claimed.json_path
        );
    }

    #[test]
    fn clone_identity_reset_needed_only_for_snapshot_clones() {
        use super::{clone_needs_guest_identity_reset, PersistenceMode};

        // A snapshot-mode clone is the one case that needs reconciliation: the
        // Sentry is rebuilt from the source's checkpoint, inheriting its
        // in-kernel hostname / machine-id.
        assert!(clone_needs_guest_identity_reset(
            Some("sbx-warm-l5dkn"),
            PersistenceMode::Snapshot,
        ));

        // A filesystem-mode clone cold-boots a fresh Pod over CSI-cloned
        // volumes, so its kernel identity is freshly generated — nothing to
        // reconcile at the runtime layer.
        assert!(!clone_needs_guest_identity_reset(
            Some("sbx-warm-l5dkn"),
            PersistenceMode::Filesystem,
        ));

        // A plain cold boot (no restoreFrom) is never a clone, regardless of
        // persistence mode.
        assert!(!clone_needs_guest_identity_reset(
            None,
            PersistenceMode::Snapshot,
        ));
        assert!(!clone_needs_guest_identity_reset(
            None,
            PersistenceMode::Filesystem,
        ));

        // An empty-but-present restoreFrom is still "set": the predicate keys on
        // the field's presence, leaving value validation (a sandbox ID vs an
        // s3:// URL) to RestoreSource::parse downstream. An empty string never
        // reaches this predicate in practice (serde skips a None), but the
        // boundary is documented here so a future caller cannot assume it
        // filters empties.
        assert!(clone_needs_guest_identity_reset(
            Some(""),
            PersistenceMode::Snapshot,
        ));
    }
}
