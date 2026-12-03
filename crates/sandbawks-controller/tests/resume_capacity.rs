//! End-to-end reconcile tests for resumes the scheduler can't place
//! (resume-unschedulable design A1-A5, B1-B3), driven against the in-memory
//! fakes. Every test uses the compile-time defaults: eviction grace 10s and
//! schedule deadline 120s.

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::Utc;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{OwnerReference, Time};
use sandbawks_controller::{
    reconcile, FakeRuntimeAdapter, FakeSandboxStore, FakeSandboxTemplateStore,
    FakeSnapshotJobStore, PvcRetentionConfig, ReconcileContext,
};
use sandbawks_types::{
    PersistenceMode, PodStatusSummary, ResourceRequests, Sandbox, SandboxCondition, SandboxPhase,
    SandboxSpec, SandboxStatus, AWAITING_CAPACITY_CONDITION, INSUFFICIENT_CAPACITY_REASON,
    RESUME_BLOCKED_CONDITION, WARM_POOL_LABEL,
};

/// An anchor far enough back that every resume deadline has passed.
const FAR_PAST: &str = "2000-01-01T00:00:00Z";

/// What the scheduler writes on `PodScheduled=False` for a full node.
const SCHEDULER_MESSAGE: &str = "0/1 nodes are available: 1 Insufficient cpu.";

/// A minimal valid Sandbox. `templateRef` is `tpl`, matching the warm-pool
/// fixtures added in later tasks.
fn base_sandbox(name: &str) -> Sandbox {
    Sandbox::new(
        name,
        SandboxSpec {
            template_ref: "tpl".into(),
            runtime_class_name: None,
            resources: ResourceRequests {
                cpu: "1".parse().expect("valid cpu"),
                memory: "1Gi".parse().expect("valid memory"),
                ephemeral_storage: None,
            },
            timeout_seconds: 60,
            auto_pause: false,
            desired_phase: None,
            env: Default::default(),
            metadata: Default::default(),
            network_policy: None,
            snapshot_retention: None,
            pvc_retention: None,
            tolerations: None,
            node_selector: None,
            security_context: None,
            container_security_context: None,
            volumes: None,
            services: None,
            default_user: None,
            persistence_mode: None,
            volume_claim_templates: None,
            restore_from: None,
        },
    )
}

/// Build the `Arc<ReconcileContext>` that `reconcile` expects. The store is
/// cloned, and clones share state, so the test can still `peek` it.
fn ctx(store: &FakeSandboxStore, adapter: Arc<FakeRuntimeAdapter>) -> Arc<ReconcileContext> {
    ctx_with_templates(store, adapter, FakeSandboxTemplateStore::new())
}

/// Like [`ctx`], with a caller-supplied template store.
fn ctx_with_templates(
    store: &FakeSandboxStore,
    adapter: Arc<FakeRuntimeAdapter>,
    templates: FakeSandboxTemplateStore,
) -> Arc<ReconcileContext> {
    Arc::new(ReconcileContext {
        store: Arc::new(store.clone()),
        adapter,
        snapshot_jobs: Arc::new(FakeSnapshotJobStore::new()),
        templates: Arc::new(templates),
        client: None,
        pvc_retention: PvcRetentionConfig::default(),
        usage_sink: Arc::new(sandbawks_controller::usage::NoopUsageSink),
        usage_spill: Arc::new(sandbawks_controller::usage_spill::NoopUsageSpillQueue),
    })
}

/// A `Resuming` filesystem-mode sandbox (no `snapshotRef`) with a resume Pod
/// named `<name>-pod` and the given `resumeLastAttempt` anchor.
fn resuming_filesystem(name: &str, last_attempt: String) -> Sandbox {
    let mut s = base_sandbox(name);
    s.spec.persistence_mode = Some(PersistenceMode::Filesystem);
    s.spec.desired_phase = Some(SandboxPhase::Running);
    s.status = Some(SandboxStatus {
        phase: SandboxPhase::Resuming,
        pod_ref: Some(format!("default/{name}-pod")),
        resume_last_attempt: Some(last_attempt),
        ..SandboxStatus::default()
    });
    s
}

/// The projection the controller derives for a Pod the scheduler can't place.
fn unschedulable() -> PodStatusSummary {
    PodStatusSummary {
        phase: "Pending".into(),
        reason: Some("Unschedulable".into()),
        message: Some(SCHEDULER_MESSAGE.into()),
    }
}

/// An adapter whose Pod is live, never Ready, never bound, and reported
/// `Unschedulable`.
fn unschedulable_adapter() -> FakeRuntimeAdapter {
    FakeRuntimeAdapter::new("fake")
        .with_pod_ready(false)
        .with_pod_status_summary(unschedulable())
}

/// A condition of `kind` with `status`.
fn cond(kind: &str, status: &str) -> SandboxCondition {
    SandboxCondition {
        kind: kind.into(),
        status: status.into(),
        reason: Some(INSUFFICIENT_CAPACITY_REASON.into()),
        message: None,
        last_transition_time: None,
    }
}

/// `secs` seconds in the past, as RFC 3339.
fn seconds_ago(secs: i64) -> String {
    (Utc::now() - chrono::Duration::seconds(secs)).to_rfc3339()
}

/// Design A1: a filesystem resume runs `Action::CreatePod`, which must arm the
/// resume clock exactly as `CreateRestorePod` does. Otherwise the readiness and
/// schedule deadlines are never measurable.
#[tokio::test(flavor = "current_thread")]
async fn filesystem_resume_stamps_resume_last_attempt_and_resets_count() {
    let store = FakeSandboxStore::new();
    let mut s = base_sandbox("sbx-1");
    s.spec.persistence_mode = Some(PersistenceMode::Filesystem);
    s.spec.desired_phase = Some(SandboxPhase::Running);
    s.status = Some(SandboxStatus {
        phase: SandboxPhase::Paused,
        // Stale count left by an earlier resume cycle.
        resume_restart_count: 3,
        // Bound stamp left by an earlier attempt (issue #113).
        resume_bound_at: Some(FAR_PAST.to_owned()),
        ..SandboxStatus::default()
    });
    store.insert(s);

    reconcile(
        "default",
        "sbx-1",
        ctx(&store, Arc::new(FakeRuntimeAdapter::new("fake"))),
    )
    .await
    .expect("reconcile succeeds");

    let st = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Resuming);
    assert!(
        st.resume_last_attempt.is_some(),
        "a filesystem resume must stamp resumeLastAttempt"
    );
    assert_eq!(
        st.resume_restart_count, 0,
        "a fresh resume resets the budget"
    );
    assert_eq!(
        st.resume_bound_at, None,
        "a new attempt clears the previous attempt's bound stamp"
    );
}

/// Design A3/A4: past the schedule deadline an Unschedulable filesystem resume
/// returns to `Paused`. The Pod is deleted, its identity is cleared, and the
/// reason is recorded.
#[tokio::test(flavor = "current_thread")]
async fn filesystem_resume_unschedulable_past_deadline_reparks() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-1", FAR_PAST.to_owned()));
    let adapter = Arc::new(unschedulable_adapter());

    reconcile("default", "sbx-1", ctx(&store, adapter.clone()))
        .await
        .expect("reconcile succeeds");

    let st = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Paused);
    assert!(st.pod_ref.is_none() && st.envd_address.is_none() && st.assigned_node.is_none());
    assert!(
        st.pod_status.is_none(),
        "the stale Pending projection is dropped"
    );
    assert!(st.resume_parked_at.is_some());
    let blocked = st
        .conditions
        .iter()
        .find(|c| c.kind == RESUME_BLOCKED_CONDITION)
        .expect("ResumeBlocked recorded");
    assert_eq!(blocked.status, "True");
    assert_eq!(
        blocked.reason.as_deref(),
        Some(INSUFFICIENT_CAPACITY_REASON)
    );
    assert!(blocked
        .message
        .as_deref()
        .is_some_and(|m| m.contains("Insufficient cpu")));
    assert_eq!(adapter.deleted_pods(), vec!["sbx-1-pod".to_owned()]);
}

/// Design A3: between the eviction grace and the deadline, an Unschedulable
/// resume is marked `AwaitingCapacity=True` and keeps waiting. With no warm-pool
/// owner nothing is evicted.
#[tokio::test(flavor = "current_thread")]
async fn unschedulable_resume_past_grace_sets_awaiting_capacity() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-1", seconds_ago(30)));
    let adapter = Arc::new(unschedulable_adapter());

    reconcile("default", "sbx-1", ctx(&store, adapter.clone()))
        .await
        .expect("reconcile succeeds");

    let st = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Resuming);
    assert!(st.condition_is_true(AWAITING_CAPACITY_CONDITION));
    assert!(st.pod_ref.is_some());
    assert!(adapter.deleted_pods().is_empty());
}

/// The snapshot-mode probe shares the Unschedulable handling: an unbound
/// restore Pod past the grace is marked `AwaitingCapacity=True` and is not
/// recreated.
#[tokio::test(flavor = "current_thread")]
async fn snapshot_resume_unschedulable_past_grace_sets_awaiting_capacity() {
    let store = FakeSandboxStore::new();
    let mut s = resuming_filesystem("sbx-1", seconds_ago(30));
    s.spec.persistence_mode = None;
    s.status.as_mut().expect("status").snapshot_ref =
        Some("s3://sandbawks/sbx-1/manifest.json".into());
    store.insert(s);
    let adapter = Arc::new(unschedulable_adapter());

    reconcile("default", "sbx-1", ctx(&store, adapter.clone()))
        .await
        .expect("reconcile succeeds");

    let st = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Resuming);
    assert!(st.condition_is_true(AWAITING_CAPACITY_CONDITION));
    assert_eq!(st.resume_restart_count, 0, "waiting spends no retry");
    assert!(adapter.deleted_pods().is_empty());
}

/// A second pass past the grace finds `AwaitingCapacity` already true and
/// leaves the condition (and its transition time) untouched.
#[tokio::test(flavor = "current_thread")]
async fn awaiting_capacity_is_set_once() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-1", seconds_ago(30)));
    let adapter = Arc::new(unschedulable_adapter());

    reconcile("default", "sbx-1", ctx(&store, adapter.clone()))
        .await
        .expect("first pass");
    let first = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    reconcile("default", "sbx-1", ctx(&store, adapter))
        .await
        .expect("second pass");
    let second = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");

    assert_eq!(first.conditions, second.conditions);
}

/// Inside the eviction grace nothing is recorded yet.
#[tokio::test(flavor = "current_thread")]
async fn unschedulable_resume_inside_grace_just_waits() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-1", seconds_ago(2)));

    reconcile(
        "default",
        "sbx-1",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("reconcile succeeds");

    let st = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Resuming);
    assert!(st
        .conditions
        .iter()
        .all(|c| c.kind != AWAITING_CAPACITY_CONDITION));
}

/// An unbound Pod the scheduler has not called Unschedulable waits past the
/// grace without claiming `AwaitingCapacity`.
#[tokio::test(flavor = "current_thread")]
async fn unbound_but_not_unschedulable_past_grace_does_not_claim_capacity() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-1", seconds_ago(30)));
    let adapter = Arc::new(FakeRuntimeAdapter::new("fake").with_pod_ready(false));

    reconcile("default", "sbx-1", ctx(&store, adapter))
        .await
        .expect("reconcile succeeds");

    let st = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Resuming);
    assert!(st
        .conditions
        .iter()
        .all(|c| c.kind != AWAITING_CAPACITY_CONDITION));
}

/// `AwaitingCapacity` is cleared on the first pass that finds the Pod bound.
#[tokio::test(flavor = "current_thread")]
async fn bound_resume_pod_clears_awaiting_capacity() {
    let store = FakeSandboxStore::new();
    let mut s = resuming_filesystem("sbx-1", seconds_ago(5));
    s.status.as_mut().expect("status").conditions = vec![cond(AWAITING_CAPACITY_CONDITION, "True")];
    store.insert(s);
    let adapter = Arc::new(
        FakeRuntimeAdapter::new("fake")
            .with_pod_ready(false)
            .with_scheduled_node("node-a"),
    );

    reconcile("default", "sbx-1", ctx(&store, adapter))
        .await
        .expect("reconcile succeeds");

    let st = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Resuming);
    let awaiting = st
        .conditions
        .iter()
        .find(|c| c.kind == AWAITING_CAPACITY_CONDITION)
        .expect("condition kept, flipped to False");
    assert_eq!(awaiting.status, "False");
}

/// A failed re-park delete leaves a parked sandbox whose Pod survives. The next
/// pass re-drives the delete without moving the park instant.
#[tokio::test(flavor = "current_thread")]
async fn failed_repark_delete_is_redriven() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-1", FAR_PAST.to_owned()));

    let failing = Arc::new(unschedulable_adapter().with_delete_pod_error());
    reconcile("default", "sbx-1", ctx(&store, failing))
        .await
        .expect("a failed re-park delete does not fail the reconcile");
    let parked = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(parked.phase, SandboxPhase::Paused);
    assert!(
        parked.pod_ref.is_some(),
        "the delete failed, so the Pod survives"
    );
    assert!(parked.condition_is_true(RESUME_BLOCKED_CONDITION));
    let parked_at = parked.resume_parked_at.clone();

    let healthy = Arc::new(FakeRuntimeAdapter::new("fake"));
    reconcile("default", "sbx-1", ctx(&store, healthy.clone()))
        .await
        .expect("re-drive succeeds");
    let after = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(after.phase, SandboxPhase::Paused);
    assert!(after.pod_ref.is_none());
    assert_eq!(healthy.deleted_pods(), vec!["sbx-1-pod".to_owned()]);
    assert_eq!(
        after.resume_parked_at, parked_at,
        "the re-drive keeps the park instant"
    );
}

/// A failed re-park delete, then a fresh `/connect` (activity newer than the
/// park), then the next reconcile: the surviving Pod's delete is re-driven
/// first, and only the pass after that starts the new resume.
#[tokio::test(flavor = "current_thread")]
async fn redrive_outranks_a_fresh_connect_after_a_failed_repark_delete() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-1", FAR_PAST.to_owned()));
    let failing = Arc::new(unschedulable_adapter().with_delete_pod_error());
    reconcile("default", "sbx-1", ctx(&store, failing))
        .await
        .expect("a failed re-park delete does not fail the reconcile");

    // Simulate `/connect`: activity stamped after the park.
    let mut s = store.peek("sbx-1").expect("present");
    s.status.as_mut().expect("status").last_activity_timestamp =
        Some((Utc::now() + chrono::Duration::seconds(1)).to_rfc3339());
    store.insert(s);

    let healthy = Arc::new(FakeRuntimeAdapter::new("fake"));
    reconcile("default", "sbx-1", ctx(&store, healthy.clone()))
        .await
        .expect("re-drive succeeds");
    let after = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(
        after.phase,
        SandboxPhase::Paused,
        "cleanup first, not a resume"
    );
    assert!(after.pod_ref.is_none());
    assert_eq!(healthy.deleted_pods(), vec!["sbx-1-pod".to_owned()]);

    reconcile("default", "sbx-1", ctx(&store, healthy))
        .await
        .expect("fresh resume");
    let resumed = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(resumed.phase, SandboxPhase::Resuming);
}

/// Design A5: after a re-park, `desiredPhase=Running` alone does not resume
/// again. Fresher activity (what `/connect` stamps) allows one new attempt, and
/// that attempt arms a fresh resume clock (A1).
#[tokio::test(flavor = "current_thread")]
async fn reparked_sandbox_waits_for_fresh_activity_before_resuming() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-1", FAR_PAST.to_owned()));
    let adapter = Arc::new(unschedulable_adapter());

    reconcile("default", "sbx-1", ctx(&store, adapter.clone()))
        .await
        .expect("re-park");
    assert_eq!(
        store
            .peek("sbx-1")
            .expect("present")
            .status
            .expect("status")
            .phase,
        SandboxPhase::Paused
    );

    reconcile("default", "sbx-1", ctx(&store, adapter.clone()))
        .await
        .expect("idle pass");
    let idle = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(
        idle.phase,
        SandboxPhase::Paused,
        "no resume without fresh activity"
    );
    assert!(idle.pod_ref.is_none());

    // Simulate `/connect`: activity stamped after the park.
    let mut s = store.peek("sbx-1").expect("present");
    s.status.as_mut().expect("status").last_activity_timestamp =
        Some((Utc::now() + chrono::Duration::seconds(1)).to_rfc3339());
    store.insert(s);

    reconcile("default", "sbx-1", ctx(&store, adapter))
        .await
        .expect("fresh resume");
    let resumed = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(resumed.phase, SandboxPhase::Resuming);
    assert!(resumed.pod_ref.is_some());
    assert_ne!(resumed.resume_last_attempt.as_deref(), Some(FAR_PAST));
}

/// Seed a `Resuming` sandbox carrying every capacity breadcrumb.
fn resuming_with_capacity_state(snapshot_mode: bool) -> Sandbox {
    let mut s = resuming_filesystem("sbx-1", Utc::now().to_rfc3339());
    if snapshot_mode {
        s.spec.persistence_mode = None;
        s.status.as_mut().expect("status").snapshot_ref =
            Some("s3://sandbawks/sbx-1/manifest.json".into());
    }
    let st = s.status.as_mut().expect("status");
    st.resume_parked_at = Some(FAR_PAST.to_owned());
    st.capacity_evicted_member = Some("sbx-p-0".to_owned());
    st.conditions = vec![
        cond(RESUME_BLOCKED_CONDITION, "True"),
        cond(AWAITING_CAPACITY_CONDITION, "True"),
    ];
    s
}

/// Promote a seeded sandbox and assert every capacity breadcrumb is gone.
async fn assert_promotion_clears_capacity_state(snapshot_mode: bool) {
    let store = FakeSandboxStore::new();
    store.insert(resuming_with_capacity_state(snapshot_mode));

    // Scheduled, Ready and serving: the pre-trigger probe yields `PodReady`
    // directly, bypassing the filesystem resume probe's re-park/await logic.
    let adapter = Arc::new(FakeRuntimeAdapter::new("fake").with_scheduled_node("node-a"));
    reconcile("default", "sbx-1", ctx(&store, adapter))
        .await
        .expect("promotion");

    let st = store
        .peek("sbx-1")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Running);
    assert!(!st.condition_is_true(RESUME_BLOCKED_CONDITION));
    assert!(!st.condition_is_true(AWAITING_CAPACITY_CONDITION));
    assert_eq!(st.resume_parked_at, None);
    assert_eq!(st.capacity_evicted_member, None);
}

/// A successful filesystem-mode promotion clears `ResumeBlocked`,
/// `AwaitingCapacity`, `resumeParkedAt` and `capacityEvictedMember`, including
/// when the Pod goes straight to Ready with `AwaitingCapacity=True` still set.
#[tokio::test(flavor = "current_thread")]
async fn promotion_to_running_clears_resume_capacity_state() {
    assert_promotion_clears_capacity_state(false).await;
}

/// The same clearing on the snapshot-mode promotion path.
#[tokio::test(flavor = "current_thread")]
async fn snapshot_promotion_to_running_clears_resume_capacity_state() {
    assert_promotion_clears_capacity_state(true).await;
}

/// An unclaimed Running member of warm pool `p` with the given resource
/// version, age and bound node. Its Pod is named `<name>-pod`.
fn pool_member(name: &str, resource_version: &str, age_secs: i64, node: Option<&str>) -> Sandbox {
    let mut s = base_sandbox(name);
    s.metadata.labels = Some(BTreeMap::from([(
        WARM_POOL_LABEL.to_owned(),
        "p".to_owned(),
    )]));
    s.metadata.resource_version = Some(resource_version.to_owned());
    s.metadata.creation_timestamp = Some(Time(Utc::now() - chrono::Duration::seconds(age_secs)));
    s.status = Some(SandboxStatus {
        phase: SandboxPhase::Running,
        pod_ref: Some(format!("default/{name}-pod")),
        assigned_node: node.map(str::to_owned),
        ..SandboxStatus::default()
    });
    s
}

/// A claimed sandbox of pool `p` (the claim keeps the controller owner
/// reference), resuming with an Unschedulable Pod 30s in: past the eviction
/// grace, inside the schedule deadline.
fn claimed_resuming(name: &str) -> Sandbox {
    let mut s = resuming_filesystem(name, seconds_ago(30));
    s.metadata.owner_references = Some(vec![OwnerReference {
        api_version: "sandbawks.dev/v1alpha1".into(),
        kind: "SandboxWarmPool".into(),
        name: "p".into(),
        uid: "pool-uid".into(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }]);
    s
}

/// Design B1-B3: the youngest bound, unclaimed same-pool member is deleted,
/// and the eviction is recorded.
#[tokio::test(flavor = "current_thread")]
async fn unschedulable_claimed_resume_evicts_youngest_bound_pool_member() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-old", "5", 600, Some("node-a")));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    store.insert(pool_member("sbx-p-pending", "9", 5, None));

    reconcile(
        "default",
        "sbx-claimed",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("reconcile succeeds");

    let st = store
        .peek("sbx-claimed")
        .expect("present")
        .status
        .expect("status");
    assert_eq!(st.phase, SandboxPhase::Resuming);
    assert!(st.condition_is_true(AWAITING_CAPACITY_CONDITION));
    assert_eq!(st.capacity_evicted_member.as_deref(), Some("sbx-p-young"));
    assert_eq!(
        *store.deleted.lock().expect("poisoned"),
        vec!["sbx-p-young".to_owned()]
    );
    let evicted = store
        .peek("sbx-p-young")
        .expect("present until its Pod is gone");
    assert!(evicted.metadata.deletion_timestamp.is_some());
    assert!(store
        .peek("sbx-p-old")
        .expect("present")
        .metadata
        .deletion_timestamp
        .is_none());
}

/// Design B3: while the evicted member is still terminating, no further
/// eviction runs. Once the garbage collector removes it, the next pass may
/// evict again.
#[tokio::test(flavor = "current_thread")]
async fn one_eviction_at_a_time_until_the_evicted_member_is_gone() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-old", "5", 600, Some("node-a")));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    let adapter = Arc::new(unschedulable_adapter());

    reconcile("default", "sbx-claimed", ctx(&store, adapter.clone()))
        .await
        .expect("first eviction");
    reconcile("default", "sbx-claimed", ctx(&store, adapter.clone()))
        .await
        .expect("waits");
    assert_eq!(
        *store.deleted.lock().expect("poisoned"),
        vec!["sbx-p-young".to_owned()],
        "a still-terminating eviction must not trigger another"
    );

    store.finish_deletion("sbx-p-young");
    reconcile("default", "sbx-claimed", ctx(&store, adapter))
        .await
        .expect("second eviction");
    assert_eq!(
        *store.deleted.lock().expect("poisoned"),
        vec!["sbx-p-young".to_owned(), "sbx-p-old".to_owned()]
    );
}

/// Design B3 without bookkeeping: a terminating member blocks eviction even
/// when this sandbox never recorded `capacityEvictedMember` (another resume's
/// eviction, or a crash before the record was written).
#[tokio::test(flavor = "current_thread")]
async fn terminating_pool_member_blocks_eviction_without_bookkeeping() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    let mut terminating = pool_member("sbx-p-old", "5", 600, Some("node-a"));
    terminating.metadata.deletion_timestamp = Some(
        k8s_openapi::apimachinery::pkg::apis::meta::v1::Time(chrono::Utc::now()),
    );
    store.insert(terminating);
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));

    reconcile(
        "default",
        "sbx-claimed",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("reconcile succeeds");

    assert!(store.deleted.lock().expect("poisoned").is_empty());
}

/// Design B3 failure injection: the delete succeeds but the bookkeeping
/// patch fails. The next pass still sees the member terminating and evicts
/// nothing more.
#[tokio::test(flavor = "current_thread")]
async fn failed_bookkeeping_patch_after_eviction_does_not_evict_again() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-pending", "3", 5, None));
    let adapter = Arc::new(unschedulable_adapter());
    // First pass: nothing bound to evict, so only `AwaitingCapacity` is
    // patched. That leaves the eviction's record as the next status patch.
    reconcile("default", "sbx-claimed", ctx(&store, adapter.clone()))
        .await
        .expect("marks AwaitingCapacity");

    store.insert(pool_member("sbx-p-old", "5", 600, Some("node-a")));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    store.arm_patch_status_failure("sbx-claimed");
    let (failing_ctx, failing_events) = ctx_with_event_capture(&store, adapter.clone());
    assert!(
        reconcile("default", "sbx-claimed", failing_ctx)
            .await
            .is_err(),
        "the failed record surfaces as a reconcile error and a requeue"
    );
    assert_eq!(
        store
            .peek("sbx-claimed")
            .expect("present")
            .status
            .expect("status")
            .capacity_evicted_member,
        None
    );

    let (retry_ctx, retry_events) = ctx_with_event_capture(&store, adapter);
    reconcile("default", "sbx-claimed", retry_ctx)
        .await
        .expect("retry pass");
    assert_eq!(
        *store.deleted.lock().expect("poisoned"),
        vec!["sbx-p-young".to_owned()]
    );
    // The delete took effect on the failing pass, so that pass emits the one
    // Event even though its bookkeeping patch failed; the retry adds none.
    let events = events_with_reason(&failing_events, "CapacityEviction");
    assert_eq!(events.len(), 1, "Event for the effective eviction");
    assert!(events[0].contains("sbx-p-young"), "{}", events[0]);
    assert!(events_with_reason(&retry_events, "CapacityEviction").is_empty());
}

/// Design B3 failure injection: the delete takes effect but its response is
/// lost. The outcome is unknown, so nothing is counted or announced, and the
/// retry (which sees the terminating member) accounts for nothing either.
#[tokio::test(flavor = "current_thread")]
async fn lost_delete_response_does_not_evict_again() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-old", "5", 600, Some("node-a")));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    store.arm_delete_response_lost("sbx-p-young");
    let adapter = Arc::new(unschedulable_adapter());

    let (first_ctx, first_events) = ctx_with_event_capture(&store, adapter.clone());
    reconcile("default", "sbx-claimed", first_ctx)
        .await
        .expect("an unknown delete outcome is retried, not a reconcile error");
    let (retry_ctx, retry_events) = ctx_with_event_capture(&store, adapter);
    reconcile("default", "sbx-claimed", retry_ctx)
        .await
        .expect("retry pass");

    assert_eq!(
        *store.deleted.lock().expect("poisoned"),
        vec!["sbx-p-young".to_owned()]
    );
    assert!(events_with_reason(&first_events, "CapacityEviction").is_empty());
    assert!(events_with_reason(&retry_events, "CapacityEviction").is_empty());
}

/// A member removed by another actor between the list and the delete (404) is
/// not an eviction performed here: no Event, no bookkeeping, and no second
/// delete within the pass.
#[tokio::test(flavor = "current_thread")]
async fn member_gone_between_list_and_delete_is_not_counted_or_announced() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-old", "5", 600, Some("node-a")));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    store.arm_vanish_before_delete("sbx-p-young");
    let (context, seen) = ctx_with_event_capture(&store, Arc::new(unschedulable_adapter()));

    reconcile("default", "sbx-claimed", context)
        .await
        .expect("an already-gone member is not an error");

    assert!(store.deleted.lock().expect("poisoned").is_empty());
    assert!(events_with_reason(&seen, "CapacityEviction").is_empty());
    assert_eq!(
        store
            .peek("sbx-claimed")
            .expect("present")
            .status
            .expect("status")
            .capacity_evicted_member,
        None
    );
    assert!(store
        .peek("sbx-p-old")
        .expect("present")
        .metadata
        .deletion_timestamp
        .is_none());
}

/// Design B2: a member claimed between the list and the delete makes the
/// delete fail with 409. Nothing is deleted or recorded.
#[tokio::test(flavor = "current_thread")]
async fn eviction_skips_a_member_claimed_meanwhile() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    store.arm_delete_conflict("sbx-p-young");

    reconcile(
        "default",
        "sbx-claimed",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("a lost race is not a reconcile error");

    let st = store
        .peek("sbx-claimed")
        .expect("present")
        .status
        .expect("status");
    assert!(st.condition_is_true(AWAITING_CAPACITY_CONDITION));
    assert_eq!(st.capacity_evicted_member, None);
    assert!(store.peek("sbx-p-young").is_some());
}

/// The pool's members are never touched when the resuming sandbox has no
/// warm-pool controller owner (a sandbox created directly, not claimed).
#[tokio::test(flavor = "current_thread")]
async fn unschedulable_resume_without_pool_owner_evicts_nothing() {
    let store = FakeSandboxStore::new();
    store.insert(resuming_filesystem("sbx-direct", seconds_ago(30)));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));

    reconcile(
        "default",
        "sbx-direct",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("reconcile succeeds");

    let st = store
        .peek("sbx-direct")
        .expect("present")
        .status
        .expect("status");
    assert!(st.condition_is_true(AWAITING_CAPACITY_CONDITION));
    assert_eq!(st.capacity_evicted_member, None);
    assert!(store.deleted.lock().expect("poisoned").is_empty());
}

/// An unreadable pool is never evicted from: the list error is retried on the
/// next requeue, and a later pass evicts normally.
#[tokio::test(flavor = "current_thread")]
async fn failed_pool_list_evicts_nothing_then_retries() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    store.arm_list_pool_members_failure("p");
    let adapter = Arc::new(unschedulable_adapter());

    reconcile("default", "sbx-claimed", ctx(&store, adapter.clone()))
        .await
        .expect("a list failure is not a reconcile error");
    assert!(store.deleted.lock().expect("poisoned").is_empty());

    reconcile("default", "sbx-claimed", ctx(&store, adapter))
        .await
        .expect("retry pass");
    assert_eq!(
        *store.deleted.lock().expect("poisoned"),
        vec!["sbx-p-young".to_owned()]
    );
}

/// Only unbound members exist: deleting one frees nothing, so nothing is
/// deleted and the sandbox just keeps waiting.
#[tokio::test(flavor = "current_thread")]
async fn only_unbound_members_means_no_eviction() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-pending", "9", 5, None));

    reconcile(
        "default",
        "sbx-claimed",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("reconcile succeeds");

    let st = store
        .peek("sbx-claimed")
        .expect("present")
        .status
        .expect("status");
    assert!(st.condition_is_true(AWAITING_CAPACITY_CONDITION));
    assert!(store.deleted.lock().expect("poisoned").is_empty());
}

/// A listed member with no resourceVersion can't be deleted with a
/// precondition, so it is skipped rather than deleted unconditionally.
#[tokio::test(flavor = "current_thread")]
async fn candidate_without_resource_version_is_skipped() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    let mut member = pool_member("sbx-p-young", "7", 60, Some("node-a"));
    member.metadata.resource_version = None;
    store.insert(member);

    reconcile(
        "default",
        "sbx-claimed",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("reconcile succeeds");

    assert!(store.deleted.lock().expect("poisoned").is_empty());
}

/// Design B3 vs B2: the eviction is also refused when a member of a different
/// template is the only bound one (template mismatch is never evicted).
#[tokio::test(flavor = "current_thread")]
async fn other_template_member_is_not_evicted() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    let mut member = pool_member("sbx-p-young", "7", 60, Some("node-a"));
    member.spec.template_ref = "different".into();
    store.insert(member);

    reconcile(
        "default",
        "sbx-claimed",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("reconcile succeeds");

    assert!(store.deleted.lock().expect("poisoned").is_empty());
}

/// A reconcile context whose `kube::Client` is a `tower_test` mock that plays
/// the apiserver for Event publishes only (the sandbox store is the fake).
/// Returns the context and the bodies of every request the mock received, in
/// order. The recorder task ends when the context is dropped.
fn ctx_with_event_capture(
    store: &FakeSandboxStore,
    adapter: Arc<FakeRuntimeAdapter>,
) -> (Arc<ReconcileContext>, Arc<std::sync::Mutex<Vec<String>>>) {
    use http_body_util::BodyExt;
    let (service, mut handle) = tower_test::mock::pair::<
        http::Request<kube::client::Body>,
        http::Response<kube::client::Body>,
    >();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    tokio::spawn(async move {
        while let Some((request, send)) = handle.next_request().await {
            let bytes = request
                .into_body()
                .collect()
                .await
                .expect("collect body")
                .to_bytes();
            sink.lock()
                .expect("poisoned")
                .push(String::from_utf8_lossy(&bytes).into_owned());
            send.send_response(
                http::Response::builder()
                    .status(201)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(bytes.to_vec()))
                    .expect("build response"),
            );
        }
    });
    let base = ctx(store, adapter);
    let with_client = ReconcileContext {
        store: base.store.clone(),
        adapter: base.adapter.clone(),
        snapshot_jobs: base.snapshot_jobs.clone(),
        templates: base.templates.clone(),
        client: Some(kube::Client::new(service, "default")),
        pvc_retention: PvcRetentionConfig::default(),
        usage_sink: base.usage_sink.clone(),
        usage_spill: base.usage_spill.clone(),
    };
    (Arc::new(with_client), seen)
}

/// The Events published during a reconcile whose body carries `reason`.
fn events_with_reason(seen: &std::sync::Mutex<Vec<String>>, reason: &str) -> Vec<String> {
    seen.lock()
        .expect("poisoned")
        .iter()
        .filter(|b| b.contains(&format!("\"{reason}\"")))
        .cloned()
        .collect()
}

/// A successful eviction publishes exactly one Normal `CapacityEviction`
/// Event naming the evicted member.
#[tokio::test(flavor = "current_thread")]
async fn successful_eviction_emits_a_normal_capacity_eviction_event() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    let (context, seen) = ctx_with_event_capture(&store, Arc::new(unschedulable_adapter()));

    reconcile("default", "sbx-claimed", context)
        .await
        .expect("reconcile succeeds");

    let events = events_with_reason(&seen, "CapacityEviction");
    assert_eq!(
        events.len(),
        1,
        "seen: {:?}",
        seen.lock().expect("poisoned")
    );
    assert!(events[0].contains("\"Normal\""), "{}", events[0]);
    assert!(events[0].contains("sbx-p-young"), "{}", events[0]);
}

/// A lost race (409) and a pass with nothing to evict publish no
/// `CapacityEviction` Event.
#[tokio::test(flavor = "current_thread")]
async fn conflict_and_no_candidate_passes_emit_no_capacity_eviction_event() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    store.arm_delete_conflict("sbx-p-young");
    let (context, seen) = ctx_with_event_capture(&store, Arc::new(unschedulable_adapter()));
    reconcile("default", "sbx-claimed", context)
        .await
        .expect("conflict pass");
    assert!(events_with_reason(&seen, "CapacityEviction").is_empty());

    let empty = FakeSandboxStore::new();
    empty.insert(claimed_resuming("sbx-claimed"));
    let (context, seen) = ctx_with_event_capture(&empty, Arc::new(unschedulable_adapter()));
    reconcile("default", "sbx-claimed", context)
        .await
        .expect("no-candidate pass");
    assert!(events_with_reason(&seen, "CapacityEviction").is_empty());
}

/// A template `tpl` whose `nodeSelector` is `pool=cpu`: the template as it
/// reads *now*, after the Pods under test were created. Eviction must not
/// consult it.
fn cpu_template_store() -> FakeSandboxTemplateStore {
    use sandbawks_types::{SandboxTemplate, SandboxTemplateSpec};
    let templates = FakeSandboxTemplateStore::strict();
    templates.insert(SandboxTemplate::new(
        "tpl",
        SandboxTemplateSpec {
            image: "ghcr.io/example.com/workload:latest".into(),
            default_runtime_class: String::new(),
            default_resources: ResourceRequests {
                cpu: "1".parse().expect("valid cpu"),
                memory: "1Gi".parse().expect("valid memory"),
                ephemeral_storage: None,
            },
            envd_image: None,
            default_timeout_seconds: 60,
            network_policy: None,
            tolerations: None,
            node_selector: Some(BTreeMap::from([("pool".to_owned(), "cpu".to_owned())])),
            security_context: None,
            container_security_context: None,
            volumes: None,
            services: None,
            default_user: None,
            persistence_mode: None,
            volume_claim_templates: None,
            volume_claim_templates_policy: None,
        },
    ));
    templates
}

/// Run one reconcile of a claimed, resuming sandbox against one bound pool
/// member (`sbx-p-young`) and the given adapter, with the `pool=cpu` template
/// in place. Returns the names `delete_if_unchanged` was called with.
async fn evict_with_adapter(adapter: FakeRuntimeAdapter) -> Vec<String> {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    reconcile(
        "default",
        "sbx-claimed",
        ctx_with_templates(&store, Arc::new(adapter), cpu_template_store()),
    )
    .await
    .expect("reconcile succeeds");
    let deleted = store.deleted.lock().expect("poisoned").clone();
    deleted
}

const RESUME_POD: &str = "sbx-claimed-pod";
const MEMBER_POD: &str = "sbx-p-young-pod";

/// The template changed after the resume Pod was created: the resume Pod still
/// requires `pool=gpu`, the member's Pod sits on `pool=cpu`, and the template
/// now says `cpu`. Resolving from the template would evict; the actual Pods'
/// selectors say it would not help.
#[tokio::test(flavor = "current_thread")]
async fn template_change_after_resume_pod_creation_does_not_evict_a_cpu_member() {
    let adapter = unschedulable_adapter()
        .with_pod_node_selector(RESUME_POD, &[("pool", "gpu")])
        .with_pod_node_selector(MEMBER_POD, &[("pool", "cpu")]);
    assert!(evict_with_adapter(adapter).await.is_empty());
}

/// An explicit resume selector that a member's actual Pod satisfies (a
/// superset) still evicts, whatever the template says.
#[tokio::test(flavor = "current_thread")]
async fn member_pod_selector_superset_of_the_resume_pods_evicts() {
    let adapter = unschedulable_adapter()
        .with_pod_node_selector(RESUME_POD, &[("pool", "gpu")])
        .with_pod_node_selector(MEMBER_POD, &[("pool", "gpu"), ("zone", "a")]);
    assert_eq!(
        evict_with_adapter(adapter).await,
        vec!["sbx-p-young".to_owned()]
    );
}

/// A resume Pod with no selector is satisfied by any bound member's Pod.
#[tokio::test(flavor = "current_thread")]
async fn unconstrained_resume_pod_evicts_any_bound_member() {
    let adapter = unschedulable_adapter().with_pod_node_selector(MEMBER_POD, &[("pool", "cpu")]);
    assert_eq!(
        evict_with_adapter(adapter).await,
        vec!["sbx-p-young".to_owned()]
    );
}

/// If the resume Pod can't be read (gone, or a transient error), nothing is
/// evicted this pass.
#[tokio::test(flavor = "current_thread")]
async fn unreadable_resume_pod_evicts_nothing() {
    assert!(
        evict_with_adapter(unschedulable_adapter().with_missing_pod(RESUME_POD))
            .await
            .is_empty()
    );
    assert!(
        evict_with_adapter(unschedulable_adapter().with_pod_read_error())
            .await
            .is_empty()
    );
}

/// A candidate whose Pod is gone, or that has no podRef, is skipped; the next
/// candidate is considered.
#[tokio::test(flavor = "current_thread")]
async fn candidate_with_unreadable_pod_is_skipped_for_the_next() {
    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    store.insert(pool_member("sbx-p-old", "5", 600, Some("node-a")));
    store.insert(pool_member("sbx-p-young", "7", 60, Some("node-a")));
    let adapter = unschedulable_adapter().with_missing_pod(MEMBER_POD);
    reconcile("default", "sbx-claimed", ctx(&store, Arc::new(adapter)))
        .await
        .expect("reconcile succeeds");
    assert_eq!(
        *store.deleted.lock().expect("poisoned"),
        vec!["sbx-p-old".to_owned()]
    );

    let store = FakeSandboxStore::new();
    store.insert(claimed_resuming("sbx-claimed"));
    let mut young = pool_member("sbx-p-young", "7", 60, Some("node-a"));
    young.status.as_mut().expect("status").pod_ref = None;
    store.insert(young);
    reconcile(
        "default",
        "sbx-claimed",
        ctx(&store, Arc::new(unschedulable_adapter())),
    )
    .await
    .expect("reconcile succeeds");
    assert!(store.deleted.lock().expect("poisoned").is_empty());
}
