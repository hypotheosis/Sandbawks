# Issue #112: pool reaper no longer re-deletes members already being deleted

Capacity eviction (`seek_capacity`) deletes a warm-pool member with foreground
propagation and gates the next eviction (design B3) on the member staying
listed, with a `deletionTimestamp`, until its Pod is gone. The warm pool's
reaper then saw the member in `Terminating` and issued a second DELETE with
background propagation. On an object already being deleted that makes the
apiserver drop the `foregroundDeletion` finalizer, so the member vanished at
once and the gate let the next eviction through: the whole pool was evicted
within about a second.

`reconcile_pool` (`crates/sandbawks-controller/src/warm_pool.rs`) now skips
members that already carry a `deletionTimestamp` in the `Failed`/`Terminating`
reap, the version-stale eviction, the legacy paused reclaim and the ceiling trim of
`Running` members. The
`ReapedFailed`, `EvictedVersionStale` and `ReclaimedStale` events and the
`deleted` metric count only members actually deleted this pass.

Not done here: hardening the eviction gate itself (also wait while an evicted
member's Pod is still on the node). Left as a possible follow-up.
