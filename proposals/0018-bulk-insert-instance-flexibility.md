# Proposal: Launch Nodes with Regional bulkInsert and Instance Flexibility

- **Status**: Provisional
- **Authors**: @KakatkarAkshay
- **Created**: 2026-12-14
- **Related Issues**: N/A, discussed in [#868](https://github.com/karpenter-gcp/karpenter-provider-gcp/pull/868)

---

## Summary

The provider launches a NodeClaim one machine type at a time: for the cheapest type it picks one zone (the cheapest for Spot, a random one for on-demand, skipping zones marked unavailable), calls `instances.insert`, and on a capacity error marks that offering unavailable and moves to the next type. Each stockout costs a full insert round trip, and the provider guesses where capacity is instead of asking Compute Engine, which knows.

Compute Engine's regional [`instances.bulkInsert`](https://docs.cloud.google.com/compute/docs/reference/rest/v1/regionInstances/bulkInsert) accepts an [instance flexibility policy](https://docs.cloud.google.com/compute/docs/instances/multiple/about-instance-flexibility-for-bulk-vms): up to 20 machine types in up to 20 ranked selections, plus a location policy listing the allowed zones. Compute Engine places the VM on the most preferred machine type and zone that has capacity, and within a rank prefers unused reservations and Spot capacity that is less likely to be preempted. Instance flexibility for bulk creation became [generally available on February 12, 2026](https://docs.cloud.google.com/compute/docs/release-notes#February_12_2026).

A GKE node's bootstrap metadata depends on its machine type: kube-reserved, the GCFS cache size, `MEMORY_RESERVED_MB`, and the disk-type and machine-family labels all differ by type. This proposal creates the VM without the machine-specific metadata keys, waits for Compute Engine's choice, and then sets those keys for the chosen machine type and zone before the node reads them. The node boots with exactly the metadata the per-type path renders today, so one request can offer machine types of any size and family.

bulkInsert becomes the launch path, with no feature gate. The existing per-instance-type path stays as the fallback for launches bulkInsert cannot serve.

---

## Motivation

### Problem Statement

- **Sequential stockouts.** During a Spot shortage, the provider tries types one by one, each in one zone, and each failed `instances.insert` costs a round trip before the next candidate.
- **Zone guessing.** The provider chooses the zone. Compute Engine already knows which zone has capacity for the type.
- **Spot preemption.** Compute Engine's Spot guidance within a rank is not used, because the provider only ever offers one type.

### Goals

- Launch one VM per NodeClaim through regional bulkInsert, letting Compute Engine choose among candidate machine types and zones by capacity, in the provider's price order.
- Boot every node with the metadata the per-type path would render for its machine type and zone, and never launch a machine type or zone the NodeClaim does not allow.
- Fail no launch that the per-instance-type path would have served, and never create a second VM for a NodeClaim.

### Non-Goals

- Changing how core Karpenter selects instance types for a NodeClaim.
- Changing GKE's node bootstrap scripts or running provider code on the node.

---

## Proposal

### Overview

```text
Today:    for each type (cheapest first): pick one zone → instances.insert → stockout? mark offering, next type
Proposed: per capacity type, split candidates into requests of up to 20 types, cheapest first
          for each request: regionInstances.bulkInsert(count=1, ranked types, allowed zones, metadata without machine-specific keys)
          → VM appears: render metadata for the chosen type and zone, setMetadata
          → stockout: mark the offerings the request offered, next request
          → every request stocked out: insufficient capacity, so the existing Spot to on-demand fallback runs
          → bulkInsert not applicable or definitively rejected: today's per-type loop
```

Bulk launches run inside today's per-capacity-type step, so `Create` still tries Spot first and falls back to on-demand when every Spot attempt fails for capacity.

### Design Details

#### Machine-specific metadata after placement

The per-type path renders `kube-env`, `kubelet-config` and `kube-labels` for one machine type and zone. Every machine- and zone-specific metadata value lives in these three keys, including kube-reserved in `kubelet-config`; `ZONE`, the GCFS cache size, the swap size, local SSD and GPU settings, the installable arguments `MEMORY_RESERVED_MB` and `MACHINE_TYPE`, the architecture-specific server binary, and the registration labels and taints in `kube-env`; and the node labels in `kube-labels`.

A bulk request carries every other metadata key, including GKE's `user-data` and `configure-sh`, and omits these three. The provider lists instances filtered by the VM's name once a second until it finds the VM or the operation fails, including after the operation has completed. The VM appears in `STAGING`, before the guest boots. If the VM's UID label names another NodeClaim, the provider leaves that VM untouched and fails the launch with an ownership conflict, as the per-type path's `adoptedNumericID` does. Only a VM carrying this NodeClaim's UID is this launch's VM; if its machine type is not a member of the request or its zone is not one the request allowed, the provider deletes it without completing it and fails the launch. It then renders the three keys with today's per-type code for the machine type and zone Compute Engine chose and the request's pod range, which the pod network setup also writes into `kube-env`, and calls `setMetadata` with the VM's existing items plus the three keys and the metadata fingerprint.

GKE's `configure.sh` downloads `kube-env` and `kubelet-config` from the metadata server with `retry-forever`, so a node that reaches the download before `setMetadata` completes waits and retries every 10 seconds. That retry is a backstop: in testing, the VM was visible in `STAGING` 9.9 seconds after the request, `setMetadata` was accepted a second later, and the guest downloaded both keys on its first attempt at 11.5 seconds of uptime. With the keys set late on purpose, the guest retried until they appeared and then continued.

The node cannot bootstrap until `setMetadata`. Once set, the keys are exposed exactly as they are today.

If `setMetadata` fails, the provider retries with a fresh fingerprint for up to 30 seconds. If the VM disappears first, for example because a Spot VM was preempted, the attempt counts as a stockout for that machine type and zone. Any other failure deletes the VM and fails the launch, so no VM waits without its metadata.

#### Candidates and requests

The candidates are the NodeClaim's instance types after today's launch filtering, truncated with core's `InstanceTypes.Truncate` to the 60 cheapest; 60 is this provider's choice, as in the AWS provider. If the truncated set fails `minValues`, the launch uses the per-type path. Candidates whose machine type cannot use a disk category the node class sets are dropped: Compute Engine rejects a whole request when any candidate is incompatible, even one in a lower rank. A request offering `n4-standard-2` at rank 0 and `e2-small` at rank 1 with a `pd-balanced` boot disk failed with HTTP 400 `pd-balanced disk type cannot be used by n4-standard-2 machine type`.

Without machine-specific metadata, candidates differ only in a few instance properties and in the bootstrap release, which sets the shared `configure-sh` and `user-data`:

- **Per selection.** The disks (boot disk type and source image, local SSDs) can be overridden per instance selection. Overrides match the base disks by `deviceName`, so the provider gives every disk an explicit device name and each selection lists its complete disk set. Candidates that differ only in their disks share a request. A selection holds the candidates of one rank and one disk configuration, so a rank whose candidates use different disks has several selections with the same `rank`, and the 20-selection limit counts every rank and disk configuration pair. This covers `amd64` and `arm64` types, whose boot images differ, when both images resolve to the same bootstrap release: a request offering `c4a-standard-1` with an `arm64` image on Hyperdisk Balanced at rank 0 and `e2-small` with an `amd64` image on PD Balanced at rank 1 created the `c4a-standard-1`.
- **Per request.** The bootstrap release, attached GPUs, the on-host-maintenance policy (on-demand GPU, bare metal and some local SSD types use `TERMINATE`), the local SSD count instance label, and any other differing property split candidates into separate requests. A node class that sets a minimum CPU platform, advanced machine features or Confidential VM also keeps machine families in separate requests, because support for those differs by family and instance types are not filtered by them.

A request starts with the cheapest remaining candidate and adds, in price order, the candidates that share its request-level properties, up to 20 machine types and 20 selections. It stops before a candidate priced above the cheapest remaining candidate it cannot include, or for Spot more than 5% above it; that candidate and everything after it move to a later request. Compute Engine therefore never launches a type that costs more than a cheaper candidate the provider has not tried. On a NodePool allowing 8 to 22 vCPU `amd64` Spot types with at least 16 GiB, the 41 candidates in `us-east4` fill requests of 20, 20 and 1 machine types.

#### Ranking

Compute Engine never weighs price; only `rank` does, and lower ranks are tried first.

- **On-demand.** One rank per price: the cheapest types get rank 0, the next price rank 1, and so on.
- **Spot.** Price bands: a band starts at the cheapest remaining type and takes every type priced within 5% of it, and each band is one rank. Compute Engine then chooses within a band by preemption likelihood, as Google [recommends](https://docs.cloud.google.com/compute/docs/instance-groups/about-instance-flexibility) for Spot. This mirrors the AWS provider's default Spot strategy, `price-capacity-optimized`, where EC2 trades a small price difference for lower interruption risk.

Consolidation is unaffected: core only offers replacement types cheaper than the node being replaced, and truncates single-node Spot-to-Spot replacements to 15 types, so any type the request offers still saves money.

#### Request shape

- `count` and `minCount` are 1, and `perInstanceProperties` holds the NodeClaim's instance name.
- `requestId` is a random UUID per request, reused only when the client retries that same call. A later attempt, including one after a controller restart or after an incomplete VM was deleted, gets a new ID; regional name uniqueness, not `requestId`, keeps attempts from creating a second VM.
- `instanceProperties` holds the shared properties without `machineType` and without the three machine-specific metadata keys. Zonal disk type URLs become bare names, as bulkInsert requires.
- `locationPolicy` allows every zone of the cluster's locations that the NodeClaim's zone requirement allows and in which at least one member is offered and not marked unavailable, and denies every other zone in the region explicitly, because a zone absent from the map is allowed by default. Volume topology is covered: core adds a bound volume's zone to the NodeClaim requirements. The location policy applies to the whole request, so Compute Engine may place a member in an allowed zone where that member is marked unavailable; it has the current capacity, and the mark is not extended. Compute Engine skips a member that does not exist in an allowed zone: a request offering `g4-standard-12`, which does not exist in the only allowed zone, at rank 0 and `e2-small` at rank 1 created an `e2-small`.

Spot prices are regional, so letting Compute Engine pick the zone does not change the price.

#### Launch result

After `setMetadata` and the operation complete, the provider binds the VM's numeric ID from the VM it found by name and UID label, as `ownedNumericID` does on the per-type path, and builds the NodeClaim from the chosen type and zone.

On clusters where the provider creates the Node object (proposal 0016), `KubeLabels` come from the metadata rendered for the chosen type, as on the per-type path.

#### Adoption and duplicate VMs

Regional bulkInsert rejects a name that already exists in any zone of the region. A request allowing only `us-east4-a` for a name that existed in `us-east4-c` failed with `RESOURCE_ALREADY_EXISTS`, and of two concurrent requests for one name, pinned to different zones, one created the VM and the other failed with `RESOURCE_ALREADY_EXISTS`. Bulk requests therefore cannot duplicate a VM.

The per-type path uses zonal `instances.insert`, which checks only its own zone, so it must never run while a bulk operation for the same NodeClaim could still create a VM. The provider uses the per-type path for a NodeClaim only after every bulk operation it started for that NodeClaim has finished, as seen by this controller process, and only when no VM with the name exists in the region. A 5xx response, a poll timeout, a denied poll or a cancelled context leaves the outcome unknown: the launch returns an error, and the provider keeps the running operation per NodeClaim UID in memory, so a retry resumes polling it. An empty lookup does not prove that an operation failed, so a NodeClaim whose bulk outcome is unknown to this process never uses the per-type path: its retries use bulkInsert only, and a bulk retry cannot create a second VM. After a controller restart the provider cannot tell which NodeClaims had bulk operations, so this applies to every NodeClaim that existed before the restart and has not launched. If bulkInsert cannot serve such a NodeClaim, its launch keeps failing until core's launch timeout (5 minutes) deletes it; core then provisions a new NodeClaim with a new name, which cannot collide with a VM the old operation creates, and garbage collection removes that VM. Every fallback to the per-type path in this proposal is subject to this rule; where the rule forbids it, the launch returns a retryable error instead.

Every adoption site (`Create`'s lookup before launch, `Adopt` for node classes that are not ready, and the per-type path's lookup) treats a VM that carries this NodeClaim's UID label but no `kube-env` as a launch that stopped before `setMetadata`, for example because the controller restarted. Unless this process is still running the bulk operation that created it, in which case the launch resumes polling and completes it, the adoption site deletes that VM and launches again, instead of completing it from inputs that may have changed since the request. A VM with another NodeClaim's UID is never deleted or adopted; it is an ownership conflict, as today. If a NodeClaim is deleted while its bulk operation runs, a VM the operation creates afterwards has no NodeClaim and is removed by the existing garbage collection, as an orphaned per-type VM is today. VMs that are `STOPPING` or `TERMINATED` are not adopted. `RESOURCE_ALREADY_EXISTS` adopts a complete VM as today.

#### Failures

A failed request reports status per zone (`perLocationStatus`) and at most one machine type in its error details. Operation errors wrap the cause in `VM_MIN_COUNT_NOT_REACHED`, so classification scans every error and ignores that code. The stockout codes below are taken from Compute Engine's documentation; a stockout could not be forced in testing.

- **Stockout.** `ZONE_RESOURCE_POOL_EXHAUSTED`, `ZONE_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS`, and the new `REGION_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS` mark every offering the request offered (each member in each allowed zone where it is offered and not already marked) unavailable for the stockout TTL, and the provider moves to the next request. Offerings already marked are not marked again, so their TTLs are not extended.
- **Unsupported configuration.** `configuration_availability` and `MACHINE_TYPE_UNSUPPORTED` mark only the machine type and zone in the error details, for the unsupported-configuration TTL from proposal 0010. The location policy applies to the whole request, so the request is reissued without that machine type. Without a machine type and zone in the details, the request falls back to the per-type path.
- **Quota.** Today a quota error marks the instance type in every zone. When `quotaInfo` names a machine family quota (for example `C2D_CPUS`), the provider marks that family's candidates in every zone for the quota TTL and reissues the same request without them. A regional quota (`CPUS`, `PREEMPTIBLE_CPUS`, `INSTANCES`) applies to every candidate of the capacity type, so it ends the bulk attempt for that capacity type as insufficient capacity, and the Spot to on-demand fallback applies. A GPU or disk quota marks the candidates that use it. With `--quota-exceeded-ttl=0`, quota errors are returned without marking, as today.
- **Rejected candidate.** An HTTP 400 naming one machine type drops that type from bulk requests for this node class, for the unsupported-configuration TTL, and reissues the request once. Any other 400 falls back to the per-type path.
- **Pod range exhaustion.** `IP_SPACE_EXHAUSTED*` reissues the request with the next pod range, as the per-type path does; after the last range the launch fails, as today.
- **Rate limits.** Compute Engine [allows](https://docs.cloud.google.com/compute/docs/troubleshooting/troubleshooting-bulk-vm-creation) 20 bulk requests per second and 10 bulk operations running at once; Google does not document whether the limit is per project or per region, so the limiter assumes per project. A client-side limiter keeps the controller within both. A launch that would wait longer than a few seconds for a slot uses the per-type path instead, and a `rateLimitExceeded` response falls back the same way.
- **Unrecognized operation errors** fall back to the per-type path without marking offerings.
- **Not applicable.** No eligible zone, no renderable candidate, or a lookup failure (region zones, cluster config, source template) uses the per-type path without calling bulkInsert.
- **Time budget.** No new bulk request for one capacity type starts after 60 seconds, about three requests; a running operation is awaited, and the remaining candidates use the per-type path. Bulk requests for both capacity types therefore start within the first 2 minutes of a launch, and the operations they await finished within 30 seconds in testing, which leaves the per-type path most of core's 5-minute launch timeout.

#### Permissions

bulkInsert needs `compute.instances.create`, and completing the metadata needs `compute.instances.setMetadata`, which the controller already has. Polling a regional operation needs `compute.regionOperations.get`, which is new. The provider checks that it holds the permission at startup and every 10 minutes, and uses bulkInsert only while it does; without it, launches use the per-type path, subject to the rule in [Adoption and duplicate VMs](#adoption-and-duplicate-vms), and the provider emits an event and a metric. A poll that is denied anyway, because the permission was removed during a launch, leaves the outcome unknown and is handled as described in [Adoption and duplicate VMs](#adoption-and-duplicate-vms).

#### Observability

Metrics count bulk requests by outcome (launched, stockout, quota, rejected, rate limited, indeterminate) and fallbacks to the per-type path by reason, so a persistent problem shows up instead of silently disabling bulk launches.

#### Observed behavior

Requests for one Spot VM in `us-east4`, timed from the call until the operation was done:

| Request                                                                                                                       | Time         | Result                                                          |
|-------------------------------------------------------------------------------------------------------------------------------|--------------|-----------------------------------------------------------------|
| `instances.insert`, `e2-small`, one zone                                                                                      | 11.8s        | created                                                         |
| bulkInsert, `e2-small`, one zone                                                                                              | 14.2s        | created                                                         |
| bulkInsert, `e2-small`, three zones                                                                                           | 15.6s, 21.3s | created in the zone Compute Engine chose                        |
| bulkInsert, `e2-micro`, `e2-small` and `e2-medium` in one rank, three zones                                                   | 12.7s        | created                                                         |
| bulkInsert, the same three types in three ranks, three zones                                                                  | 16.1s        | created                                                         |
| bulkInsert, type missing from the allowed zone at rank 0                                                                      | 15.9s        | created from rank 1                                             |
| bulkInsert, incompatible type at rank 0                                                                                       | 3.1s         | HTTP 400 for the whole request, no VM                           |
| bulkInsert, name that exists in another zone                                                                                  | 20.0s        | `RESOURCE_ALREADY_EXISTS`, no VM                                |
| bulkInsert of a GKE COS 1.36 image without `kube-env` and `kubelet-config`, keys set in `STAGING`                             | 24.3s        | keys downloaded on the first attempt                            |
| The same, keys set after boot started                                                                                         | 26.1s        | `configure.sh` retried every 10s, then continued                |
| bulkInsert, `c4a-standard-1` with an `arm64` Hyperdisk boot disk at rank 0, `e2-small` with an `amd64` PD boot disk at rank 1 | 16.0s        | created the `c4a-standard-1`                                    |
| Two concurrent bulkInserts for one name, one allowing only `us-east4-a`, the other only `us-east4-b`                          | 16.2s, 24.0s | one VM; the other request failed with `RESOURCE_ALREADY_EXISTS` |

Each row is a single request. The rows with GKE's image show that the guest reached the `kube-env` download 11.5 to 12 seconds after it started, independently of when the operation completed; time to a Ready node was not compared with `instances.insert`. In exchange for a slower operation, a stockout costs one request for up to 20 machine types in every allowed zone, instead of one request per type. Definitive failures fall back to the per-type launch, and the metadata the node boots with is the per-type rendering.

---

## Risks and Mitigations

| Risk                                                                  | Likelihood | Impact | Mitigation                                                                                                                                                                              |
|-----------------------------------------------------------------------|------------|--------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| GKE stops retrying the `kube-env` or `kubelet-config` download        | Low        | Medium | The keys are normally set before the guest reads them; a node that fails to bootstrap is replaced at the registration timeout; e2e covers each GKE minor                                |
| A machine-specific value moves into another metadata key              | Low        | Medium | The provider renders the per-type metadata; e2e checks allocatable and labels on mixed-size launches                                                                                    |
| Compute Engine rejects a request because one candidate cannot use it  | Low        | Low    | Disk pre-filtering and family separation; a 400 naming a type drops it and retries; other 400s fall back to the per-type path                                                           |
| A bulk operation takes a few seconds longer than one insert           | High       | Low    | Fewer failed calls during shortages; see [Observed behavior](#observed-behavior)                                                                                                        |
| Without topology constraints, on-demand nodes concentrate in one zone | Medium     | Low    | Today's random zone choice is not a spread guarantee either; workloads that need spread set topology spread constraints, which reach the NodeClaim                                      |
| Large scale-ups exceed 10 running bulk operations                     | High       | Medium | At 15 to 25 seconds per operation, 10 slots serve about 30 launches a minute; the rest use the per-type path. Batching NodeClaims is listed under [Future Direction](#future-direction) |
| Controller role lacks `compute.regionOperations.get` after upgrade    | High       | Low    | Per-type launches until the permission appears, an event and a metric, and the permission in `deploy/iam/karpenter-controller-role.yaml`                                                |

---

## Test Plan

### Unit Tests

- Requests: candidates are split by request-level properties and the bootstrap release, selections by disks, at most 20 types and 20 selections, in price order.
- Ranking: on-demand gets one rank per price; Spot bands take every type within 5% of the band's cheapest type.
- Metadata: the request omits `kube-env`, `kubelet-config` and `kube-labels`; the keys set after placement equal the per-type rendering for the chosen type and zone; `setMetadata` resends existing items with the fingerprint and retries a conflict; every adoption site deletes this NodeClaim's VM without `kube-env` unless this process is still running its operation, and never deletes or adopts a VM with another NodeClaim's UID and does not adopt `STOPPING` or `TERMINATED` VMs.
- Filtering: candidates that cannot use the node class's disks are dropped; family-specific node class settings keep families apart.
- Failures against a fake Compute Engine API: stockouts mark exactly the offered offerings; unsupported configuration marks only the reported offering; quota errors per metric kind; a 400 naming a type drops it and retries once; a retry resumes the running operation; `RESOURCE_ALREADY_EXISTS` adopts; without `regionOperations.get` launches use the per-type path; an unknown outcome (5xx, timeout, denied poll, restart) never leads to the per-type path for that NodeClaim, and a fallback the rule forbids returns a retryable error; a VM with another NodeClaim's UID is left untouched and fails the launch as an ownership conflict; this NodeClaim's VM outside the request is deleted without being completed; a `setMetadata` failure deletes the VM, and a VM that disappears counts as a stockout; Spot stockouts fall back to on-demand.

### E2E / Integration Tests

- Existing suites run through bulkInsert, since it becomes the launch path.
- New spec: a NodePool allowing several sizes and families launches nodes whose allocatable, instance-type, zone, machine-family and disk-type labels match the VM Compute Engine created.
- The e2e project's controller role needs the new permission, applied from `deploy/iam/karpenter-controller-role.yaml`.

---

## Acceptance Criteria

The feature is complete when:

- [ ] Launches go through bulkInsert by default, and every fallback reason is covered by unit tests.
- [ ] Nodes boot with the per-type metadata for the machine type and zone Compute Engine chose, and no VM is left running without it.
- [ ] A bulk launch never creates a second VM for a NodeClaim and never launches a machine type or zone the NodeClaim does not allow.
- [ ] Stockouts mark exactly the offerings a request offered, without extending existing marks.
- [ ] The controller role and docs include `compute.regionOperations.get`, and launches without it still succeed.
- [ ] Existing e2e suites and the new spec pass.

---

## Implementation Phases

### Phase 1 — Regional launch path

bulkInsert with one machine type per request and every allowed zone, with the machine-specific metadata set after placement: regional operation polling, read-back, deletion of incomplete VMs at adoption, incarnation binding, failure handling, the limiter, fallbacks, metrics, the IAM permission and docs.

### Phase 2 — Instance flexibility

Requests with up to 20 machine types: per-selection disks, request splitting, and ranking.

---

## Migration

Add `compute.regionOperations.get` to the controller's role. With Terraform from `deploy/terraform`, re-apply. With a custom role:

```bash
gcloud iam roles update ROLE_ID --project=PROJECT_ID --add-permissions=compute.regionOperations.get
```

Without it, nodes launch through the per-type path, and the controller emits an event and a metric naming the missing permission.

The role and the controller can be upgraded in either order.

### Upgrade and rollback

- **Upgrade.** VMs that an earlier version launched or was launching carry their full metadata, so the new version adopts them as today.
- **Rollback.** A VM that the new version created but had not yet completed has no `kube-env`. An earlier version adopts it without completing it, so the node waits in GKE's download retry until the NodeClaim's registration timeout replaces it. Only launches inside the few seconds between creation and `setMetadata` are affected.

### Behavior changes for release notes

- Launches go through regional bulkInsert. Compute Engine picks the zone with capacity, instead of the cheapest zone for Spot or a random zone for on-demand, and can pick any candidate machine type in the request.
- A successful launch's Compute Engine operation takes a few seconds longer; a stockout costs one request for up to 20 machine types in every allowed zone instead of one request per type.
- Beyond 10 concurrent bulk operations, launches use the per-type path.

---

## Alternatives Considered

### Keep per-type inserts and only shorten stockout TTLs

Proposal 0010 makes repeated attempts cheaper but still has the provider guess types and zones one call at a time.

### Share one rendering across machine types

Requests could carry the full metadata and include only machine types whose rendering is identical. kube-reserved, the GCFS cache size and `MEMORY_RESERVED_MB` grow with every vCPU and GiB, and the disk-type labels differ by family, so in `us-east4` almost every request would hold a single machine type.

### Size the node at boot

A provider script on the node could patch `kube-env` and `kubelet-config` after GKE downloads them. It depends on GKE's file paths, unit names and on-disk formats, all of which can change in any release. Setting the metadata after placement needs none of them.

### Strict price ranks for Spot

One rank per price always launches the cheapest Spot type with capacity, but ignores Compute Engine's preemption guidance. The 5% band follows Google's Spot recommendation and the AWS provider's default; strict ranks remain a small change if maintainers prefer them.

### Managed instance groups

MIGs support instance flexibility, but their lifecycle (resizes, repairs, autoscaling) conflicts with Karpenter owning each VM.

---

## Future Direction

- **Batching.** Merge identical launches from concurrent NodeClaims into one request with `count` set to the number of NodeClaims, as the AWS provider does with CreateFleet, to stay under the limit of 10 running bulk operations during large scale-ups.
- **Capacity advice.** Compute Engine's `advice.capacity` API (Preview) scores Spot obtainability and expected uptime per machine type and zone. It could prune candidates in the background; it is not suited to the launch path today.
- **Adoption read-back tests and docs**, requested in #868, can land independently of this proposal.

---

## Open Questions

1. **Spot band width.** The proposal uses 5%, following Google's Spot guidance and the AWS provider's default. Should Spot use strict price ranks, or a different width?
2. **Opt-out.** The proposal has no feature gate. Should the first release include a setting that keeps the per-type path, for clusters that hit an unforeseen incompatibility?
