# Handoff: regional bulkInsert with instance flexibility

## Status of §5 (2026-12-15 IST, implementing agent)

**Done** (code and unit tests only; `make ci` passes on every branch; commits are DCO-signed off but **not GPG-signed**, so re-sign them before any PR):

- §5.1 on this ref, as two commits after the `handoff/` commit:
  - `feat(instance): launch through regional bulkInsert and set machine metadata after placement`. Files: `bulk_request.go` (rendering, ranks, request grouping, `requestId`), `bulk_insert.go` (orchestration, 2 min per capacity type, resume of an unknown outcome with the same `requestId`), `bulk_metadata.go` (watch for the VM, membership/zone check, `setMetadata` with fingerprint and 412 retry, adoption checks) and `bulk_failure.go` (stockout, quota metric, unsupported, 400, IP exhaustion, 5xx). Every adoption site skips `STOPPING`/`TERMINATED` VMs and deletes a VM without `kube-env` unless a tracked bulk request may still complete it. The prototype's `BulkFlexibleInsert` gate is still there; removing it is a later PR.
  - `perf(nodepooltemplate): reuse the resolved source template for 30s`. Concurrent resolutions share one walk.
- §5.2: the source template is now cached; cluster config, zones and bootstrap release were already cached; bulk candidates render concurrently. The time from `Create` entry to the bulkInsert call is logged as `sinceCreate` on `Creating instance via regional bulkInsert`.
- §5.3, each on its own branch from upstream `main` `e0038fc2`:
  - `fix/disk-category-instance-types`: the instance type catalog drops types that cannot attach an explicit boot or data disk category.
  - `fix/n2-hyperdisk-compatibility`: N2 loses Hyperdisk Balanced, and keeps Hyperdisk Extreme only on predefined types with at least 80 vCPUs ([N2 disks](https://cloud.google.com/compute/docs/general-purpose-machines#n2_disks)).

**Not done:** the report to the PD CSI driver project about N2; the per-request rate limiter, permission fallback, metrics and gate removal (later PRs); proposal evidence; everything that needs Compute Engine.

**Claude must verify on a cluster:**

1. `setMetadata` lands before the guest reads `kube-env` on every launch of the benchmark. Check the serial console for a boot that started without it.
2. Real bulk error shapes match `bulk_failure.go`: quota `metricName` (`CPUS`, `PREEMPTIBLE_CPUS`, `<FAMILY>_CPUS`, GPU, `LOCAL_SSD`), `MACHINE_TYPE_UNSUPPORTED` naming a member type, `VM_MIN_COUNT_NOT_REACHED` beside the real cause, and `REGION_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS`.
3. The controller's service account can call `regionOperations.get`, `instances.setMetadata` and `instances.list` with a filter.
4. Resending the same `requestId` after a controller restart does not create a second VM.
5. `sinceCreate` against the 1.8s baseline, then the 5-launch benchmark.
6. A VM placed in a zone or type outside the request is deleted (unit-tested only).

Written 2026-12-14 (IST). Re-verify everything before acting.

## 0. Getting the work

```bash
git clone git@github.com:KakatkarAkshay/karpenter-provider-gcp.git && cd karpenter-provider-gcp
git remote add upstream git@github.com:karpenter-gcp/karpenter-provider-gcp.git
git fetch origin refs/handoff/bulk-insert-flexibility:refs/heads/handoff/bulk-insert-flexibility
git checkout handoff/bulk-insert-flexibility
```

`refs/handoff/bulk-insert-flexibility` is a hidden ref (not listed as a branch). It is based on upstream `main` and holds:

1. `feat(instance): add regional bulkInsert launch path behind a feature gate`: the original prototype (single machine type per zone per request, full metadata, gate `BulkFlexibleInsert`).
2. `wip(instance): start reworking bulk launches toward proposal 0018`: partial rework. **The package does not build** (`bulk_insert.go` passes a removed trailing `bool` to `buildInstance`). Expected; see §5.
3. The `handoff/` commit with this file, `scripts/`, `data/` and `proposal-pr-body.md`. Drop this commit before any PR.

The proposal is on the visible branch `docs/bulk-insert-proposal` of the same repository: one signed, DCO-signed-off commit on upstream `main` adding `proposals/0018-bulk-insert-instance-flexibility.md` (status `Provisional`). Not opened as a PR.

### Scope for the implementing agent

You have no cloud or cluster access. Do the code work only: implementation, unit tests, `make ci`, commits on this branch. Anything that needs Compute Engine or a cluster (probes, deploying a test image, benchmarks, batching settings on the test cluster, cleanup) is done afterwards by Claude in Akshay's local session. The scripts in `scripts/` are reference material for how the probes and benchmarks were run.

## 1. Decisions already made by Akshay (do not re-ask)

- **No feature gate** upstream. Definitive failures fall back to the per-instance-type insert path. An opt-out is listed only as an open question in the proposal.
- **Ranks:** on-demand one rank per price; Spot 5% price bands (types within 5% of a band's cheapest share a rank). The PR description offers to switch Spot to strict price ranks.
- **Design: machine-specific metadata after placement.** The bulk request omits `kube-env`, `kubelet-config` and `kube-labels`. The controller polls for the VM (visible in `STAGING` before the guest boots), checks the NodeClaim UID label, renders those three keys with today's per-type code for the chosen machine type and zone, and calls `setMetadata` (existing items + 3 keys + fingerprint). No node-side scripts and no changes to GKE's boot files. Rejected: one shared rendering across types (almost always one type per request) and a node-side boot script (depends on GKE file formats).
- **Adoption:** every adoption site deletes a VM without `kube-env` and relaunches; never adopt `STOPPING`/`TERMINATED` VMs.
- **PR order:** the proposal PR first; implementation PRs only after it merges. PRs come from Akshay's personal GitHub account with signed, DCO-signed-off commits; the proposal PR is one commit. Akshay reads branches before PRs open. Claude (in Akshay's local session) creates the PRs; the implementing agent should not.
- **Disk fixes** (separate upstream PRs, approved):
  1. Instance types are not filtered by an explicit node class disk `category` (boot or data). A node class pinned to `pd-balanced` still gets n4/c4 offered, every launch fails with GCE 400, and the offering is not marked unavailable. Filter in the instance type provider so scheduling and both launch paths never see incompatible types.
  2. PD CSI compatibility data marks n2 as Hyperdisk Balanced/Extreme capable; GCE refused Hyperdisk Balanced on `n2-highcpu-2` (N2 needs account-team enablement for Hyperdisk Balanced; Hyperdisk Extreme needs at least 80 vCPUs on N2). Correct it in `pkg/providers/disktype` like the existing n4/c4a patch and z4m filter, and report it to the PD CSI driver project.
- **Batching:** Karpenter's `BATCH_IDLE_DURATION`/`BATCH_MAX_DURATION` on the test cluster were 5s/30s; Akshay approved returning them to the 1s/10s defaults there.

## 2. Upstream context

- Merged by Akshay: #864, #866, #868. Open: #867 (GKE Sandbox nodes, review required).
- On #868, maintainer dm3ch asked for a proposal before a bulk insert PR, wants an explanation of what and why, prefers default-on if it is shown to be safe, and prefers small self-contained PRs.
- #218 (dm3ch's Cloud Billing pricing PR, draft since 2026-06-10): Akshay asked whether dm3ch will rebase and revive it or let Akshay open a rebased PR. Awaiting reply. Not related to this work.
- Proposal numbers 0012 and 0015 are claimed by open PRs #786 and #837.

## 3. Facts established

Compute Engine (docs plus live probes in `us-east4`, Spot, single samples):

- Up to 20 machine types across 20 instance selections; per-selection overrides are only `machineTypes`, `rank`, `disks`, `minCpuPlatform`. Compute Engine never weighs price, only rank; within a rank it prefers unused reservations and lower Spot preemption likelihood; Google recommends one rank for Spot. Bulk flexibility GA since 2026-02-12. Limits: 20 bulk requests/s and 10 concurrent bulk operations (scope undocumented).
- Failed operations report `perLocationStatus` per zone and wrap the cause in `VM_MIN_COUNT_NOT_REACHED`.
- `instances.insert` e2-small: 11.8s. bulkInsert one zone 14.2s; three zones 15.6s and 21.3s; three types in one rank 12.7s; three ranks 16.1s.
- A type not offered in the allowed zone is skipped. An incompatible boot disk type at any rank rejects the whole request with a synchronous HTTP 400 (`pd-balanced disk type cannot be used by n4-standard-2 machine type`), so pre-filtering by disk is required.
- Regional name uniqueness: a name existing in another zone gives `RESOURCE_ALREADY_EXISTS`; two concurrent requests for one name pinned to different zones created exactly one VM.
- Per-selection `disks`: `c4a-standard-1` with an arm64 image on Hyperdisk Balanced at rank 0 and `e2-small` with an amd64 image on PD Balanced at rank 1 created the arm64 `c4a-standard-1`. Overrides match disks by `deviceName`; the provider's boot disk currently has no explicit `DeviceName`.
- Metadata after placement, with GKE 1.36.6 COS image `projects/gke-node-images/global/images/gke-1366-gke1146000-cos-129-19506-625-25-c-pre` and GKE's generic `user-data` and `configure-sh` (`data/probe-meta.json`), dummy keys, no credentials:
  - Keys set late: `configure.sh` ran `retry-forever 10 curl --fail` for `kube-env` and `kubelet-config` and continued once they were set.
  - Keys set while `STAGING` (VM visible 9.9s after the request, `setMetadata` accepted 1s later): the guest downloaded both on the first attempt at 11.5s uptime.
- Do not probe with large machine types: an `m2-ultramem-208` Spot probe was created despite `M2_CPUS` quota 0, because Spot draws on `PREEMPTIBLE_CPUS`.
- IAM: the controller role already has `compute.instances.setMetadata`; `compute.regionOperations.get` is new.

GKE node boot (1.36.6): `kube-node-installation.service` runs `configure.sh`, which downloads `kube-env` and `kubelet-config`; then `kube-node-configuration.service` runs `configure-helper.sh` (GCFS, installables including `MEMORY_RESERVED_MB`, kubelet). Machine- or zone-specific values all live in `kube-env` (zone, GCFS cache, `MEMORY_RESERVED_MB`/`MACHINE_TYPE` installable args, swap, local SSD, GPU, per-arch server binary, registration labels and taints), `kubelet-config` (kube-reserved) and `kube-labels`. The PD CSI node driver reads `disk-type.gke.io/*` node labels once at registration, so those labels must be present when the kubelet registers.

AWS provider (reference): one CreateFleet can carry several launch templates; Spot uses `price-capacity-optimized`, on-demand `lowest-price`; per-override ICE errors mark offerings (3m TTL); candidates truncated to the 60 cheapest with minValues; identical concurrent CreateFleet calls are batched with `count=N`.

## 4. Benchmarks so far (e2-standard-4 Spot, us-east4-a, seconds from pod creation)

Method: `scripts/bench.py <mode> <runs>` creates a pause pod with a nodeSelector and toleration for a dedicated GKE node pool `bench-gke` (modes starting with `gke`, autoscaling 0..1, taint `bench=gke`) or a Karpenter NodePool `bench-karpenter` (taint `bench=karpenter`, `consolidateAfter: 0s`), records node registered, Ready and pod Running, then tears down. With `BENCH_ARTIFACTS=<dir>` it also saves serial logs, VM timestamps and CSRs; `scripts/timeline.py <artifact-base> '<serial patterns>'` prints a timeline.

| Path | Ready | Average |
|---|---|---|
| GKE managed node pool, 5 runs | 34, 36, 40, 38, 40 | 37.6 (pod Running 43.6) |
| Karpenter, prototype bulk path, 3 runs | 50, 46, 50 | 48.7 |

Traced (`data/*.timeline.txt`): GKE VM created +4.9, started +11.8; Karpenter VM created +9.8, started +17.9. After the VM starts both are identical (about 21-22s to the end of node configuration; kubelet CSRs approved immediately). The gap is entirely before the VM starts:

1. Batching at 5s idle (NodeClaim created +5.6s after the pod). Defaults approved (§1).
2. About 1.8s between NodeClaim and the Compute Engine call (rendering and lookups): cache or pre-render.
3. bulkInsert create-to-start about 1.2s slower than a managed instance group.

Under 20s is not reachable with a new VM (VM start to Ready alone is about 26-28s; create to start about 7s). Only existing capacity gets there: running headroom (Karpenter core CapacityBuffer, gate `capacityBuffer`, 1-4s) or suspended standby nodes (GKE standby capacity buffers; Google documents about 20-35s resume). Not decided.

Claude will run the final comparison after your implementation, 5 launches each, same instance type: GKE managed pool, Karpenter per-type path (gate off), and the proposal's design. Target: Karpenter within 2-5s of GKE, ideally faster.

## 5. Remaining work, in order

1. **Implement the proposal in `pkg/providers/instance/bulk_insert.go`** on this branch:
   - Render each candidate with the existing per-type `buildInstance` (real zone and type). Request properties = rendered properties minus `kube-env`, `kubelet-config`, `kube-labels`. Split candidates into requests by the remaining properties and the bootstrap release; use per-selection `disks` only when disk lists differ, with an explicit boot `DeviceName` (otherwise split by disks); keep separate requests per machine family when the node class sets a minimum CPU platform, advanced machine features or Confidential VM.
   - Ranks: on-demand per price, Spot 5% bands. Requests are consecutive price-ordered chunks of at most 20 types and 20 selections. Truncate candidates to the 60 cheapest with core `InstanceTypes.Truncate`; if minValues fails, use the per-type path.
   - Launch: `BulkInsert` with `requestId` = UUIDv5 of the NodeClaim UID plus a hash of the body. While the regional operation runs, list instances filtered by name about once a second. When the VM appears with this NodeClaim's UID label, render the three keys for the chosen type and zone (same pod range) and call `setMetadata` with the fingerprint; retry 412 for up to 30s; VM gone counts as a stockout for that type and zone; any other failure deletes the VM and fails the launch. After the operation completes, check the type is a request member and the zone was allowed (else delete), bind the numeric ID, and set `KubeLabels` from the rendered metadata.
   - Failures: a stockout marks every offered (type, allowed zone, not yet marked) offering for the stockout TTL; `configuration_availability`/`MACHINE_TYPE_UNSUPPORTED` mark the reported pair and drop that type; quota by `quotaInfo` metric (family quota marks the family; regional CPUS/PREEMPTIBLE_CPUS/INSTANCES end bulk for that capacity type); an HTTP 400 naming a type drops it for that node class and retries once; pod range exhaustion moves to the next range; indeterminate outcomes (5xx, timeout, cancellation) return an error without fallback, and the running operation is kept per NodeClaim UID in memory and resumed; a definitive failure falls back to the per-type path only if no VM with the name exists in the region; at most 2 minutes of bulk requests per capacity type; Spot-to-on-demand fallback unchanged.
   - Adoption sites (`adoptEarlierInstance`, `Adopt`, the per-type path's lookup) delete a VM without `kube-env` and return a retryable error.
   - For the upstream PRs later: client-side limiter, permission fallback for `regionOperations.get`, metrics, removal of the gate. Two PRs per the proposal: phase 1 regional launch path with metadata after placement, phase 2 multiple machine types per request.
2. **Latency in code:** cache or pre-render so the Compute Engine call starts sooner than ~1.8s after the NodeClaim (for example cache the source template, cluster config, image and bootstrap release lookups, and render candidates concurrently). Keep it measurable: log the time from `Create` entry to the bulkInsert call.
3. **The two disk fixes**, each on its own branch from upstream `main` (`fix/disk-category-instance-types`, `fix/n2-hyperdisk-compatibility`), with tests.
4. Leave a short summary at the top of this file of what was done, what was not, and anything Claude must verify on a cluster.

Done later by Claude, not you: deploying a test image, the 5-launch benchmark (GKE pool, per-type path, proposal build), batching settings on the test cluster, updating the proposal evidence, opening PRs, and cleaning up the test node pool `bench-gke`, NodePool `bench-karpenter`, namespace `kpg-bench`.

## 6. Repository conventions

- Conventional commits; DCO sign-off (`git commit -s`) and signed commits for upstream.
- `make ci` runs lint, codegen verification, tests; commit before `verify-codegen` (it diffs the tree). golangci-lint v2.15.0 with gocyclo limits. `make toolchain` installs tools into `$(go env GOPATH)/bin`.
- No multi-line comments that explain what code does. No hacks or skipped checks. Don't post GitHub comments unless Akshay asks. Present times in IST. Ask Akshay before architecture or policy decisions.
