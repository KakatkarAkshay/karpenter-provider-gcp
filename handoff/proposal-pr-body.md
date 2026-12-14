#### What type of PR is this?

documentation

#### What this PR does / why we need it:

Adds proposal 0018, following up on the discussion in #868: launch nodes through regional `bulkInsert` with an instance flexibility policy, so Compute Engine chooses the machine type and zone by capacity instead of the provider trying one type and zone per `instances.insert` call.

- A GKE node's bootstrap metadata depends on its machine type, so the request omits `kube-env`, `kubelet-config` and `kube-labels`, and the provider sets them with `setMetadata` for the machine type and zone Compute Engine chose. The VM is visible in `STAGING` before the guest boots, and GKE's `configure.sh` retries those downloads anyway, so nodes boot with exactly today's per-type metadata and no node-side changes.
- One request can then offer up to 20 machine types of any size and family, in every zone the NodeClaim allows, in price order.
- No feature gate. Definitive failures fall back to today's per-type path, including a missing `compute.regionOperations.get` permission.
- A stockout marks every offering in the request unavailable, since Compute Engine checked all of them.
- Two implementation PRs, listed in the proposal, follow once it is agreed.

The proposal includes timings and error cases from test requests in a real project, including GKE COS VMs booted with the metadata set after placement.

**Spot ranking.** The proposal ranks Spot in 5% price bands so Compute Engine can pick the type least likely to be preempted within a band, close to the AWS provider's default `price-capacity-optimized` strategy. If you'd rather keep launches strictly cheapest-first, I'm happy to switch Spot to one rank per price, as on-demand does.

#### Related proposal (if applicable):

proposals/0018-bulk-insert-instance-flexibility.md

#### Which issue(s) this PR fixes:

None.

#### Docs and examples

- [x] `docs/` and `examples/` updated (or this PR does not affect user-facing behaviour, configuration, or APIs)
