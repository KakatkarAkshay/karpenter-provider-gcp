# GKE Sandbox Nodes

[GKE Sandbox](https://cloud.google.com/kubernetes-engine/docs/concepts/sandbox-pods) isolates Pods from the node's kernel. It has two sandbox types:

- `gvisor` runs Pods in gVisor, a user-space kernel.
- `microvm` runs each Pod in its own lightweight VM, using Kata Containers on Cloud Hypervisor.

A `GCENodeClass` with `spec.sandboxConfig` makes every node it launches a GKE Sandbox node of that type, the equivalent of a GKE node pool created with `--sandbox=type=gvisor` or `--sandbox=type=microvm`.

## gVisor

```yaml
apiVersion: karpenter.k8s.gcp/v1alpha1
kind: GCENodeClass
metadata:
  name: gvisor
spec:
  imageSelectorTerms:
    - family: ContainerOptimizedOS
      channel: cluster
  sandboxConfig:
    type: gvisor
---
apiVersion: karpenter.sh/v1
kind: NodePool
metadata:
  name: gvisor
spec:
  template:
    spec:
      nodeClassRef:
        group: karpenter.k8s.gcp
        kind: GCENodeClass
        name: gvisor
      taints:
        - key: sandbox.gke.io/runtime
          value: gvisor
          effect: NoSchedule
      requirements:
        - key: karpenter.sh/capacity-type
          operator: In
          values: ["spot"]
```

Workloads opt in with the `gvisor` RuntimeClass that GKE installs:

```yaml
spec:
  runtimeClassName: gvisor
```

## MicroVM

MicroVMs need nested virtualization, which the `GCENodeClass` must enable, as GKE requires `--enable-nested-virtualization` for microVM node pools. GCE offers nested virtualization only on Intel x86 machine types, not on E2, AMD or Arm, and GKE microVMs do not support GPUs or TPUs, so restrict the `NodePool` to Intel machine families:

```yaml
apiVersion: karpenter.k8s.gcp/v1alpha1
kind: GCENodeClass
metadata:
  name: microvm
spec:
  imageSelectorTerms:
    - family: ContainerOptimizedOS
      channel: cluster
  advancedMachineFeatures:
    enableNestedVirtualization: true
  sandboxConfig:
    type: microvm
---
apiVersion: karpenter.sh/v1
kind: NodePool
metadata:
  name: microvm
spec:
  template:
    spec:
      nodeClassRef:
        group: karpenter.k8s.gcp
        kind: GCENodeClass
        name: microvm
      taints:
        - key: sandbox.gke.io/runtime
          value: microvm
          effect: NoSchedule
      requirements:
        - key: karpenter.k8s.gcp/instance-family
          operator: In
          values: ["n2", "c3", "c4"]
        - key: karpenter.k8s.gcp/instance-gpu-count
          operator: DoesNotExist
```

Workloads opt in with the `microvm` RuntimeClass, whose handler is `kata-clh`. GKE sets a fixed Pod overhead on it, which Karpenter includes when it sizes nodes:

```yaml
spec:
  runtimeClassName: microvm
```

GKE documents microVMs as generally available from GKE 1.37.0-gke.4713000. GKE 1.36 node pools already accept the `microvm` type and render its runtime; a microVM Pod ran on a GKE 1.36.6 node, but GKE supports it only from 1.37.

## What Karpenter sets on a sandbox node

Like GKE, Karpenter labels every sandbox node `sandbox.gke.io/runtime=<type>` and registers it with the taint `sandbox.gke.io/runtime=<type>:NoSchedule`. The RuntimeClass of the sandbox type adds the matching node selector and toleration to Pods that use it, so only sandboxed Pods and DaemonSets that tolerate the taint run there.

Karpenter treats `sandbox.gke.io/runtime` as a well-known label. Instance types of a sandbox `GCENodeClass` carry `sandbox.gke.io/runtime In [<type>]`, and instance types of every other `GCENodeClass` carry `sandbox.gke.io/runtime DoesNotExist`, so Pods that use a sandbox RuntimeClass are only provisioned onto sandbox nodes of that type.

## The sandbox taint on the NodePool

GKE's cluster autoscaler reads a node pool's taints from its template. Karpenter's scheduling simulation only sees the taints declared on the `NodePool`, so a `NodePool` that uses a sandbox `GCENodeClass` must declare `sandbox.gke.io/runtime=<type>:NoSchedule` in `spec.template.spec.taints`. Without it, Karpenter would launch sandbox nodes for Pods that do not tolerate the taint, which then never schedule there.

Until the taint is declared, the `NodePool` gets no instance types, and Karpenter publishes a `MissingSandboxTaint` warning event on it:

```sh
kubectl get events --field-selector reason=MissingSandboxTaint
```

## Where the runtime comes from

GKE configures the sandbox runtime in the node's bootstrap metadata. Compared with a plain node pool's instance template, a sandbox node pool's template adds:

- for `gvisor`, the `CONTAINERD_SANDBOX_*` and `GVISOR_*` `kube-env` entries that register the `gvisor` containerd runtime handler (`io.containerd.runsc.v1`), and a `gvisor` entry in `RENDERED_INSTALLABLES` that installs `runsc` and its containerd shim when the node boots;
- for `microvm`, a `microvm` entry in `RENDERED_INSTALLABLES` that installs Cloud Hypervisor, `virtiofsd`, the Kata guest kernel and image, and a Kata installer that registers the `kata-clh` containerd runtime handler in a containerd drop-in; the instance also has nested virtualization enabled. Containerd loads that drop-in once the `gke-containerd-config` installer, which GKE 1.36 templates render for every pool, has configured it, so Karpenter also takes that installer from the sandbox pool when the bootstrap pool runs an older GKE version that renders none;
- the label and taint above.

GKE pins these installers to the sandbox pool's node version. Karpenter copies the runtime from the instance template of a GKE node pool in the cluster with the same sandbox type. The rest of the node's bootstrap metadata still comes from the [bootstrap pool](bootstrap-pool.md), and Karpenter drops any sandbox runtime it would otherwise inherit from that pool. See [GKE Sandbox pools](bootstrap-pool.md#gke-sandbox-pools) for how the sandbox pool is selected and when Karpenter creates `karpenter-fallback-<type>`.

GKE manages the `gvisor` and `microvm` RuntimeClasses as cluster add-ons: `gvisor` was present on a GKE 1.35 cluster while its only gVisor pool had zero nodes, and `microvm` on a GKE 1.36 cluster before it had any microVM pool. If `kubectl get runtimeclass <type>` returns nothing, Pods that name it are rejected at admission and Karpenter never sees them; scale a sandbox pool of that type to one node once.

The sandbox pool can have zero nodes. The runtime installers match the sandbox pool's node version, while the node image comes from `imageSelectorTerms`, so select images that follow the cluster version (as `channel: cluster` does) and keep the sandbox pool upgraded with the cluster; GKE does this when node auto-upgrade is on. Keep the [bootstrap pool](bootstrap-pool.md) upgraded with the cluster too: a bootstrap pool older than the node image can lack installers the sandbox runtime depends on, which Karpenter then takes from the sandbox pool. Karpenter keeps using the selected sandbox pool while it is being upgraded.

`NodePoolTemplateReady` is `False` on a sandbox `GCENodeClass` while no sandbox pool of its type is available; the condition message names the cause.

## Requirements and limits

- The sandbox pool's template must carry the installer of its type in `RENDERED_INSTALLABLES`, as GKE 1.35 templates do for `gvisor` and GKE 1.36 templates do for `microvm`; with an older template, sandbox launches fail with `sandbox node pool template has no <type> installable`.
- `gvisor` supports only Container-Optimized OS: a `GCENodeClass` with `sandboxConfig.type: gvisor` is rejected when its `imageFamily` or `imageSelectorTerms` select Ubuntu. GKE also supports Ubuntu for `microvm`, which is not verified with Karpenter.
- `microvm` requires `advancedMachineFeatures.enableNestedVirtualization: true`. Karpenter does not filter instance types for it: a machine type without nested virtualization boots, but microVM Pods fail to start there, so restrict the `NodePool` as shown above.
- The limitations described in [GKE Sandbox](https://cloud.google.com/kubernetes-engine/docs/concepts/sandbox-pods#limitations) apply: for example, gVisor Pods cannot use privileged containers, host path volumes or port forwarding, and microVM Pods cannot use `hostNetwork`.
- Sandbox nodes on Arm machine types are not verified with Karpenter: the runtime settings come from the sandbox pool, so use a sandbox pool of the same architecture.
- GPU sandbox nodes are not verified with Karpenter; GKE supports only some GPU models and the `default` and `latest` drivers in gVisor sandboxes, recommends against GPU time-sharing there, and does not support GPUs in microVMs.
