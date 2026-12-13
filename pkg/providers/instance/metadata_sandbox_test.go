/*
Copyright 2026 The CloudPilot AI Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package instance

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/yaml"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/metadata"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/nodepooltemplate"
)

// sandboxPoolKubeEnv holds the kube-env entries a GKE 1.35 node pool with
// sandboxConfig.type GVISOR has and a pool without it does not.
const sandboxPoolKubeEnv = `CONTAINERD_SANDBOX_POD_ANNOTATIONS: '"dev.gvisor.*", "gke-pod-snapshot-*"'
CONTAINERD_SANDBOX_RUNTIME_ENGINE: /home/containerd/usr/local/sbin/runsc
CONTAINERD_SANDBOX_RUNTIME_HANDLER: gvisor
CONTAINERD_SANDBOX_RUNTIME_ROOT: /run/containerd/runsc
CONTAINERD_SANDBOX_RUNTIME_TYPE: io.containerd.runsc.v1
GVISOR_CONTAINERD_SHIM_PATH: /home/containerd/usr/local/bin/containerd-shim-runsc-v1
GVISOR_CORE_TAGS: "true"
GVISOR_ENABLE_SMT: "true"
GVISOR_PLATFORM: xemu
GVISOR_REPRODUCE_NFTABLES: "true"
`

const gvisorInstallableJSON = `{"gvisor":{"kind":"container","apiVersion":"installable.gke.io/v1","metadata":{"name":"gvisor","annotations":{"components.gke.io/layer":"node-boot"}},"os":"linux","arch":"MULTI","version":"20260727.0_RC04","remoteURL":"us-east4-artifactregistry.gcr.io/gke-release/gke-release/gke-gvisor-installer:20260727.0_RC04","digest":"aff8fcbb08adb8229bd5749208bd68a9155eeeaaee7fce6bff4d2ab4ec7c883f","digestAlgo":"sha256","run":{"ctrArgs":["--mount=type=bind,src=/,dst=/host,options=rbind","--privileged"]}}}`

func sandboxPoolInstallables() string {
	return strings.Replace(sourcePoolInstallables, `'{"advanceddatapath"`, `'{"gvisor":`+gvisorInstallableJSON+`,"advanceddatapath"`, 1)
}

func sandboxTemplateMetadata(kubeEnv string) *compute.Metadata {
	return computeMetadataValues(map[string]string{
		metadata.KubeLabelsKey: "sandbox.gke.io/runtime=gvisor",
		metadata.KubeEnvKey:    requiredSourceKubeEnv + kubeEnv + "KUBELET_ARGS: --register-with-taints=sandbox.gke.io/runtime=gvisor:NoSchedule\n",
	})
}

type sandboxTemplateProvider struct {
	nodepooltemplate.Provider
	sandboxType v1alpha1.SandboxType
	metadata    *compute.Metadata
	err         error
}

func (f sandboxTemplateProvider) GetSandboxTemplateMetadata(_ context.Context, sandboxType v1alpha1.SandboxType) (*compute.Metadata, error) {
	if want := cmp.Or(f.sandboxType, v1alpha1.SandboxTypeGVisor); sandboxType != want {
		return nil, fmt.Errorf("unexpected sandbox type %q, want %q", sandboxType, want)
	}
	return f.metadata, f.err
}

func gvisorNodeClass() *v1alpha1.GCENodeClass {
	return &v1alpha1.GCENodeClass{Spec: v1alpha1.GCENodeClassSpec{
		SandboxConfig: &v1alpha1.SandboxConfig{Type: v1alpha1.SandboxTypeGVisor},
	}}
}

func buildSandboxInstance(t *testing.T, nodeClass *v1alpha1.GCENodeClass, sourceInstallables string, templates nodepooltemplate.Provider) (*compute.Instance, error) {
	t.Helper()
	instanceType := makeNonGPUIT()
	instanceType.Name = "n2-standard-16"
	instanceType.Overhead.KubeReserved = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("3645Mi")}
	sourceMetadata := computeMetadataValues(map[string]string{
		metadata.KubeLabelsKey: "max-pods-per-node=110",
		metadata.KubeEnvKey:    requiredSourceKubeEnv + sourceInstallables + "KUBELET_ARGS: --max-pods=110 --node-labels=max-pods-per-node=110\n",
	})
	provider := makeProvider()
	provider.nodePoolTemplateProvider = templates
	return provider.buildInstance(
		context.Background(),
		spotOrOnDemandNodeClaim(), nodeClass, instanceType, sourceMetadata,
		makeCluster("projects/p/global/networks/my-vpc", "regions/us-central1/subnetworks/my-subnet", "pods", false),
		"us-central1-a", "karpenter-sandbox-test",
		karpv1.CapacityTypeOnDemand, nil, 0, "pods", testLaunchImage(nodeClass),
	)
}

func renderedInstallableGroups(t *testing.T, instance *compute.Instance) map[string]json.RawMessage {
	t.Helper()
	_, entry, ok := strings.Cut("\n"+kubeEnvFrom(t, instance), "\nRENDERED_INSTALLABLES: ")
	require.True(t, ok)
	lines := strings.Split(entry, "\n")
	end := 1
	for end < len(lines) && strings.HasPrefix(lines[end], " ") {
		end++
	}
	var kubeEnv map[string]string
	require.NoError(t, yaml.Unmarshal([]byte("RENDERED_INSTALLABLES: "+strings.Join(lines[:end], "\n")), &kubeEnv))
	var groups map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(kubeEnv["RENDERED_INSTALLABLES"]), &groups))
	return groups
}

func TestBuildInstance_GKESandboxMetadata(t *testing.T) {
	templates := sandboxTemplateProvider{metadata: sandboxTemplateMetadata(sandboxPoolKubeEnv + sandboxPoolInstallables())}

	instance, err := buildSandboxInstance(t, gvisorNodeClass(), sourcePoolInstallables, templates)

	require.NoError(t, err)
	kubeEnv := kubeEnvFrom(t, instance)
	for _, line := range strings.Split(strings.TrimSpace(sandboxPoolKubeEnv), "\n") {
		require.Contains(t, kubeEnv, line+"\n")
	}
	groups := renderedInstallableGroups(t, instance)
	require.JSONEq(t, gvisorInstallableJSON, string(groups["gvisor"]))
	require.Contains(t, groups, "advanceddatapath")
	args := nodeInternalConfigArgs(t, instance)
	require.Contains(t, args, "--env=MACHINE_TYPE=n2-standard-16")
	require.Contains(t, args, "--env=MEMORY_RESERVED_MB=3645")
	for _, labels := range []string{kubeLabelsFrom(t, instance), kubeEnv} {
		require.Contains(t, labels, "sandbox.gke.io/runtime=gvisor")
	}
	require.Regexp(t, `--register-with-taints=\S*sandbox\.gke\.io/runtime=gvisor:NoSchedule`, kubeEnv)
}

func TestBuildInstance_GKESandboxKeepsNodeClassSysctls(t *testing.T) {
	templates := sandboxTemplateProvider{metadata: sandboxTemplateMetadata(sandboxPoolKubeEnv + sandboxPoolInstallables())}
	nodeClass := gvisorNodeClass()
	nodeClass.Spec.LinuxNodeConfig = &v1alpha1.LinuxNodeConfig{Sysctls: map[string]v1alpha1.SysctlValue{"kernel.core_pattern": "|/bin/it's"}}

	instance, err := buildSandboxInstance(t, nodeClass, sourcePoolInstallables, templates)

	require.NoError(t, err)
	require.JSONEq(t, gvisorInstallableJSON, string(renderedInstallableGroups(t, instance)["gvisor"]))
	args := nodeInternalConfigArgs(t, instance)
	require.Contains(t, args, `--env=NODE_CONFIG_SYSCTL={"kernel.core_pattern":"|/bin/it's"}`)
	require.Contains(t, args, "--env=MACHINE_TYPE=n2-standard-16")
	require.Contains(t, args, "--env=MEMORY_RESERVED_MB=3645")
}

func TestBuildInstance_DropsStaleSourceSandboxMetadata(t *testing.T) {
	instance, err := buildSandboxInstance(t, &v1alpha1.GCENodeClass{}, sandboxPoolKubeEnv+sandboxPoolInstallables(), nil)

	require.NoError(t, err)
	kubeEnv := kubeEnvFrom(t, instance)
	require.NotContains(t, kubeEnv, "CONTAINERD_SANDBOX_")
	require.NotContains(t, kubeEnv, "GVISOR_")
	require.NotContains(t, kubeEnv, "sandbox.gke.io/runtime")
	require.NotContains(t, kubeLabelsFrom(t, instance), "sandbox.gke.io/runtime")
	groups := renderedInstallableGroups(t, instance)
	require.NotContains(t, groups, "gvisor")
	require.Contains(t, groups, "advanceddatapath")
	require.Contains(t, nodeInternalConfigArgs(t, instance), "--env=MEMORY_RESERVED_MB=3645")
}

func TestBuildInstance_SandboxReplacesSourceSandboxMetadata(t *testing.T) {
	source := strings.Replace(sandboxPoolKubeEnv, "GVISOR_PLATFORM: xemu", "GVISOR_PLATFORM: ptrace\nGVISOR_STALE: \"true\"", 1)
	templates := sandboxTemplateProvider{metadata: sandboxTemplateMetadata(sandboxPoolKubeEnv + sandboxPoolInstallables())}

	instance, err := buildSandboxInstance(t, gvisorNodeClass(), source+sourcePoolInstallables, templates)

	require.NoError(t, err)
	kubeEnv := kubeEnvFrom(t, instance)
	require.Contains(t, kubeEnv, "GVISOR_PLATFORM: xemu\n")
	require.NotContains(t, kubeEnv, "GVISOR_STALE")
}

func TestBuildInstance_SandboxRequiresRuntimeFromTemplate(t *testing.T) {
	for name, tc := range map[string]struct {
		templates nodepooltemplate.Provider
		wantErr   string
	}{
		"no sandbox node pool": {
			templates: sandboxTemplateProvider{err: fmt.Errorf("no RUNNING node pool with sandboxConfig.type GVISOR")},
			wantErr:   "sandboxConfig.type GVISOR",
		},
		"template without a runtime handler": {
			templates: sandboxTemplateProvider{metadata: sandboxTemplateMetadata(sandboxPoolInstallables())},
			wantErr:   "no gvisor runtime handler",
		},
		"template without the installer": {
			templates: sandboxTemplateProvider{metadata: sandboxTemplateMetadata(sandboxPoolKubeEnv + sourcePoolInstallables)},
			wantErr:   "no gvisor installable",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := buildSandboxInstance(t, gvisorNodeClass(), sourcePoolInstallables, tc.templates)

			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestNodeRegistrationTaintsSandbox(t *testing.T) {
	taints := NodeRegistrationTaints(gvisorNodeClass(), map[string]string{v1alpha1.LabelGKESandboxRuntime: "gvisor"})

	require.Contains(t, taints, corev1.Taint{Key: "sandbox.gke.io/runtime", Value: "gvisor", Effect: corev1.TaintEffectNoSchedule})
	require.NotContains(t, NodeRegistrationTaints(gvisorNodeClass(), map[string]string{}), corev1.Taint{Key: "sandbox.gke.io/runtime", Value: "gvisor", Effect: corev1.TaintEffectNoSchedule})
}

func TestBuildInstance_PlainNodeClassIgnoresUnparsableInstallables(t *testing.T) {
	instance, err := buildSandboxInstance(t, &v1alpha1.GCENodeClass{}, "RENDERED_INSTALLABLES: not-json\n", nil)

	require.NoError(t, err)
	require.Contains(t, kubeEnvFrom(t, instance), "RENDERED_INSTALLABLES: not-json\n")
}

func TestBuildInstance_GKESandboxQuotedRuntimeHandler(t *testing.T) {
	kubeEnv := strings.Replace(sandboxPoolKubeEnv, "CONTAINERD_SANDBOX_RUNTIME_HANDLER: gvisor", `CONTAINERD_SANDBOX_RUNTIME_HANDLER: "gvisor"`, 1)
	templates := sandboxTemplateProvider{metadata: sandboxTemplateMetadata(kubeEnv + sandboxPoolInstallables())}

	_, err := buildSandboxInstance(t, gvisorNodeClass(), sourcePoolInstallables, templates)

	require.NoError(t, err)
}

// microVMInstallableJSON is the microvm RENDERED_INSTALLABLES group of a GKE 1.36.6
// node pool with sandboxConfig.type MICROVM, trimmed to two of its five installables.
const microVMInstallableJSON = `{"kata-runtime-installer":{"kind":"container","apiVersion":"installable.gke.io/v1","os":"linux","arch":"MULTI","version":"3.32.0-gke.11","remoteURL":"us-east4-artifactregistry.gcr.io/gke-release/gke-release/kata-runtime-installer:3.32.0-gke.22","digest":"b4ad2e96982b2cb56fa73b6e4da2f25572d4930ced444b3726ff5cd60b67df3c","digestAlgo":"sha256","run":{"ctrArgs":["--mount=type=bind,src=/,dst=/host,options=rbind","--env=IMAGE_PATH=/home/kubernetes/kata/kata-containers.img","--env=KERNEL_PATH=/home/kubernetes/kata/vmlinux.container","--privileged"]}},"cloud-hypervisor-amd64":{"kind":"apppkg","apiVersion":"installable.gke.io/v1","os":"linux","arch":"X86_64","version":"d25638b95f6685bb096e8f93276f38a676fcaf62","remoteURL":"https://storage.googleapis.com/gke-release/google-hypervisor/internal/dev-51.1/d25638b95f6685bb096e8f93276f38a676fcaf62/cloud-hypervisor","digest":"d30ef6aaeac7187021c5882b16608bb2375c500eb27422e102dfeed4fb35a113916cc39b9e8a8af39cac949f73e3f96207a9456ec10c057134d85bee05eca14e","digestAlgo":"sha512","installDestination":"/home/kubernetes/bin/cloud-hypervisor"}}`

// microVMPoolInstallables has the groups of a GKE 1.36 microVM pool template, which renders
// gke-containerd-config like every GKE 1.36 pool.
func microVMPoolInstallables() string {
	return withContainerdConfig(microVMOnlyInstallables())
}

func microVMOnlyInstallables() string {
	return strings.Replace(sourcePoolInstallables, `'{"advanceddatapath"`, `'{"microvm":`+microVMInstallableJSON+`,"advanceddatapath"`, 1)
}

func microVMNodeClass() *v1alpha1.GCENodeClass {
	return &v1alpha1.GCENodeClass{Spec: v1alpha1.GCENodeClassSpec{
		SandboxConfig:           &v1alpha1.SandboxConfig{Type: v1alpha1.SandboxTypeMicroVM},
		AdvancedMachineFeatures: &v1alpha1.AdvancedMachineFeatures{EnableNestedVirtualization: lo.ToPtr(true)},
	}}
}

func TestBuildInstance_GKESandboxMicroVMMetadata(t *testing.T) {
	templates := sandboxTemplateProvider{sandboxType: v1alpha1.SandboxTypeMicroVM, metadata: sandboxTemplateMetadata(microVMPoolInstallables())}

	instance, err := buildSandboxInstance(t, microVMNodeClass(), sandboxPoolKubeEnv+sandboxPoolInstallables(), templates)

	require.NoError(t, err)
	kubeEnv := kubeEnvFrom(t, instance)
	require.NotContains(t, kubeEnv, "CONTAINERD_SANDBOX_", "a gVisor runtime inherited from the source pool must not reach a microVM node")
	require.NotContains(t, kubeEnv, "GVISOR_")
	groups := renderedInstallableGroups(t, instance)
	require.JSONEq(t, microVMInstallableJSON, string(groups["microvm"]))
	require.NotContains(t, groups, "gvisor")
	require.Contains(t, nodeInternalConfigArgs(t, instance), "--env=MEMORY_RESERVED_MB=3645")
	for _, labels := range []string{kubeLabelsFrom(t, instance), kubeEnv} {
		require.Contains(t, labels, "sandbox.gke.io/runtime=microvm")
	}
	require.Regexp(t, `--register-with-taints=\S*sandbox\.gke\.io/runtime=microvm:NoSchedule`, kubeEnv)
	require.True(t, instance.AdvancedMachineFeatures.EnableNestedVirtualization)
}

func TestBuildInstance_DropsStaleSourceMicroVMMetadata(t *testing.T) {
	instance, err := buildSandboxInstance(t, gvisorNodeClass(), microVMPoolInstallables(),
		sandboxTemplateProvider{metadata: sandboxTemplateMetadata(sandboxPoolKubeEnv + sandboxPoolInstallables())})

	require.NoError(t, err)
	groups := renderedInstallableGroups(t, instance)
	require.NotContains(t, groups, "microvm")
	require.Contains(t, groups, "gvisor")
}

func TestBuildInstance_MicroVMRequiresInstallerFromTemplate(t *testing.T) {
	templates := sandboxTemplateProvider{sandboxType: v1alpha1.SandboxTypeMicroVM, metadata: sandboxTemplateMetadata(sandboxPoolKubeEnv + sandboxPoolInstallables())}

	_, err := buildSandboxInstance(t, microVMNodeClass(), sourcePoolInstallables, templates)

	require.ErrorContains(t, err, "no microvm installable")
}

// TestSandboxRuntimesCoverEverySandboxType lists the SandboxType enum; extend it with the enum.
func TestSandboxRuntimesCoverEverySandboxType(t *testing.T) {
	for _, sandboxType := range []v1alpha1.SandboxType{v1alpha1.SandboxTypeGVisor, v1alpha1.SandboxTypeMicroVM} {
		require.NotEmpty(t, sandboxType.GKEValue(), sandboxType)
		require.Contains(t, sandboxRuntimes, sandboxType)
	}
}

// containerdConfigInstallableJSON is the gke-containerd-config RENDERED_INSTALLABLES group of a
// GKE 1.36.6 node pool; GKE 1.35 templates render none.
const containerdConfigInstallableJSON = `{"gke-containerd-config":{"kind":"container","apiVersion":"installable.gke.io/v1","os":"linux","arch":"MULTI","version":"v1.36.8-gke.0","remoteURL":"us-east4-artifactregistry.gcr.io/gke-release/gke-release/gke-containerd-config:v1.36.8-gke.0","digest":"d1652e266907be117fbbb58ba7609e63336526e6ddf4fa6f3d058d0d9491ea56","digestAlgo":"sha256","run":{"ctrArgs":["--mount=type=bind,src=/,dst=/host,options=rbind","--env=CONTAINERD_REGISTRY_HOSTS=","--env=ENABLE_NRI_DEFAULT_VALIDATOR=true","--env=IS_AUTOPILOT=false","--env=UNIVERSE_DOMAIN=googleapis.com","--net-host"]}}}`

func withContainerdConfig(installables string) string {
	return strings.Replace(installables, `,"advanceddatapath"`, `,"gke-containerd-config":`+containerdConfigInstallableJSON+`,"advanceddatapath"`, 1)
}

func TestBuildInstance_MicroVMContainerdConfig(t *testing.T) {
	templates := sandboxTemplateProvider{sandboxType: v1alpha1.SandboxTypeMicroVM, metadata: sandboxTemplateMetadata(microVMPoolInstallables())}

	t.Run("taken from the sandbox pool when the bootstrap pool renders none", func(t *testing.T) {
		instance, err := buildSandboxInstance(t, microVMNodeClass(), sourcePoolInstallables, templates)

		require.NoError(t, err)
		require.JSONEq(t, containerdConfigInstallableJSON, string(renderedInstallableGroups(t, instance)["gke-containerd-config"]))
	})

	t.Run("kept from the bootstrap pool when it renders one", func(t *testing.T) {
		own := strings.ReplaceAll(containerdConfigInstallableJSON, "v1.36.8-gke.0", "v1.37.1-gke.0")
		source := strings.Replace(sourcePoolInstallables, `'{"advanceddatapath"`, `'{"gke-containerd-config":`+own+`,"advanceddatapath"`, 1)

		instance, err := buildSandboxInstance(t, microVMNodeClass(), source, templates)

		require.NoError(t, err)
		require.JSONEq(t, own, string(renderedInstallableGroups(t, instance)["gke-containerd-config"]))
	})

	t.Run("required from the sandbox pool when the bootstrap pool renders none", func(t *testing.T) {
		_, err := buildSandboxInstance(t, microVMNodeClass(), sourcePoolInstallables,
			sandboxTemplateProvider{sandboxType: v1alpha1.SandboxTypeMicroVM, metadata: sandboxTemplateMetadata(microVMOnlyInstallables())})

		require.ErrorContains(t, err, "no gke-containerd-config installable, which microvm requires")
	})

	t.Run("not added to gVisor nodes", func(t *testing.T) {
		instance, err := buildSandboxInstance(t, gvisorNodeClass(), sourcePoolInstallables,
			sandboxTemplateProvider{metadata: sandboxTemplateMetadata(sandboxPoolKubeEnv + withContainerdConfig(sandboxPoolInstallables()))})

		require.NoError(t, err)
		require.NotContains(t, renderedInstallableGroups(t, instance), "gke-containerd-config")
	})
}
