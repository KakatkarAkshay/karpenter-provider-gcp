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

package sandbox

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	gcpv1alpha1 "github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/test/pkg/environment"
)

var env *environment.Environment
var _ = BeforeEach(func() { env = environment.Current() })

func sandboxTaint(sandboxType gcpv1alpha1.SandboxType) corev1.Taint {
	return corev1.Taint{Key: gcpv1alpha1.LabelGKESandboxRuntime, Value: string(sandboxType), Effect: corev1.TaintEffectNoSchedule}
}

// sandboxTestCase restricts the NodePool to N2, an Intel family with the nested
// virtualization microVMs need.
func sandboxTestCase(taints ...corev1.Taint) environment.TestCase {
	return environment.TestCase{
		CapacityType: karpv1.CapacityTypeOnDemand,
		Arch:         karpv1.ArchitectureAmd64,
		Families:     []string{"n2"},
		ImageFamily:  gcpv1alpha1.ImageFamilyContainerOptimizedOS,
		Taints:       taints,
	}
}

func setup(ctx context.Context, name string, sandboxType gcpv1alpha1.SandboxType, tc environment.TestCase) {
	DeferCleanup(func(cleanupCtx SpecContext) {
		env.DeleteDeployment(cleanupCtx, name)
		env.DeleteNodePool(cleanupCtx, name)
		env.DeleteNodeClass(cleanupCtx, name)
	})
	env.CreateNodeClassWithSandbox(ctx, name, sandboxType)
	// The NodePool comes first: Karpenter creates karpenter-fallback-<type>, which the
	// GCENodeClass waits for, only once a NodePool uses the class.
	env.CreateNodePool(ctx, name, name, tc)
	env.WaitForSandboxNodeClassReady(ctx, name)
	env.WaitForNodePoolReady(ctx, name)
}

var _ = Describe("GKE Sandbox", Label("suite:sandbox"), func() {
	DescribeTable("runs a sandbox RuntimeClass pod on a provisioned GKE Sandbox node",
		func(ctx SpecContext, sandboxType gcpv1alpha1.SandboxType) {
			if sandboxType == gcpv1alpha1.SandboxTypeMicroVM {
				env.SkipIfClusterMinorBelow(37, "GKE supports microVM sandboxes from 1.37.0-gke.4713000")
			}
			name := environment.TestPrefix(karpv1.ArchitectureAmd64, karpv1.CapacityTypeOnDemand, string(sandboxType)) + "-" + environment.UniqueSuffix()
			initialNodes := env.AllNodeNames(ctx)
			setup(ctx, name, sandboxType, sandboxTestCase(sandboxTaint(sandboxType)))

			// GKE names the RuntimeClass of each sandbox type after the type.
			runtimeClass := string(sandboxType)
			env.CreateDeploymentWithOptions(ctx, name, name, name, karpv1.ArchitectureAmd64,
				environment.DeploymentOptions{RuntimeClassName: runtimeClass})
			env.WaitForNodeClaimLaunched(ctx, name)
			// The kubelet starts the pod only when containerd has the runtime handler,
			// which the installers from the sandbox pool template set up at boot.
			pod := env.WaitForRunningPod(ctx, name)
			Expect(pod.Spec.RuntimeClassName).To(HaveValue(Equal(runtimeClass)))

			node, err := env.KubeClient.CoreV1().Nodes().Get(ctx, pod.Spec.NodeName, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())
			_, existedBefore := initialNodes[node.Name]
			Expect(existedBefore).To(BeFalse(), "expected a newly provisioned node, got a pre-existing one")
			Expect(node.Labels).To(HaveKeyWithValue(gcpv1alpha1.LabelGKESandboxRuntime, string(sandboxType)))
			Expect(node.Spec.Taints).To(ContainElement(sandboxTaint(sandboxType)))
		},
		Entry("gVisor", gcpv1alpha1.SandboxTypeGVisor, SpecTimeout(30*time.Minute)),
		Entry("microVM", gcpv1alpha1.SandboxTypeMicroVM, SpecTimeout(30*time.Minute)),
	)

	It("launches no sandbox node for a pod that does not tolerate the sandbox taint", func(ctx SpecContext) {
		name := environment.TestPrefix(karpv1.ArchitectureAmd64, karpv1.CapacityTypeOnDemand, "sandbox-notaint") + "-" + environment.UniqueSuffix()
		setup(ctx, name, gcpv1alpha1.SandboxTypeGVisor, sandboxTestCase())

		// A plain pod fits the NodePool, which lacks the sandbox taint, but not the tainted
		// sandbox node Karpenter would launch for it.
		env.CreateDeployment(ctx, name, name, name, karpv1.ArchitectureAmd64)
		env.ConsistentlyExpectPendingPods(ctx, name, 2*time.Minute)
		env.ExpectNoNodeClaim(ctx, name)

		events, err := env.KubeClient.CoreV1().Events(metav1.NamespaceAll).List(ctx, metav1.ListOptions{
			FieldSelector: "reason=MissingSandboxTaint,involvedObject.name=" + name,
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(events.Items).NotTo(BeEmpty(), "expected a MissingSandboxTaint event on NodePool %s", name)
	}, SpecTimeout(30*time.Minute))
})
