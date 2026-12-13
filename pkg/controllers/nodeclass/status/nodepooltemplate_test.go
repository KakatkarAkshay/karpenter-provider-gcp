/*
Copyright 2026 The Karpenter GCP Authors.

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

package status

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
)

type fakeNodePoolTemplateProvider struct {
	err             error
	sandboxErr      error
	fallbackErr     error
	fallbackCreated []v1alpha1.SandboxType
}

func (f *fakeNodePoolTemplateProvider) Sync(context.Context) error               { return nil }
func (f *fakeNodePoolTemplateProvider) EnsureFallbackPool(context.Context) error { return nil }
func (f *fakeNodePoolTemplateProvider) SyncStatus(context.Context) (bool, error) {
	return false, f.err
}
func (f *fakeNodePoolTemplateProvider) GetSourceTemplateMetadata(context.Context) (*compute.Metadata, error) {
	return nil, nil
}
func (f *fakeNodePoolTemplateProvider) GetSandboxPoolName(context.Context, v1alpha1.SandboxType) (string, error) {
	return "sandbox-pool", f.sandboxErr
}
func (f *fakeNodePoolTemplateProvider) EnsureSandboxFallbackPool(_ context.Context, sandboxType v1alpha1.SandboxType) error {
	f.fallbackCreated = append(f.fallbackCreated, sandboxType)
	return f.fallbackErr
}
func (f *fakeNodePoolTemplateProvider) GetSandboxTemplateMetadata(context.Context, v1alpha1.SandboxType) (*compute.Metadata, error) {
	return nil, f.sandboxErr
}

func TestNodePoolTemplateReadyAfterDiscovery(t *testing.T) {
	nodeClass := &v1alpha1.GCENodeClass{}
	reconciler := &NodePoolTemplate{provider: &fakeNodePoolTemplateProvider{}}

	result, err := reconciler.Reconcile(context.Background(), nodeClass)

	require.NoError(t, err)
	require.Zero(t, result)
	require.True(t, nodeClass.StatusConditions().Get(v1alpha1.ConditionTypeNodePoolTemplateReady).IsTrue())
}

func TestNodePoolTemplateReportsDiscoveryError(t *testing.T) {
	nodeClass := &v1alpha1.GCENodeClass{}
	reconciler := &NodePoolTemplate{provider: &fakeNodePoolTemplateProvider{
		err: fmt.Errorf(`preferred pool "bootstrap" has status "ERROR" (must be RUNNING or RUNNING_WITH_ERROR)`),
	}}

	result, err := reconciler.Reconcile(context.Background(), nodeClass)

	require.NoError(t, err)
	require.Equal(t, nodePoolTemplateRetryInterval, result.RequeueAfter)
	condition := nodeClass.StatusConditions().Get(v1alpha1.ConditionTypeNodePoolTemplateReady)
	require.True(t, condition.IsFalse())
	require.Equal(t, "NodePoolTemplateNotReady", condition.Reason)
	require.Contains(t, condition.Message, `preferred pool "bootstrap" has status "ERROR"`)
}

func TestControllerLeavesStatusUntilFirstDiscovery(t *testing.T) {
	nodeClass := &v1alpha1.GCENodeClass{}
	controllerutil.AddFinalizer(nodeClass, v1alpha1.TerminationFinalizer)
	before := nodeClass.DeepCopy()
	controller := &Controller{nodePoolTemplate: &NodePoolTemplate{provider: &fakeNodePoolTemplateProvider{}}}

	result, err := controller.Reconcile(context.Background(), nodeClass)

	require.NoError(t, err)
	require.Equal(t, nodePoolTemplateRetryInterval, result.RequeueAfter)
	require.Equal(t, before, nodeClass, "status must not be computed or patched before the first discovery")
}

type nodePoolLister struct {
	client.Client
	nodePools []karpv1.NodePool
	err       error
}

func (l nodePoolLister) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	list.(*karpv1.NodePoolList).Items = l.nodePools
	return l.err
}

func nodePoolUsing(nodeClassName string) karpv1.NodePool {
	nodePool := karpv1.NodePool{}
	nodePool.Spec.Template.Spec.NodeClassRef = &karpv1.NodeClassReference{Group: "karpenter.k8s.gcp", Kind: "GCENodeClass", Name: nodeClassName}
	return nodePool
}

func TestNodePoolTemplateSandboxPool(t *testing.T) {
	sandboxNodeClass := func() *v1alpha1.GCENodeClass {
		nodeClass := &v1alpha1.GCENodeClass{
			ObjectMeta: metav1.ObjectMeta{Name: "agents"},
			Spec:       v1alpha1.GCENodeClassSpec{SandboxConfig: &v1alpha1.SandboxConfig{Type: v1alpha1.SandboxTypeGVisor}},
		}
		nodeClass.StatusConditions().SetTrue(v1alpha1.ConditionTypeImagesReady)
		return nodeClass
	}
	noSandboxPool := fmt.Errorf("no RUNNING node pool with sandboxConfig.type GVISOR")

	t.Run("ready when a sandbox pool exists", func(t *testing.T) {
		nodeClass := sandboxNodeClass()
		provider := &fakeNodePoolTemplateProvider{}
		reconciler := &NodePoolTemplate{kubeClient: nodePoolLister{nodePools: []karpv1.NodePool{nodePoolUsing("agents")}}, provider: provider}

		_, err := reconciler.Reconcile(context.Background(), nodeClass)

		require.NoError(t, err)
		require.True(t, nodeClass.StatusConditions().Get(v1alpha1.ConditionTypeNodePoolTemplateReady).IsTrue())
		require.Empty(t, provider.fallbackCreated)
	})

	t.Run("creates the fallback pool when a NodePool uses the class", func(t *testing.T) {
		nodeClass := sandboxNodeClass()
		provider := &fakeNodePoolTemplateProvider{sandboxErr: noSandboxPool}
		reconciler := &NodePoolTemplate{kubeClient: nodePoolLister{nodePools: []karpv1.NodePool{nodePoolUsing("other"), nodePoolUsing("agents")}}, provider: provider}

		result, err := reconciler.Reconcile(context.Background(), nodeClass)

		require.NoError(t, err)
		require.Equal(t, nodePoolTemplateRetryInterval, result.RequeueAfter)
		require.Equal(t, []v1alpha1.SandboxType{v1alpha1.SandboxTypeGVisor}, provider.fallbackCreated)
		condition := nodeClass.StatusConditions().Get(v1alpha1.ConditionTypeNodePoolTemplateReady)
		require.True(t, condition.IsFalse())
		require.Contains(t, condition.Message, "sandboxConfig.type GVISOR")
	})

	t.Run("reports a failed fallback creation", func(t *testing.T) {
		nodeClass := sandboxNodeClass()
		provider := &fakeNodePoolTemplateProvider{sandboxErr: noSandboxPool, fallbackErr: fmt.Errorf("permission denied")}
		reconciler := &NodePoolTemplate{kubeClient: nodePoolLister{nodePools: []karpv1.NodePool{nodePoolUsing("agents")}}, provider: provider}

		_, err := reconciler.Reconcile(context.Background(), nodeClass)

		require.NoError(t, err)
		require.Contains(t, nodeClass.StatusConditions().Get(v1alpha1.ConditionTypeNodePoolTemplateReady).Message,
			"creating karpenter-fallback-gvisor: permission denied")
	})

	t.Run("no fallback pool while no NodePool uses the class", func(t *testing.T) {
		nodeClass := sandboxNodeClass()
		provider := &fakeNodePoolTemplateProvider{sandboxErr: noSandboxPool}
		reconciler := &NodePoolTemplate{kubeClient: nodePoolLister{nodePools: []karpv1.NodePool{nodePoolUsing("other")}}, provider: provider}

		_, err := reconciler.Reconcile(context.Background(), nodeClass)

		require.NoError(t, err)
		require.Empty(t, provider.fallbackCreated)
		require.True(t, nodeClass.StatusConditions().Get(v1alpha1.ConditionTypeNodePoolTemplateReady).IsFalse())
	})

	t.Run("plain node class ignores the sandbox pool", func(t *testing.T) {
		nodeClass := &v1alpha1.GCENodeClass{}
		provider := &fakeNodePoolTemplateProvider{sandboxErr: noSandboxPool}
		reconciler := &NodePoolTemplate{provider: provider}

		_, err := reconciler.Reconcile(context.Background(), nodeClass)

		require.NoError(t, err)
		require.True(t, nodeClass.StatusConditions().Get(v1alpha1.ConditionTypeNodePoolTemplateReady).IsTrue())
		require.Empty(t, provider.fallbackCreated)
	})
}

func TestNodePoolTemplateSandboxPoolIgnoresOtherNodeClassGroups(t *testing.T) {
	nodeClass := &v1alpha1.GCENodeClass{
		ObjectMeta: metav1.ObjectMeta{Name: "agents"},
		Spec:       v1alpha1.GCENodeClassSpec{SandboxConfig: &v1alpha1.SandboxConfig{Type: v1alpha1.SandboxTypeGVisor}},
	}
	other := nodePoolUsing("agents")
	other.Spec.Template.Spec.NodeClassRef.Group = "example.com"
	provider := &fakeNodePoolTemplateProvider{sandboxErr: fmt.Errorf("no sandbox pool")}
	reconciler := &NodePoolTemplate{kubeClient: nodePoolLister{nodePools: []karpv1.NodePool{other}}, provider: provider}

	_, err := reconciler.Reconcile(context.Background(), nodeClass)

	require.NoError(t, err)
	require.Empty(t, provider.fallbackCreated)
}
