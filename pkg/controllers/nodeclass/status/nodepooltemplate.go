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
	"time"

	"github.com/samber/lo"
	"go.uber.org/multierr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/nodepooltemplate"
)

const nodePoolTemplateRetryInterval = 15 * time.Second

type NodePoolTemplate struct {
	kubeClient client.Client
	provider   nodepooltemplate.Provider
}

func (n *NodePoolTemplate) Reconcile(ctx context.Context, nodeClass *v1alpha1.GCENodeClass) (reconcile.Result, error) {
	_, err := n.provider.SyncStatus(ctx)
	if sandbox := nodeClass.Spec.SandboxConfig; err == nil && sandbox != nil {
		err = n.ensureSandboxPool(ctx, nodeClass, sandbox.Type)
	}
	if err != nil {
		nodeClass.StatusConditions().SetFalse(v1alpha1.ConditionTypeNodePoolTemplateReady, "NodePoolTemplateNotReady", imageConditionMessage(err))
		return reconcile.Result{RequeueAfter: nodePoolTemplateRetryInterval}, nil
	}
	nodeClass.StatusConditions().SetTrue(v1alpha1.ConditionTypeNodePoolTemplateReady)
	return reconcile.Result{}, nil
}

// ensureSandboxPool asks for Karpenter's fallback pool of the sandbox type once a NodePool uses
// the node class and no pool of the type can be selected; the provider creates it only when
// the cluster has no pool of the type.
func (n *NodePoolTemplate) ensureSandboxPool(ctx context.Context, nodeClass *v1alpha1.GCENodeClass, sandboxType v1alpha1.SandboxType) error {
	_, err := n.provider.GetSandboxPoolName(ctx, sandboxType)
	if err == nil {
		return nil
	}
	used, listErr := n.usedByNodePool(ctx, nodeClass)
	if listErr != nil || !used {
		return multierr.Append(err, listErr)
	}
	if createErr := n.provider.EnsureSandboxFallbackPool(ctx, sandboxType); createErr != nil {
		return fmt.Errorf("%w; creating %s: %w", err, nodepooltemplate.SandboxFallbackPoolName(sandboxType), createErr)
	}
	return err
}

func (n *NodePoolTemplate) usedByNodePool(ctx context.Context, nodeClass *v1alpha1.GCENodeClass) (bool, error) {
	nodePools := &karpv1.NodePoolList{}
	if err := n.kubeClient.List(ctx, nodePools); err != nil {
		return false, fmt.Errorf("listing NodePools: %w", err)
	}
	return lo.ContainsBy(nodePools.Items, func(nodePool karpv1.NodePool) bool {
		ref := nodePool.Spec.Template.Spec.NodeClassRef
		return ref != nil && ref.Group == apis.Group && ref.Kind == "GCENodeClass" && ref.Name == nodeClass.Name
	}), nil
}
