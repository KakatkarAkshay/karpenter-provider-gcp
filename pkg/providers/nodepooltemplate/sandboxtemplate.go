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

package nodepooltemplate

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"google.golang.org/api/compute/v1"
	"google.golang.org/api/container/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
)

// SandboxFallbackPoolName is the zero-node GKE Sandbox pool Karpenter creates for a sandbox
// type that a NodePool uses when the cluster has no RUNNING pool of that type.
func SandboxFallbackPoolName(sandboxType v1alpha1.SandboxType) string {
	return KarpenterFallbackNodePoolTemplate + "-" + string(sandboxType)
}

// errNoSandboxPool reports that the cluster has no node pool of a sandbox type in any state,
// the only case in which Karpenter creates its fallback pool for the type.
var errNoSandboxPool = errors.New("no node pool with the sandbox type")

// errSandboxPoolNotRunning reports that the selectable pools of a sandbox type exist but are not
// RUNNING, as while GKE upgrades them.
var errSandboxPoolNotRunning = errors.New("sandbox node pool not RUNNING")

// GetSandboxPoolName returns the pool whose template supplies the sandbox runtime. Like the
// bootstrap source pool, the last pool selected stays in use while a later selection fails,
// for example while GKE upgrades it; Sync refreshes it.
func (p *DefaultProvider) GetSandboxPoolName(ctx context.Context, sandboxType v1alpha1.SandboxType) (string, error) {
	p.mu.RLock()
	name := p.sandboxPoolNames[sandboxType]
	p.mu.RUnlock()
	if name != "" {
		return name, nil
	}
	return p.selectSandboxPool(ctx, sandboxType)
}

// refreshSandboxPools reselects the pool of every sandbox type selected before. A type keeps its
// pool while the selection fails transiently or its pools are not RUNNING, as during a GKE
// upgrade, and drops it otherwise, for example when the pool was deleted.
func (p *DefaultProvider) refreshSandboxPools(ctx context.Context) {
	p.mu.RLock()
	sandboxTypes := slices.Collect(maps.Keys(p.sandboxPoolNames))
	p.mu.RUnlock()
	for _, sandboxType := range sandboxTypes {
		_, err := p.selectSandboxPool(ctx, sandboxType)
		if err == nil {
			continue
		}
		if isTransientAPIError(err) || errors.Is(err, errSandboxPoolNotRunning) {
			log.FromContext(ctx).Error(err, "sandbox pool selection failed, keeping the previous pool", "sandboxType", sandboxType)
			continue
		}
		log.FromContext(ctx).Error(err, "sandbox pool selection failed, dropping the previous pool", "sandboxType", sandboxType)
		p.mu.Lock()
		delete(p.sandboxPoolNames, sandboxType)
		p.mu.Unlock()
	}
}

func (p *DefaultProvider) selectSandboxPool(ctx context.Context, sandboxType v1alpha1.SandboxType) (string, error) {
	selected, err := p.discoverSandboxPool(ctx, sandboxType)
	if err != nil {
		return "", err
	}
	p.mu.Lock()
	if p.sandboxPoolNames == nil {
		p.sandboxPoolNames = map[v1alpha1.SandboxType]string{}
	}
	previous := p.sandboxPoolNames[sandboxType]
	p.sandboxPoolNames[sandboxType] = selected
	p.mu.Unlock()
	if previous != selected {
		log.FromContext(ctx).Info("sandbox pool selected", "sandboxType", sandboxType, "pool", selected, "previous", previous)
	}
	return selected, nil
}

// discoverSandboxPool selects the pool the way the bootstrap source pool is selected: the pool
// pinned for the type, which must be RUNNING and of that type; otherwise the first RUNNING pool
// of the type by name, Karpenter's fallback last. GKE renders the runtime installer only into
// such pools, pinned to each pool's node version.
func (p *DefaultProvider) discoverSandboxPool(ctx context.Context, sandboxType v1alpha1.SandboxType) (string, error) {
	if pinned := p.sandboxPreferredPoolNames[sandboxType]; pinned != "" {
		if err := p.validatePinnedSandboxPool(ctx, sandboxType, pinned); err != nil {
			return "", err
		}
		return pinned, nil
	}
	clusterPath := fmt.Sprintf("projects/%s/locations/%s/clusters/%s",
		p.ClusterInfo.ProjectID, p.ClusterInfo.NodeLocation, p.ClusterInfo.Name)
	resp, err := p.containerService.Projects.Locations.Clusters.NodePools.List(clusterPath).Context(ctx).Do()
	if err != nil {
		return "", fmt.Errorf("listing node pools: %w", err)
	}
	fallback := SandboxFallbackPoolName(sandboxType)
	var candidates, notRunning []string
	for _, pool := range resp.NodePools {
		if poolSandboxType(pool) != sandboxType.GKEValue() {
			continue
		}
		if isPoolEligible(pool.Status) {
			candidates = append(candidates, pool.Name)
		} else {
			notRunning = append(notRunning, pool.Name+"="+pool.Status)
		}
	}
	slices.SortFunc(candidates, func(a, b string) int {
		if (a == fallback) != (b == fallback) {
			if a == fallback {
				return 1
			}
			return -1
		}
		return strings.Compare(a, b)
	})
	if len(candidates) > 0 {
		return candidates[0], nil
	}
	if len(notRunning) > 0 {
		return "", fmt.Errorf("%w: no RUNNING node pool with sandboxConfig.type %s in cluster %s/%s (%s)",
			errSandboxPoolNotRunning, sandboxType.GKEValue(), p.ClusterInfo.NodeLocation, p.ClusterInfo.Name, strings.Join(notRunning, ", "))
	}
	return "", fmt.Errorf("%w: no RUNNING node pool with sandboxConfig.type %s in cluster %s/%s",
		errNoSandboxPool, sandboxType.GKEValue(), p.ClusterInfo.NodeLocation, p.ClusterInfo.Name)
}

func (p *DefaultProvider) validatePinnedSandboxPool(ctx context.Context, sandboxType v1alpha1.SandboxType, pinned string) error {
	pool, err := p.getNodePool(ctx, pinned)
	if err != nil {
		return fmt.Errorf("pinned %s sandbox pool %q not found: %w", sandboxType, pinned, err)
	}
	if !isPoolEligible(pool.Status) {
		return fmt.Errorf("%w: pinned %s sandbox pool %q has status %q (must be RUNNING or RUNNING_WITH_ERROR)", errSandboxPoolNotRunning, sandboxType, pinned, pool.Status)
	}
	if poolSandboxType(pool) != sandboxType.GKEValue() {
		return fmt.Errorf("pinned %s sandbox pool %q does not have sandboxConfig.type %s", sandboxType, pinned, sandboxType.GKEValue())
	}
	return nil
}

func (p *DefaultProvider) EnsureSandboxFallbackPool(ctx context.Context, sandboxType v1alpha1.SandboxType) error {
	if p.sandboxPreferredPoolNames[sandboxType] != "" {
		return nil
	}
	if _, err := p.discoverSandboxPool(ctx, sandboxType); !errors.Is(err, errNoSandboxPool) {
		return nil
	}
	return p.ensureFallbackPool(ctx, SandboxFallbackPoolName(sandboxType), p.defaultServiceAccount, func(config *container.NodeConfig) {
		config.SandboxConfig = &container.SandboxConfig{Type: sandboxType.GKEValue()}
		if sandboxType == v1alpha1.SandboxTypeMicroVM {
			// MicroVMs need nested virtualization, which GCE offers on Intel machine types but not E2.
			config.MachineType = microVMFallbackMachineType
			config.AdvancedMachineFeatures = &container.AdvancedMachineFeatures{EnableNestedVirtualization: true}
		}
	})
}

// microVMFallbackMachineType is the machine type of karpenter-fallback-microvm.
const microVMFallbackMachineType = "n2-standard-2"

func (p *DefaultProvider) GetSandboxTemplateMetadata(ctx context.Context, sandboxType v1alpha1.SandboxType) (*compute.Metadata, error) {
	poolName, err := p.GetSandboxPoolName(ctx, sandboxType)
	if err != nil {
		return nil, err
	}
	template, err := p.resolvePoolTemplate(ctx, poolName)
	if err != nil {
		return nil, err
	}
	return template.Properties.Metadata, nil
}

func poolSandboxType(pool *container.NodePool) string {
	if pool.Config == nil || pool.Config.SandboxConfig == nil {
		return ""
	}
	return pool.Config.SandboxConfig.Type
}
