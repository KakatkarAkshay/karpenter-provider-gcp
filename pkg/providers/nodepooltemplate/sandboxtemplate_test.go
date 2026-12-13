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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/container/v1"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
)

func sandboxPool(name, status, sandboxType string, instanceGroupURLs ...string) *container.NodePool {
	return &container.NodePool{
		Name:              name,
		Status:            status,
		Config:            &container.NodeConfig{SandboxConfig: &container.SandboxConfig{Type: sandboxType}},
		InstanceGroupUrls: instanceGroupURLs,
	}
}

func TestGetSandboxPoolName(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		pools   []*container.NodePool
		want    string
		wantErr string
	}{
		{
			name: "first eligible gVisor pool by name",
			pools: []*container.NodePool{
				pool("default-pool", "RUNNING"),
				sandboxPool("sandbox-b", "RUNNING", "GVISOR"),
				sandboxPool("sandbox-a", "RUNNING_WITH_ERROR", "GVISOR"),
			},
			want: "sandbox-a",
		},
		{
			name: "skips pools that are not running or use another sandbox",
			pools: []*container.NodePool{
				sandboxPool("sandbox-a", "PROVISIONING", "GVISOR"),
				sandboxPool("sandbox-b", "RUNNING", "MICROVM"),
				sandboxPool("sandbox-c", "RUNNING", "GVISOR"),
			},
			want: "sandbox-c",
		},
		{
			name: "user pools before Karpenter's fallback",
			pools: []*container.NodePool{
				sandboxPool("karpenter-fallback-gvisor", "RUNNING", "GVISOR"),
				sandboxPool("zz-sandbox", "RUNNING", "GVISOR"),
			},
			want: "zz-sandbox",
		},
		{
			name:  "fallback when it is the only gVisor pool",
			pools: []*container.NodePool{pool("default-pool", "RUNNING"), sandboxPool("karpenter-fallback-gvisor", "RUNNING", "GVISOR")},
			want:  "karpenter-fallback-gvisor",
		},
		{
			name:    "no gVisor pool",
			pools:   []*container.NodePool{pool("default-pool", "RUNNING")},
			wantErr: "no RUNNING node pool with sandboxConfig.type GVISOR",
		},
		{
			name:    "gVisor pool not running",
			pools:   []*container.NodePool{sandboxPool("sandbox", "RECONCILING", "GVISOR")},
			wantErr: "(sandbox=RECONCILING)",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fake := &sourceTemplateFake{nodePools: tc.pools}

			got, err := fake.provider(t).GetSandboxPoolName(context.Background(), v1alpha1.SandboxTypeGVisor)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestGetSandboxTemplateMetadata(t *testing.T) {
	t.Parallel()
	template := instanceTemplate("gke-cluster-sandbox-1", testCluster, "sandbox", "2026-12-01T10:00:00.000-08:00")
	template.Properties.Metadata.Items = append(template.Properties.Metadata.Items,
		&compute.MetadataItems{Key: "kube-env", Value: lo.ToPtr("CONTAINERD_SANDBOX_RUNTIME_HANDLER: gvisor\n")})
	fake := &sourceTemplateFake{
		nodePools: []*container.NodePool{
			pool(testPool, "RUNNING"),
			sandboxPool("sandbox", "RUNNING", "GVISOR", migURL(testZone, "sandbox-grp")),
		},
		managers:  map[string]*compute.InstanceGroupManager{"sandbox-grp": migOnTemplate(regionalTemplateURL(template.Name))},
		templates: []*compute.InstanceTemplate{template},
	}
	provider := fake.provider(t)

	got, err := provider.GetSandboxTemplateMetadata(context.Background(), v1alpha1.SandboxTypeGVisor)

	require.NoError(t, err)
	require.True(t, hasMetadataValue(got, "kube-env", "CONTAINERD_SANDBOX_RUNTIME_HANDLER: gvisor\n"))
	require.Empty(t, templateName(provider), "resolving the sandbox template must not change the source template")
}

func TestGetSandboxPoolNamePinned(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		pools   []*container.NodePool
		want    string
		wantErr string
	}{
		{
			name:  "pinned pool wins over discovery",
			pools: []*container.NodePool{sandboxPool("a-sandbox", "RUNNING", "GVISOR"), sandboxPool("my-sandbox-pool", "RUNNING", "GVISOR")},
			want:  "my-sandbox-pool",
		},
		{
			name:    "pinned pool not running",
			pools:   []*container.NodePool{sandboxPool("my-sandbox-pool", "RECONCILING", "GVISOR")},
			wantErr: `pinned gvisor sandbox pool "my-sandbox-pool" has status "RECONCILING"`,
		},
		{
			name:    "pinned pool without the sandbox type",
			pools:   []*container.NodePool{pool("my-sandbox-pool", "RUNNING")},
			wantErr: "does not have sandboxConfig.type GVISOR",
		},
		{
			name:    "pinned pool missing",
			wantErr: `pinned gvisor sandbox pool "my-sandbox-pool" not found`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			provider := (&sourceTemplateFake{nodePools: tc.pools}).provider(t)
			provider.sandboxPreferredPoolNames = map[v1alpha1.SandboxType]string{v1alpha1.SandboxTypeGVisor: "my-sandbox-pool"}

			got, err := provider.GetSandboxPoolName(context.Background(), v1alpha1.SandboxTypeGVisor)

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestEnsureSandboxFallbackPool(t *testing.T) {
	var captured *container.CreateNodePoolRequest
	srv := ensureSrv(t, nil, 0, 0, &captured)
	defer srv.Close()
	provider := newProvider(t, srv, "")
	provider.defaultServiceAccount = "sa@proj.iam.gserviceaccount.com"

	require.NoError(t, provider.EnsureSandboxFallbackPool(context.Background(), v1alpha1.SandboxTypeGVisor))

	require.NotNil(t, captured)
	require.Equal(t, "karpenter-fallback-gvisor", captured.NodePool.Name)
	require.Equal(t, "GVISOR", captured.NodePool.Config.SandboxConfig.Type)
	require.Equal(t, "COS_CONTAINERD", captured.NodePool.Config.ImageType)
	require.Equal(t, "sa@proj.iam.gserviceaccount.com", captured.NodePool.Config.ServiceAccount)
	require.Zero(t, captured.NodePool.InitialNodeCount)
	require.True(t, captured.NodePool.Config.ShieldedInstanceConfig.EnableSecureBoot)
}

func TestEnsureSandboxFallbackPoolSkipsPinnedType(t *testing.T) {
	var captured *container.CreateNodePoolRequest
	srv := ensureSrv(t, nil, 0, 0, &captured)
	defer srv.Close()
	provider := newProvider(t, srv, "")
	provider.sandboxPreferredPoolNames = map[v1alpha1.SandboxType]string{v1alpha1.SandboxTypeGVisor: "my-sandbox-pool"}

	require.NoError(t, provider.EnsureSandboxFallbackPool(context.Background(), v1alpha1.SandboxTypeGVisor))
	require.Nil(t, captured, "a pinned sandbox type never gets a fallback pool")
}

func TestGetSandboxPoolNameKeepsPoolWhileSelectionFails(t *testing.T) {
	fake := &sourceTemplateFake{nodePools: []*container.NodePool{sandboxPool("sandbox", "RUNNING", "GVISOR")}}
	provider := fake.provider(t)
	ctx := context.Background()

	got, err := provider.GetSandboxPoolName(ctx, v1alpha1.SandboxTypeGVisor)
	require.NoError(t, err)
	require.Equal(t, "sandbox", got)

	fake.nodePools = []*container.NodePool{sandboxPool("sandbox", "RECONCILING", "GVISOR")}
	provider.refreshSandboxPools(ctx)
	got, err = provider.GetSandboxPoolName(ctx, v1alpha1.SandboxTypeGVisor)
	require.NoError(t, err, "a GKE upgrade of the sandbox pool must not stop sandbox launches")
	require.Equal(t, "sandbox", got)

	fake.nodePools = []*container.NodePool{sandboxPool("sandbox", "RUNNING", "GVISOR"), sandboxPool("a-sandbox", "RUNNING", "GVISOR")}
	provider.refreshSandboxPools(ctx)
	got, err = provider.GetSandboxPoolName(ctx, v1alpha1.SandboxTypeGVisor)
	require.NoError(t, err)
	require.Equal(t, "a-sandbox", got, "Sync picks up a newly preferred pool")

	fake.nodePools = []*container.NodePool{pool("default-pool", "RUNNING")}
	provider.refreshSandboxPools(ctx)
	_, err = provider.GetSandboxPoolName(ctx, v1alpha1.SandboxTypeGVisor)
	require.ErrorIs(t, err, errNoSandboxPool, "a deleted sandbox pool is dropped so the fallback pool can be created")
}

func TestRefreshSandboxPoolsKeepsPoolOnTransientError(t *testing.T) {
	fake := &sourceTemplateFake{nodePools: []*container.NodePool{sandboxPool("sandbox", "RUNNING", "GVISOR")}}
	provider := fake.provider(t)
	ctx := context.Background()
	_, err := provider.GetSandboxPoolName(ctx, v1alpha1.SandboxTypeGVisor)
	require.NoError(t, err)

	provider.containerService.BasePath = "http://127.0.0.1:1/"
	provider.refreshSandboxPools(ctx)

	got, err := provider.GetSandboxPoolName(ctx, v1alpha1.SandboxTypeGVisor)
	require.NoError(t, err)
	require.Equal(t, "sandbox", got)
}

func TestEnsureSandboxFallbackPoolOnlyWithoutAnySandboxPool(t *testing.T) {
	for name, pools := range map[string][]*container.NodePool{
		"pool of the type upgrading": {sandboxPool("sandbox", "RECONCILING", "GVISOR")},
		"pool of the type running":   {sandboxPool("sandbox", "RUNNING", "GVISOR")},
	} {
		t.Run(name, func(t *testing.T) {
			var created bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodPost {
					created = true
				}
				_ = json.NewEncoder(w).Encode(&container.ListNodePoolsResponse{NodePools: pools})
			}))
			defer srv.Close()

			require.NoError(t, newProvider(t, srv, "").EnsureSandboxFallbackPool(context.Background(), v1alpha1.SandboxTypeGVisor))
			require.False(t, created, "no fallback pool while the cluster has a pool of the sandbox type")
		})
	}

	t.Run("node pool listing fails", func(t *testing.T) {
		var created bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				created = true
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		require.NoError(t, newProvider(t, srv, "").EnsureSandboxFallbackPool(context.Background(), v1alpha1.SandboxTypeGVisor))
		require.False(t, created, "a transient error must not create a fallback pool")
	})
}

func TestEnsureSandboxFallbackPoolMicroVM(t *testing.T) {
	var captured *container.CreateNodePoolRequest
	srv := ensureSrv(t, nil, 0, 0, &captured)
	defer srv.Close()

	require.NoError(t, newProvider(t, srv, "").EnsureSandboxFallbackPool(context.Background(), v1alpha1.SandboxTypeMicroVM))

	require.NotNil(t, captured)
	require.Equal(t, "karpenter-fallback-microvm", captured.NodePool.Name)
	require.Equal(t, "MICROVM", captured.NodePool.Config.SandboxConfig.Type)
	require.Equal(t, "n2-standard-2", captured.NodePool.Config.MachineType, "GKE rejects microVM pools on E2, the default machine type")
	require.True(t, captured.NodePool.Config.AdvancedMachineFeatures.EnableNestedVirtualization)
}

func TestGetSandboxPoolNameMicroVM(t *testing.T) {
	fake := &sourceTemplateFake{nodePools: []*container.NodePool{
		sandboxPool("a-gvisor", "RUNNING", "GVISOR"),
		sandboxPool("b-microvm", "RUNNING", "MICROVM"),
	}}

	got, err := fake.provider(t).GetSandboxPoolName(context.Background(), v1alpha1.SandboxTypeMicroVM)

	require.NoError(t, err)
	require.Equal(t, "b-microvm", got)
}
