/*
Copyright 2025 The CloudPilot AI Authors.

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
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/patrickmn/go-cache"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/googleapi"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/utils/ptr"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/metadata"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/operator/options"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/offerings/unavailableofferings"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/utils"
)

func bulkTestInstanceType(name, family string, price float64, zones ...string) *cloudprovider.InstanceType {
	reqs := scheduling.NewRequirements(
		scheduling.NewRequirement(corev1.LabelArchStable, corev1.NodeSelectorOpIn, "amd64"),
		scheduling.NewRequirement(v1alpha1.LabelInstanceFamily, corev1.NodeSelectorOpIn, family),
		scheduling.NewRequirement(v1alpha1.LabelInstanceLocalSsdCount, corev1.NodeSelectorOpIn, "0"),
	)
	instanceType := &cloudprovider.InstanceType{Name: name, Requirements: reqs}
	for _, zone := range zones {
		instanceType.Offerings = append(instanceType.Offerings, &cloudprovider.Offering{
			Available: true,
			Price:     price,
			Requirements: scheduling.NewRequirements(
				scheduling.NewRequirement(karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, karpv1.CapacityTypeSpot),
				scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zone),
			),
		})
	}
	return instanceType
}

func bulkTestCandidate(name, key string, price float64, zones ...string) *bulkCandidate {
	return &bulkCandidate{
		instanceType: &cloudprovider.InstanceType{Name: name},
		properties:   &compute.InstanceProperties{},
		requestKey:   key,
		diskKey:      "disks",
		zones:        zones,
		price:        price,
	}
}

func rankMachineTypes(request *bulkRequest) [][]string {
	return lo.Map(request.ranks, func(rank *bulkRank, _ int) []string {
		return lo.FlatMap(rank.selections, func(s *bulkSelection, _ int) []string { return s.machineTypes })
	})
}

func TestGroupBulkRequests_OnDemandRanksByPrice(t *testing.T) {
	t.Parallel()

	requests := groupBulkRequests([]*bulkCandidate{
		bulkTestCandidate("n2d-standard-8", "same", 0.1, "us-central1-a"),
		bulkTestCandidate("n2-standard-8", "same", 0.1, "us-central1-b"),
		bulkTestCandidate("e2-standard-8", "same", 0.2, "us-central1-a"),
	}, karpv1.CapacityTypeOnDemand)

	require.Len(t, requests, 1)
	require.Equal(t, [][]string{{"n2d-standard-8", "n2-standard-8"}, {"e2-standard-8"}}, rankMachineTypes(requests[0]))
	require.Equal(t, []string{"us-central1-a", "us-central1-b"}, requests[0].zones)
	require.Equal(t, []string{"us-central1-b"}, requests[0].memberZones["n2-standard-8"])
}

func TestGroupBulkRequests_SpotBandsWithinFivePercent(t *testing.T) {
	t.Parallel()

	requests := groupBulkRequests([]*bulkCandidate{
		bulkTestCandidate("a", "same", 1.0),
		bulkTestCandidate("b", "same", 1.04),
		bulkTestCandidate("c", "same", 1.06),
		bulkTestCandidate("d", "same", 1.11),
	}, karpv1.CapacityTypeSpot)

	require.Len(t, requests, 1)
	require.Equal(t, [][]string{{"a", "b"}, {"c", "d"}}, rankMachineTypes(requests[0]),
		"a band starts at its cheapest member, so c starts a new one that d joins")
}

func TestGroupBulkRequests_SplitsByRequestKeyAndGCELimits(t *testing.T) {
	t.Parallel()

	var candidates []*bulkCandidate
	for i := range maxInstanceSelections + 5 {
		candidates = append(candidates, bulkTestCandidate(fmt.Sprintf("type-%d", i), "same", float64(i+1)))
	}
	candidates = append(candidates, bulkTestCandidate("other", "different", 0.5))

	requests := groupBulkRequests(candidates, karpv1.CapacityTypeOnDemand)

	require.Len(t, requests, 3)
	require.Len(t, requests[0].ranks, maxInstanceSelections)
	require.Len(t, requests[0].members, maxInstanceTypes)
	require.Len(t, requests[1].members, 5)
	require.Equal(t, []string{"other"}, requests[2].machineTypes())
}

func TestBulkRequestResource_OverridesDisksOnlyWhereTheyDiffer(t *testing.T) {
	t.Parallel()

	base := bulkTestCandidate("n2-standard-8", "same", 1, "us-central1-a")
	base.properties.Disks = []*compute.AttachedDisk{{Boot: true, DeviceName: bulkBootDiskDeviceName}}
	base.diskKey = "boot"
	other := bulkTestCandidate("n4-standard-8", "same", 1, "us-central1-a")
	other.properties.Disks = []*compute.AttachedDisk{{Boot: true, DeviceName: bulkBootDiskDeviceName, InitializeParams: &compute.AttachedDiskInitializeParams{DiskType: "hyperdisk-balanced"}}}
	other.diskKey = "hyperdisk"

	requests := groupBulkRequests([]*bulkCandidate{base, other}, karpv1.CapacityTypeOnDemand)
	require.Len(t, requests, 1)
	selections := requests[0].resource("karpenter-node", []string{"us-central1-a"}).InstanceFlexibilityPolicy.InstanceSelections

	require.Len(t, selections, 2)
	require.Nil(t, selections["rank-0-0"].Disks)
	require.Equal(t, []string{"n2-standard-8"}, selections["rank-0-0"].MachineTypes)
	require.Equal(t, other.properties.Disks, selections["rank-0-1"].Disks)
	require.Equal(t, []string{"n4-standard-8"}, selections["rank-0-1"].MachineTypes)
}

func TestBulkRequestID_IsStablePerNodeClaimAndBody(t *testing.T) {
	t.Parallel()

	resource := buildBulkInsertResource("karpenter-node", &compute.InstanceProperties{}, &compute.InstanceFlexibilityPolicy{}, &compute.LocationPolicy{})
	first, err := bulkRequestID("uid-1", resource)
	require.NoError(t, err)
	again, err := bulkRequestID("uid-1", resource)
	require.NoError(t, err)
	otherClaim, err := bulkRequestID("uid-2", resource)
	require.NoError(t, err)
	resource.InstanceProperties.Labels = map[string]string{"changed": "true"}
	otherBody, err := bulkRequestID("uid-1", resource)
	require.NoError(t, err)

	require.Equal(t, first, again)
	require.NotEqual(t, first, otherClaim)
	require.NotEqual(t, first, otherBody)
}

func TestBulkInstanceProperties_OmitsMachineSpecificValues(t *testing.T) {
	t.Parallel()

	props := bulkInstanceProperties(&compute.Instance{
		MachineType: "zones/us-central1-a/machineTypes/n2-standard-8",
		Metadata: &compute.Metadata{Items: []*compute.MetadataItems{
			{Key: metadata.KubeEnvKey, Value: ptr.To("env")},
			{Key: metadata.KubeLabelsKey, Value: ptr.To("labels")},
			{Key: metadata.KubeletConfigKey, Value: ptr.To("config")},
			{Key: "cluster-name", Value: ptr.To("cluster")},
		}},
		Disks: []*compute.AttachedDisk{
			{Boot: true, InitializeParams: &compute.AttachedDiskInitializeParams{DiskType: "projects/p/zones/us-central1-a/diskTypes/pd-balanced"}},
			{DeviceName: "data", InitializeParams: &compute.AttachedDiskInitializeParams{DiskType: "projects/p/zones/us-central1-a/diskTypes/pd-ssd"}},
		},
		Params: &compute.InstanceParams{ResourceManagerTags: map[string]string{"tagKeys/1": "tagValues/2"}},
	})

	require.Equal(t, []string{"cluster-name"}, lo.Map(props.Metadata.Items, func(item *compute.MetadataItems, _ int) string { return item.Key }))
	require.Equal(t, "pd-balanced", props.Disks[0].InitializeParams.DiskType)
	require.Equal(t, bulkBootDiskDeviceName, props.Disks[0].DeviceName)
	require.Equal(t, "pd-ssd", props.Disks[1].InitializeParams.DiskType)
	require.Equal(t, map[string]string{"tagKeys/1": "tagValues/2"}, props.ResourceManagerTags)
}

func TestBulkRequestKeys(t *testing.T) {
	t.Parallel()

	n2 := bulkTestInstanceType("n2-standard-8", "n2", 1)
	e2 := bulkTestInstanceType("e2-standard-8", "e2", 1)
	named := func(diskType string) *compute.InstanceProperties {
		return &compute.InstanceProperties{Disks: []*compute.AttachedDisk{{Boot: true, DeviceName: bulkBootDiskDeviceName, InitializeParams: &compute.AttachedDiskInitializeParams{DiskType: diskType}}}}
	}

	n2Key, n2Disks, err := bulkRequestKeys(named("pd-balanced"), n2)
	require.NoError(t, err)
	e2Key, e2Disks, err := bulkRequestKeys(named("pd-ssd"), e2)
	require.NoError(t, err)
	require.Equal(t, n2Key, e2Key, "named disks are matched per selection, so they do not split requests")
	require.NotEqual(t, n2Disks, e2Disks)

	unnamed := &compute.InstanceProperties{Disks: []*compute.AttachedDisk{{InitializeParams: &compute.AttachedDiskInitializeParams{DiskType: "pd-ssd"}}}}
	unnamedKey, _, err := bulkRequestKeys(unnamed, n2)
	require.NoError(t, err)
	require.NotEqual(t, n2Key, unnamedKey)

	platform := named("pd-balanced")
	platform.MinCpuPlatform = "Intel Ice Lake"
	n2Platform, _, err := bulkRequestKeys(platform, n2)
	require.NoError(t, err)
	e2Platform, _, err := bulkRequestKeys(platform, e2)
	require.NoError(t, err)
	require.NotEqual(t, n2Platform, e2Platform, "a minimum CPU platform keeps machine families apart")
}

func TestContainsToken(t *testing.T) {
	t.Parallel()

	require.True(t, containsToken("Machine type n2-standard-8 is not supported.", "n2-standard-8"))
	require.True(t, containsToken("'zones/us-central1-a/machineTypes/n2-standard-8'", "n2-standard-8"))
	require.False(t, containsToken("Machine type n2-standard-80 is not supported.", "n2-standard-8"))
	require.False(t, containsToken("Machine type xn2-standard-8 is not supported.", "n2-standard-8"))
}

func TestSupportsNodeClassDisks(t *testing.T) {
	t.Parallel()

	nodeClass := &v1alpha1.GCENodeClass{Spec: v1alpha1.GCENodeClassSpec{Disks: []v1alpha1.Disk{{Category: "pd-balanced", Boot: true, SizeGiB: 100}}}}
	require.True(t, supportsNodeClassDisks(bulkTestInstanceType("n2-standard-8", "n2", 1), nodeClass))
	require.False(t, supportsNodeClassDisks(bulkTestInstanceType("n4-standard-8", "n4", 1), nodeClass))
	require.True(t, supportsNodeClassDisks(bulkTestInstanceType("n4-standard-8", "n4", 1), &v1alpha1.GCENodeClass{}))
}

func TestBulkZones_SkipsUnavailableAndIncompatibleOfferings(t *testing.T) {
	t.Parallel()

	uo := unavailableofferings.NewUnavailableOfferings()
	uo.MarkUnavailable(context.Background(), "ICE", "n2-standard-16", "us-central1-a", karpv1.CapacityTypeSpot)
	p := &DefaultProvider{
		gkeProvider:          &fakeGKEProvider{zones: []string{"us-central1-a", "us-central1-b", "us-central1-c"}},
		unavailableOfferings: uo,
	}
	instanceType := bulkTestInstanceType("n2-standard-16", "n2", 1, "us-central1-a", "us-central1-b")

	zones, err := p.bulkZones(context.Background(), scheduling.NewRequirements(), []*cloudprovider.InstanceType{instanceType}, karpv1.CapacityTypeSpot)
	require.NoError(t, err)
	require.Equal(t, []string{"us-central1-b"}, zones)
}

func TestCheapestPriceInZones(t *testing.T) {
	t.Parallel()

	instanceType := bulkTestInstanceType("n2-standard-16", "n2", 1, "us-central1-a")
	instanceType.Offerings = append(instanceType.Offerings, bulkTestInstanceType("n2-standard-16", "n2", 0.5, "us-central1-b").Offerings...)

	reqs := scheduling.NewRequirements()
	require.Equal(t, 1.0, cheapestPriceInZones(instanceType, reqs, karpv1.CapacityTypeSpot, []string{"us-central1-a"}))
	require.Equal(t, 0.5, cheapestPriceInZones(instanceType, reqs, karpv1.CapacityTypeSpot, []string{"us-central1-a", "us-central1-b"}))
	require.Equal(t, math.MaxFloat64, cheapestPriceInZones(instanceType, reqs, karpv1.CapacityTypeSpot, []string{"us-central1-c"}))
}

func TestBulkLocationPolicy(t *testing.T) {
	t.Parallel()

	policy := bulkLocationPolicy(
		[]string{"us-central1-a", "us-central1-b"},
		[]string{"us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"},
	)
	require.Len(t, policy.Locations, 4)
	require.Equal(t, "ALLOW", policy.Locations["zones/us-central1-a"].Preference)
	require.Equal(t, "ALLOW", policy.Locations["zones/us-central1-b"].Preference)
	require.Equal(t, "DENY", policy.Locations["zones/us-central1-c"].Preference)
	require.Equal(t, "DENY", policy.Locations["zones/us-central1-f"].Preference)

	missing := bulkLocationPolicy([]string{"us-central1-a"}, []string{"us-central1-b"})
	require.Equal(t, "ALLOW", missing.Locations["zones/us-central1-a"].Preference)
	require.Equal(t, "DENY", missing.Locations["zones/us-central1-b"].Preference)
}

func TestBuildBulkInsertResource_WireFormat(t *testing.T) {
	t.Parallel()

	request := groupBulkRequests([]*bulkCandidate{
		bulkTestCandidate("n2-standard-16", "same", 1.0, "us-central1-a"),
		bulkTestCandidate("n2-highcpu-16", "same", 2.0, "us-central1-b"),
	}, karpv1.CapacityTypeOnDemand)[0]

	raw, err := request.resource("karpenter-node-1", []string{"us-central1-a", "us-central1-b", "us-central1-c"}).MarshalJSON()
	require.NoError(t, err)
	decoded := map[string]any{}
	require.NoError(t, json.Unmarshal(raw, &decoded))

	require.Equal(t, "1", decoded["count"])
	require.Equal(t, "1", decoded["minCount"])
	require.Contains(t, decoded["perInstanceProperties"].(map[string]any), "karpenter-node-1")
	require.NotContains(t, decoded, "namePattern")
	require.NotContains(t, decoded["instanceProperties"], "machineType")

	selections := decoded["instanceFlexibilityPolicy"].(map[string]any)["instanceSelections"].(map[string]any)
	require.Len(t, selections, 2)
	require.NotContains(t, selections["rank-0"].(map[string]any), "rank")
	require.Equal(t, []any{"n2-standard-16"}, selections["rank-0"].(map[string]any)["machineTypes"])
	require.Equal(t, "1", selections["rank-1"].(map[string]any)["rank"])

	locations := decoded["locationPolicy"].(map[string]any)["locations"].(map[string]any)
	require.Equal(t, "ALLOW", locations["zones/us-central1-a"].(map[string]any)["preference"])
	require.Equal(t, "ALLOW", locations["zones/us-central1-b"].(map[string]any)["preference"])
	require.Equal(t, "DENY", locations["zones/us-central1-c"].(map[string]any)["preference"])
}

func TestBulkCreatedInstance(t *testing.T) {
	t.Parallel()

	created := &compute.Instance{
		Name:        "karpenter-node",
		MachineType: "zones/us-central1-b/machineTypes/n2-standard-4",
		Zone:        "zones/us-central1-b",
	}

	instance := bulkCreatedInstance(created, 4567, "test-project", "projects/images/cos", karpv1.CapacityTypeSpot)
	require.Equal(t, "projects/images/cos", instance.ImageID)
	require.Equal(t, uint64(4567), instance.NumericID)
	require.Equal(t, "n2-standard-4", instance.Type)
	require.Equal(t, "us-central1-b", instance.Location)
}

func quotaTestProvider() *DefaultProvider {
	return &DefaultProvider{
		region:               "us-central1",
		unavailableOfferings: unavailableofferings.NewUnavailableOfferings(),
		bulkRejectedTypes:    cache.New(time.Hour, time.Hour),
	}
}

func quotaTestLaunch() (*bulkLaunch, *bulkRequest) {
	n2 := &bulkCandidate{instanceType: bulkTestInstanceType("n2-standard-8", "n2", 1, "us-central1-a", "us-central1-b"), zones: []string{"us-central1-a", "us-central1-b"}, price: 1}
	gpu := &bulkCandidate{instanceType: bulkTestInstanceType("g2-standard-8", "g2", 2, "us-central1-a"), zones: []string{"us-central1-a"}, price: 2}
	gpu.instanceType.Requirements.Add(scheduling.NewRequirement(v1alpha1.LabelInstanceGPUCount, corev1.NodeSelectorOpIn, "1"))
	for _, c := range []*bulkCandidate{n2, gpu} {
		c.properties = &compute.InstanceProperties{}
		c.requestKey, c.diskKey = "same", "disks"
	}
	launch := &bulkLaunch{
		nodeClass:    &v1alpha1.GCENodeClass{},
		capacityType: karpv1.CapacityTypeSpot,
		candidates:   []*bulkCandidate{n2, gpu},
		dropped:      sets.New[string](),
	}
	return launch, groupBulkRequests(launch.candidates, karpv1.CapacityTypeSpot)[0]
}

func TestHandleBulkQuota(t *testing.T) {
	t.Parallel()

	details := insufficientCapacityDetails{code: quotaExceededCode, message: "quota"}
	for _, tc := range []struct {
		metric      string
		outcome     bulkOutcome
		unavailable []string
	}{
		{metric: "PREEMPTIBLE_CPUS", outcome: bulkEndCapacityType},
		{metric: "INSTANCES", outcome: bulkEndCapacityType},
		{metric: "N2_CPUS", outcome: bulkRetry, unavailable: []string{"n2-standard-8/us-central1-a", "n2-standard-8/us-central1-b"}},
		{metric: "PREEMPTIBLE_NVIDIA_L4_GPUS", outcome: bulkRetry, unavailable: []string{"g2-standard-8/us-central1-a"}},
		{metric: "", outcome: bulkPerType},
	} {
		t.Run(lo.CoalesceOrEmpty(tc.metric, "no metric"), func(t *testing.T) {
			t.Parallel()
			p := quotaTestProvider()
			launch, request := quotaTestLaunch()

			failure := p.handleBulkQuota(context.Background(), launch, request, details, tc.metric)

			require.Equal(t, tc.outcome, failure.outcome)
			var unavailable []string
			for _, c := range launch.candidates {
				for _, zone := range []string{"us-central1-a", "us-central1-b"} {
					if p.unavailableOfferings.IsUnavailable(c.name(), zone, karpv1.CapacityTypeSpot) {
						unavailable = append(unavailable, c.name()+"/"+zone)
					}
				}
			}
			require.Equal(t, tc.unavailable, unavailable)
		})
	}
}

func TestHandleBulkQuota_ZeroTTLDoesNotMarkOfferings(t *testing.T) {
	t.Parallel()

	p := quotaTestProvider()
	launch, request := quotaTestLaunch()
	ctx := options.ToContext(context.Background(), &options.Options{QuotaExceededTTL: 0})

	failure := p.handleBulkQuota(ctx, launch, request, insufficientCapacityDetails{code: quotaExceededCode}, "N2_CPUS")

	require.Equal(t, bulkFail, failure.outcome)
	require.False(t, p.unavailableOfferings.IsUnavailable("n2-standard-8", "us-central1-a", karpv1.CapacityTypeSpot))
}

func TestClassifyBulkInsertError(t *testing.T) {
	t.Parallel()

	p := quotaTestProvider()
	launch, request := quotaTestLaunch()
	ctx := context.Background()

	unavailable := p.classifyBulkInsertError(ctx, launch, request, &googleapi.Error{Code: 503, Message: "backend error"})
	require.Equal(t, bulkFail, unavailable.outcome)
	require.True(t, unavailable.pending, "a request without an answer may still create the VM")

	named := &googleapi.Error{Code: 400, Message: "Invalid value for field: machine type g2-standard-8 is not valid"}
	rejected := p.classifyBulkInsertError(ctx, launch, request, named)
	require.Equal(t, bulkRetry, rejected.outcome)
	require.True(t, launch.dropped.Has("g2-standard-8"))
	require.True(t, p.bulkTypeRejected(launch.nodeClass, "g2-standard-8"))

	again := p.classifyBulkInsertError(ctx, launch, request, named)
	require.Equal(t, bulkPerType, again.outcome, "a rejected request is retried only once")

	unnamed := p.classifyBulkInsertError(ctx, launch, request, &googleapi.Error{Code: 400, Message: "Invalid value"})
	require.Equal(t, bulkPerType, unnamed.outcome)
}

func TestClassifyBulkOperationErrors_IgnoresMinCountAndMarksStockout(t *testing.T) {
	t.Parallel()

	p := quotaTestProvider()
	launch, request := quotaTestLaunch()
	op := &compute.Operation{Name: "op-bulk", Error: &compute.OperationError{Errors: []*compute.OperationErrorErrors{
		{Code: bulkMinCountNotReached, Message: "min count not reached"},
		{Code: "ZONE_RESOURCE_POOL_EXHAUSTED", Message: "stockout"},
	}}}

	failure := p.classifyBulkOperationErrors(context.Background(), launch, request, op)

	require.Equal(t, bulkRetry, failure.outcome)
	require.True(t, cloudprovider.IsInsufficientCapacityError(failure.err))
	require.True(t, p.unavailableOfferings.IsUnavailable("n2-standard-8", "us-central1-b", karpv1.CapacityTypeSpot))
	require.True(t, p.unavailableOfferings.IsUnavailable("g2-standard-8", "us-central1-a", karpv1.CapacityTypeSpot))
}

func TestClassifyBulkOperationErrors_UnsupportedDropsReportedType(t *testing.T) {
	t.Parallel()

	p := quotaTestProvider()
	launch, request := quotaTestLaunch()
	op := &compute.Operation{Name: "op-bulk", Error: &compute.OperationError{Errors: []*compute.OperationErrorErrors{
		{Code: "MACHINE_TYPE_UNSUPPORTED", Message: "Machine type g2-standard-8 is not supported in zone us-central1-a."},
	}}}

	failure := p.classifyBulkOperationErrors(context.Background(), launch, request, op)

	require.Equal(t, bulkRetry, failure.outcome)
	require.True(t, launch.dropped.Has("g2-standard-8"))
	require.False(t, p.unavailableOfferings.IsUnavailable("n2-standard-8", "us-central1-a", karpv1.CapacityTypeSpot))
}

// fakeBulkGCE is a Compute Engine API that creates the VM of an accepted
// bulkInsert in the zone and machine type place picks.
type fakeBulkGCE struct {
	t   *testing.T
	uid string

	mu         sync.Mutex
	requests   []compute.BulkInsertInstanceResource
	requestIDs []string
	// reject returns the status and error reason of the n-th bulkInsert, or 0
	// to accept it.
	reject func(n int, resource compute.BulkInsertInstanceResource) (int, string)
	// place returns the machine type and zone GCE picks for a request.
	place      func(resource compute.BulkInsertInstanceResource) (string, string)
	vm         *compute.Instance
	metadata   []*compute.Metadata
	deleted    []string
	perTypeIns []string
}

func (f *fakeBulkGCE) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/projects/test-project")
	switch {
	case r.Method == http.MethodPost && path == "/regions/us-central1/instances/bulkInsert":
		f.bulkInsert(w, r)
	case strings.HasPrefix(path, "/regions/us-central1/operations/"):
		status := lo.Ternary(f.vm != nil && len(f.metadata) == 0, "RUNNING", "DONE")
		writeJSON(w, map[string]any{"name": "op-bulk", "status": status})
	case path == "/regions/us-central1":
		writeJSON(w, map[string]any{"zones": []string{"zones/us-central1-a", "zones/us-central1-b", "zones/us-central1-c"}})
	case path == "/aggregated/instances":
		f.aggregatedList(w)
	default:
		f.serveZonal(w, r, path)
	}
}

func (f *fakeBulkGCE) aggregatedList(w http.ResponseWriter) {
	if f.vm == nil {
		writeJSON(w, map[string]any{})
		return
	}
	writeJSON(w, map[string]any{"items": map[string]any{f.vm.Zone: map[string]any{"instances": []*compute.Instance{f.vm}}}})
}

func (f *fakeBulkGCE) serveZonal(w http.ResponseWriter, r *http.Request, path string) {
	switch {
	case strings.HasSuffix(path, "/setMetadata"):
		f.setMetadata(w, r)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/instances"):
		f.perTypeIns = append(f.perTypeIns, path)
		writeJSON(w, map[string]any{"name": "op-zone", "status": "DONE", "targetId": "3003"})
	case strings.Contains(path, "/operations/"):
		writeJSON(w, map[string]any{"name": "op-zone", "status": "DONE", "targetId": "3003"})
	case r.Method == http.MethodDelete:
		f.deleted = append(f.deleted, lastPathSegment(path))
		f.vm = nil
		writeJSON(w, map[string]any{"name": "op-zone", "status": "DONE"})
	case r.Method == http.MethodGet && f.vm != nil && lastPathSegment(path) == f.vm.Name:
		writeJSON(w, f.vm)
	default:
		w.WriteHeader(http.StatusNotFound)
		writeJSON(w, map[string]any{"error": map[string]any{"code": 404, "message": "not found"}})
	}
}

func (f *fakeBulkGCE) bulkInsert(w http.ResponseWriter, r *http.Request) {
	var resource compute.BulkInsertInstanceResource
	require.NoError(f.t, json.NewDecoder(r.Body).Decode(&resource))
	f.requests = append(f.requests, resource)
	f.requestIDs = append(f.requestIDs, r.URL.Query().Get("requestId"))
	if status, message := f.reject(len(f.requests), resource); status != 0 {
		reason, _, _ := strings.Cut(message, " ")
		w.WriteHeader(status)
		writeJSON(w, map[string]any{"error": map[string]any{"code": status, "message": message, "errors": []map[string]string{{"reason": reason, "message": message}}}})
		return
	}
	machineType, zone := f.place(resource)
	labels := lo.Assign(resource.InstanceProperties.Labels, map[string]string{utils.SanitizeGCELabelValue(utils.LabelNodeClaimUIDKey): f.uid})
	f.vm = &compute.Instance{
		Name:        lo.Keys(resource.PerInstanceProperties)[0],
		Id:          2002,
		MachineType: "zones/" + zone + "/machineTypes/" + machineType,
		Zone:        "zones/" + zone,
		Status:      InstanceStatusProvisioning,
		Labels:      labels,
		Metadata:    &compute.Metadata{Fingerprint: "fp-0", Items: resource.InstanceProperties.Metadata.Items},
	}
	writeJSON(w, map[string]any{"name": "op-bulk", "status": "RUNNING"})
}

func (f *fakeBulkGCE) setMetadata(w http.ResponseWriter, r *http.Request) {
	var md compute.Metadata
	require.NoError(f.t, json.NewDecoder(r.Body).Decode(&md))
	if f.vm == nil {
		w.WriteHeader(http.StatusNotFound)
		writeJSON(w, map[string]any{"error": map[string]any{"code": 404, "message": "not found"}})
		return
	}
	if md.Fingerprint != f.vm.Metadata.Fingerprint {
		w.WriteHeader(http.StatusPreconditionFailed)
		writeJSON(w, map[string]any{"error": map[string]any{"code": 412, "message": "fingerprint mismatch"}})
		return
	}
	f.metadata = append(f.metadata, &md)
	f.vm.Metadata = &compute.Metadata{Fingerprint: fmt.Sprintf("fp-%d", len(f.metadata)), Items: md.Items}
	writeJSON(w, map[string]any{"name": "op-zone", "status": "DONE"})
}

func firstMember(resource compute.BulkInsertInstanceResource) string {
	return resource.InstanceFlexibilityPolicy.InstanceSelections["rank-0"].MachineTypes[0]
}

func requestMachineTypes(resource compute.BulkInsertInstanceResource) []string {
	return lo.FlatMap(lo.Values(resource.InstanceFlexibilityPolicy.InstanceSelections), func(s compute.InstanceFlexibilityPolicyInstanceSelection, _ int) []string {
		return s.MachineTypes
	})
}

func newFakeBulkProvider(t *testing.T, fake *fakeBulkGCE) *DefaultProvider {
	t.Helper()
	fake.t, fake.uid = t, "uid-1"
	if fake.reject == nil {
		fake.reject = func(int, compute.BulkInsertInstanceResource) (int, string) { return 0, "" }
	}
	p := newFakeComputeProvider(t, fake)
	useFakeCreateDependencies(p, "us-central1-a", "us-central1-b", "us-central1-c")
	p.bulkFlexibleInsert = true
	return p
}

func bulkTestNodeClaim() *karpv1.NodeClaim {
	nodeClaim := spotOrOnDemandNodeClaim()
	nodeClaim.Name = "flexible"
	nodeClaim.UID = "uid-1"
	return nodeClaim
}

func bulkSpotInstanceType(name, family string, price float64, zones ...string) *cloudprovider.InstanceType {
	instanceType := makeNonGPUIT()
	instanceType.Name = name
	instanceType.Requirements.Add(
		scheduling.NewRequirement(v1alpha1.LabelInstanceFamily, corev1.NodeSelectorOpIn, family),
		scheduling.NewRequirement(v1alpha1.LabelInstanceLocalSsdCount, corev1.NodeSelectorOpIn, "0"),
	)
	instanceType.Overhead.KubeReserved = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("1Gi")}
	instanceType.Offerings = bulkTestInstanceType(name, family, price, zones...).Offerings
	return instanceType
}

func bulkTestInstanceTypes() []*cloudprovider.InstanceType {
	return []*cloudprovider.InstanceType{
		bulkSpotInstanceType("n1-standard-8", "n1", 0.1, "us-central1-a"),
		bulkSpotInstanceType("e2-standard-8", "e2", 0.1, "us-central1-b"),
		bulkSpotInstanceType("c2d-standard-8", "c2d", 0.09, "us-central1-a"),
	}
}

func machineMetadataValues(md *compute.Metadata) map[string]string {
	values := map[string]string{}
	for _, item := range md.Items {
		values[item.Key] = lo.FromPtr(item.Value)
	}
	return values
}

func TestCreate_BulkInsertSetsMachineMetadataAfterPlacement(t *testing.T) {
	t.Parallel()

	fake := &fakeBulkGCE{place: func(compute.BulkInsertInstanceResource) (string, string) { return "e2-standard-8", "us-central1-b" }}
	p := newFakeBulkProvider(t, fake)

	instance, err := p.Create(context.Background(), imagesReadyNodeClass(), bulkTestNodeClaim(), bulkTestInstanceTypes())

	require.NoError(t, err)
	require.Len(t, fake.requests, 1)
	request := fake.requests[0]
	require.NotEmpty(t, fake.requestIDs[0])
	require.ElementsMatch(t, []string{"c2d-standard-8", "n1-standard-8", "e2-standard-8"}, requestMachineTypes(request))
	require.Equal(t, map[string]compute.LocationPolicyLocation{
		"zones/us-central1-a": {Preference: "ALLOW"},
		"zones/us-central1-b": {Preference: "ALLOW"},
		"zones/us-central1-c": {Preference: "DENY"},
	}, request.LocationPolicy.Locations)
	requested := machineMetadataValues(request.InstanceProperties.Metadata)
	for key := range machineMetadataKeys {
		require.NotContains(t, requested, key)
	}

	require.Len(t, fake.metadata, 1)
	require.Equal(t, "fp-0", fake.metadata[0].Fingerprint)
	set := machineMetadataValues(fake.metadata[0])
	require.Contains(t, set[metadata.KubeEnvKey], "ZONE: us-central1-b")
	require.Contains(t, set, metadata.KubeLabelsKey)
	require.Equal(t, "target configure script", set["configure-sh"], "metadata the request set is kept")

	require.Equal(t, "e2-standard-8", instance.Type)
	require.Equal(t, "us-central1-b", instance.Location)
	require.Equal(t, uint64(2002), instance.NumericID)
	require.NotEmpty(t, instance.KubeLabels)
	require.Empty(t, fake.deleted)
	require.Empty(t, fake.perTypeIns)
	_, tracked := p.trackedBulkAttempt(bulkTestNodeClaim())
	require.False(t, tracked)
}

func TestCreate_BulkInsertRetriesWithoutAnUnsupportedType(t *testing.T) {
	t.Parallel()

	fake := &fakeBulkGCE{
		reject: func(_ int, resource compute.BulkInsertInstanceResource) (int, string) {
			if lo.Contains(requestMachineTypes(resource), "c2d-standard-8") {
				return http.StatusBadRequest, "MACHINE_TYPE_UNSUPPORTED c2d-standard-8 is not supported in us-central1-a"
			}
			return 0, ""
		},
		place: func(_ compute.BulkInsertInstanceResource) (string, string) {
			return "n1-standard-8", "us-central1-a"
		},
	}
	p := newFakeBulkProvider(t, fake)

	instance, err := p.Create(context.Background(), imagesReadyNodeClass(), bulkTestNodeClaim(), bulkTestInstanceTypes())

	require.NoError(t, err)
	require.Len(t, fake.requests, 2)
	require.ElementsMatch(t, []string{"n1-standard-8", "e2-standard-8"}, requestMachineTypes(fake.requests[1]))
	require.True(t, p.unavailableOfferings.IsUnavailable("c2d-standard-8", "us-central1-a", karpv1.CapacityTypeSpot))
	require.False(t, p.unavailableOfferings.IsUnavailable("n1-standard-8", "us-central1-a", karpv1.CapacityTypeSpot))
	require.Equal(t, "n1-standard-8", instance.Type)
}

func TestCreate_BulkInsertStockoutOfEveryCandidateIsInsufficientCapacity(t *testing.T) {
	t.Parallel()

	fake := &fakeBulkGCE{
		reject: func(int, compute.BulkInsertInstanceResource) (int, string) {
			return http.StatusBadRequest, "ZONE_RESOURCE_POOL_EXHAUSTED"
		},
	}
	p := newFakeBulkProvider(t, fake)

	_, err := p.Create(context.Background(), imagesReadyNodeClass(), bulkTestNodeClaim(), bulkTestInstanceTypes())

	require.True(t, cloudprovider.IsInsufficientCapacityError(err))
	require.Len(t, fake.requests, 1)
	require.Empty(t, fake.perTypeIns, "every offering is marked, so the per-type path has nothing left to try")
}

func TestCreate_BulkInsertDeletesVMPlacedOutsideTheRequest(t *testing.T) {
	t.Parallel()

	fake := &fakeBulkGCE{place: func(compute.BulkInsertInstanceResource) (string, string) { return "e2-standard-8", "us-central1-c" }}
	p := newFakeBulkProvider(t, fake)

	_, err := p.Create(context.Background(), imagesReadyNodeClass(), bulkTestNodeClaim(), bulkTestInstanceTypes())

	require.ErrorContains(t, err, "did not offer")
	require.Equal(t, []string{"karpenter-flexible"}, fake.deleted)
	require.Empty(t, fake.metadata)
	require.Empty(t, fake.perTypeIns)
}

func TestCreate_BulkInsertKeepsNodeClaimZoneRequirement(t *testing.T) {
	t.Parallel()

	fake := &fakeBulkGCE{place: func(resource compute.BulkInsertInstanceResource) (string, string) {
		return firstMember(resource), "us-central1-a"
	}}
	p := newFakeBulkProvider(t, fake)
	nodeClaim := bulkTestNodeClaim()
	nodeClaim.Spec.Requirements = append(nodeClaim.Spec.Requirements, karpv1.NodeSelectorRequirementWithMinValues{
		Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"us-central1-a"},
	})

	_, err := p.Create(context.Background(), imagesReadyNodeClass(), nodeClaim, bulkTestInstanceTypes())

	require.NoError(t, err)
	require.Equal(t, map[string]compute.LocationPolicyLocation{
		"zones/us-central1-a": {Preference: "ALLOW"},
		"zones/us-central1-b": {Preference: "DENY"},
		"zones/us-central1-c": {Preference: "DENY"},
	}, fake.requests[0].LocationPolicy.Locations)
	require.NotContains(t, requestMachineTypes(fake.requests[0]), "e2-standard-8")
}

func TestCreate_BulkInsertResumesARequestWithUnknownOutcome(t *testing.T) {
	t.Parallel()

	fake := &fakeBulkGCE{
		reject: func(n int, _ compute.BulkInsertInstanceResource) (int, string) {
			return lo.Ternary(n == 1, http.StatusServiceUnavailable, 0), "backendError"
		},
		place: func(resource compute.BulkInsertInstanceResource) (string, string) {
			return firstMember(resource), "us-central1-a"
		},
	}
	p := newFakeBulkProvider(t, fake)

	_, err := p.Create(context.Background(), imagesReadyNodeClass(), bulkTestNodeClaim(), bulkTestInstanceTypes())
	require.Error(t, err)
	require.Empty(t, fake.perTypeIns, "an unknown outcome must not launch a second VM through the per-type path")
	_, tracked := p.trackedBulkAttempt(bulkTestNodeClaim())
	require.True(t, tracked)

	_, err = p.Create(context.Background(), imagesReadyNodeClass(), bulkTestNodeClaim(), bulkTestInstanceTypes())
	require.NoError(t, err)
	require.Len(t, fake.requestIDs, 2)
	require.Equal(t, fake.requestIDs[0], fake.requestIDs[1], "a resumed request is deduplicated by GCE")
}

func TestCreate_BulkInsertFallsBackToPerTypeOnUnrecognizedRejection(t *testing.T) {
	t.Parallel()

	fake := &fakeBulkGCE{
		reject: func(int, compute.BulkInsertInstanceResource) (int, string) { return http.StatusForbidden, "forbidden" },
		place:  func(compute.BulkInsertInstanceResource) (string, string) { return "", "" },
	}
	p := newFakeBulkProvider(t, fake)

	_, err := p.Create(context.Background(), imagesReadyNodeClass(), bulkTestNodeClaim(), bulkTestInstanceTypes())

	require.NoError(t, err)
	require.Len(t, fake.requests, 1)
	require.NotEmpty(t, fake.perTypeIns)
}

func TestCheckAdoptable(t *testing.T) {
	t.Parallel()

	fake := &fakeBulkGCE{}
	p := newFakeBulkProvider(t, fake)
	nodeClaim := bulkTestNodeClaim()
	ctx := context.Background()
	vm := func(status string, md *compute.Metadata) *compute.Instance {
		return &compute.Instance{Name: "karpenter-flexible", Zone: "zones/us-central1-a", Status: status, Metadata: md}
	}

	require.NoError(t, p.checkAdoptable(ctx, vm(InstanceStatusRunning, launchedMetadata()), nodeClaim))

	err := p.checkAdoptable(ctx, vm(InstanceStatusStopping, launchedMetadata()), nodeClaim)
	_, retry := lo.ErrorsAs[*adoptionRetryError](err)
	require.True(t, retry)

	p.trackBulkAttempt(nodeClaim, &bulkAttempt{})
	require.ErrorIs(t, p.checkAdoptable(ctx, vm(InstanceStatusProvisioning, nil), nodeClaim), errBulkLaunchPending)
	require.Empty(t, fake.deleted)

	p.settleBulkAttempt(nodeClaim, nil)
	err = p.checkAdoptable(ctx, vm(InstanceStatusProvisioning, nil), nodeClaim)
	_, retry = lo.ErrorsAs[*adoptionRetryError](err)
	require.True(t, retry)
	require.Equal(t, []string{"karpenter-flexible"}, fake.deleted)
}
