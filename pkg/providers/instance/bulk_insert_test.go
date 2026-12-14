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
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	compute "google.golang.org/api/compute/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/imagefamily"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/offerings/unavailableofferings"
)

func bulkTestInstanceType(name, arch string, price float64, gpu bool) *cloudprovider.InstanceType {
	reqs := scheduling.NewRequirements(
		scheduling.NewRequirement(corev1.LabelArchStable, corev1.NodeSelectorOpIn, arch),
		scheduling.NewRequirement(v1alpha1.LabelInstanceLocalSsdCount, corev1.NodeSelectorOpIn, "0"),
	)
	if gpu {
		reqs.Add(scheduling.NewRequirement(v1alpha1.LabelInstanceGPUCount, corev1.NodeSelectorOpIn, "1"))
	}
	return &cloudprovider.InstanceType{
		Name:         name,
		Requirements: reqs,
		Offerings: cloudprovider.Offerings{
			{
				Available: true,
				Price:     price,
				Requirements: scheduling.NewRequirements(
					scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "us-central1-a"),
				),
			},
		},
	}
}

func bulkTestNodeClass() *v1alpha1.GCENodeClass {
	return &v1alpha1.GCENodeClass{
		Spec: v1alpha1.GCENodeClassSpec{
			Disks: []v1alpha1.Disk{{Category: "pd-balanced", Boot: true, SizeGiB: 100}},
		},
		Status: v1alpha1.GCENodeClassStatus{
			Images: []v1alpha1.Image{
				{
					SourceImage: "image-amd64",
					Requirements: []corev1.NodeSelectorRequirement{
						{Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{imagefamily.OSArchAMD64Requirement}},
					},
				},
				{
					SourceImage: "image-arm64",
					Requirements: []corev1.NodeSelectorRequirement{
						{Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{imagefamily.OSArchARM64Requirement}},
					},
				},
			},
		},
	}
}

func bulkTestCandidate(machineType, signature string, price float64, zones ...string) bulkCandidate {
	return bulkCandidate{machineType: machineType, signature: signature, price: price, zones: zones}
}

func TestGroupBulkCandidates_SharesRequestAcrossMatchingSignatures(t *testing.T) {
	t.Parallel()

	batches := groupBulkCandidates([]bulkCandidate{
		bulkTestCandidate("n2-highmem-8", "highmem-8", 0.2, "us-central1-a"),
		bulkTestCandidate("n2-standard-8", "standard-8", 0.1, "us-central1-a"),
		bulkTestCandidate("e2-standard-8", "standard-8", 0.1, "us-central1-c"),
		bulkTestCandidate("n2d-standard-8", "standard-8", 0.09, "us-central1-a", "us-central1-b"),
	})

	require.Len(t, batches, 2)
	require.Equal(t, []string{"n2d-standard-8", "n2-standard-8", "e2-standard-8"}, batches[0].machineTypes)
	require.Equal(t, [][]string{{"n2d-standard-8"}, {"n2-standard-8", "e2-standard-8"}}, batches[0].tiers)
	require.Equal(t, []string{"us-central1-a", "us-central1-b", "us-central1-c"}, batches[0].zones)
	require.Equal(t, []string{"n2-highmem-8"}, batches[1].machineTypes)

	policy := batches[0].flexibilityPolicy()
	require.Equal(t, compute.InstanceFlexibilityPolicyInstanceSelection{MachineTypes: []string{"n2d-standard-8"}, Rank: 0}, policy.InstanceSelections["rank-0"])
	require.Equal(t, compute.InstanceFlexibilityPolicyInstanceSelection{MachineTypes: []string{"n2-standard-8", "e2-standard-8"}, Rank: 1}, policy.InstanceSelections["rank-1"])
}

func TestGroupBulkCandidates_MergesZonesOfOneMachineType(t *testing.T) {
	t.Parallel()

	batches := groupBulkCandidates([]bulkCandidate{
		bulkTestCandidate("g2-standard-8", "g2", 1, "us-central1-a"),
		bulkTestCandidate("g2-standard-8", "g2", 1.1, "us-central1-b"),
	})

	require.Len(t, batches, 1)
	require.Equal(t, []string{"g2-standard-8"}, batches[0].machineTypes)
	require.Equal(t, []string{"us-central1-a", "us-central1-b"}, batches[0].zones)
}

func TestGroupBulkCandidates_SplitsAtGCELimits(t *testing.T) {
	t.Parallel()

	var candidates []bulkCandidate
	for i := range maxInstanceSelections + 5 {
		candidates = append(candidates, bulkTestCandidate(fmt.Sprintf("type-%d", i), "same", float64(i), "us-central1-a"))
	}

	batches := groupBulkCandidates(candidates)

	require.Len(t, batches, 2)
	require.Len(t, batches[0].machineTypes, maxInstanceTypes)
	require.Len(t, batches[0].tiers, maxInstanceSelections)
	require.Equal(t, "type-0", batches[0].machineTypes[0])
	require.Equal(t, []string{"type-20", "type-21", "type-22", "type-23", "type-24"}, batches[1].machineTypes)
}

func TestBulkSignature_KeepsFamiliesApartForFamilySpecificSettings(t *testing.T) {
	t.Parallel()

	n2 := bulkTestInstanceType("n2-standard-8", "amd64", 1, false)
	n2.Requirements.Add(scheduling.NewRequirement(v1alpha1.LabelInstanceFamily, corev1.NodeSelectorOpIn, "n2"))
	n2d := bulkTestInstanceType("n2d-standard-8", "amd64", 1, false)
	n2d.Requirements.Add(scheduling.NewRequirement(v1alpha1.LabelInstanceFamily, corev1.NodeSelectorOpIn, "n2d"))

	plain := &compute.InstanceProperties{Tags: &compute.Tags{Items: []string{"node"}}}
	plainN2, err := bulkSignature(plain, n2)
	require.NoError(t, err)
	plainN2D, err := bulkSignature(plain, n2d)
	require.NoError(t, err)
	require.Equal(t, plainN2, plainN2D)

	for name, properties := range map[string]*compute.InstanceProperties{
		"min CPU platform":          {MinCpuPlatform: "Intel Ice Lake"},
		"advanced machine features": {AdvancedMachineFeatures: &compute.AdvancedMachineFeatures{EnableNestedVirtualization: true}},
		"confidential VM":           {ConfidentialInstanceConfig: &compute.ConfidentialInstanceConfig{EnableConfidentialCompute: true}},
	} {
		forN2, err := bulkSignature(properties, n2)
		require.NoError(t, err)
		forN2D, err := bulkSignature(properties, n2d)
		require.NoError(t, err)
		require.NotEqual(t, forN2, forN2D, name)
	}
}

func TestSupportsNodeClassDisks(t *testing.T) {
	t.Parallel()

	nodeClass := bulkTestNodeClass()
	require.True(t, supportsNodeClassDisks(bulkTestInstanceType("n2-standard-8", "amd64", 1, false), nodeClass))
	require.False(t, supportsNodeClassDisks(bulkTestInstanceType("n4-standard-8", "amd64", 1, false), nodeClass))
	require.True(t, supportsNodeClassDisks(bulkTestInstanceType("n4-standard-8", "amd64", 1, false), &v1alpha1.GCENodeClass{}))
}

func TestBulkZones_SkipsUnavailableAndIncompatibleOfferings(t *testing.T) {
	t.Parallel()

	uo := unavailableofferings.NewUnavailableOfferings()
	uo.MarkUnavailable(context.Background(), "ICE", "n2-standard-16", "us-central1-a", karpv1.CapacityTypeSpot)
	p := &DefaultProvider{
		gkeProvider:          &fakeGKEProvider{zones: []string{"us-central1-a", "us-central1-b", "us-central1-c"}},
		unavailableOfferings: uo,
	}
	instanceType := bulkTestInstanceType("n2-standard-16", "amd64", 1, false)
	instanceType.Offerings = append(instanceType.Offerings, &cloudprovider.Offering{
		Available: true,
		Requirements: scheduling.NewRequirements(
			scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "us-central1-b"),
		),
	})

	zones, err := p.bulkZones(context.Background(), &karpv1.NodeClaim{}, []*cloudprovider.InstanceType{instanceType}, karpv1.CapacityTypeSpot)
	require.NoError(t, err)
	require.Equal(t, []string{"us-central1-b"}, zones)
}

func TestCheapestPriceInZones(t *testing.T) {
	t.Parallel()

	instanceType := bulkTestInstanceType("n2-standard-16", "amd64", 1, false)
	instanceType.Offerings = append(instanceType.Offerings, &cloudprovider.Offering{
		Available: true,
		Price:     0.5,
		Requirements: scheduling.NewRequirements(
			scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "us-central1-b"),
		),
	})

	reqs := scheduling.NewRequirements()
	require.Equal(t, 1.0, cheapestPriceInZones(instanceType, reqs, karpv1.CapacityTypeSpot, []string{"us-central1-a"}))
	require.Equal(t, 0.5, cheapestPriceInZones(instanceType, reqs, karpv1.CapacityTypeSpot, []string{"us-central1-a", "us-central1-b"}))
	require.Equal(t, math.MaxFloat64, cheapestPriceInZones(instanceType, reqs, karpv1.CapacityTypeSpot, []string{"us-central1-c"}))
}

func TestBulkCreatedInstance_PreservesRequestedImage(t *testing.T) {
	t.Parallel()

	created := &compute.Instance{
		Name:        "karpenter-node",
		MachineType: "zones/us-central1-b/machineTypes/n2-standard-4",
		Zone:        "zones/us-central1-b",
		Disks:       []*compute.AttachedDisk{{Boot: true}},
	}

	instance := bulkCreatedInstance(created, 4567, "test-project", "projects/images/cos", karpv1.CapacityTypeSpot)
	require.Equal(t, "projects/images/cos", instance.ImageID)
	require.Equal(t, uint64(4567), instance.NumericID, "a bulk launch must record its incarnation so Create does not fall back to adoption")
	require.Equal(t, "n2-standard-4", instance.Type)
	require.Equal(t, "us-central1-b", instance.Location)
}

func TestInstancePropertiesFromInstance(t *testing.T) {
	t.Parallel()

	inst := &compute.Instance{
		Name:        "karpenter-node",
		MachineType: "zones/us-central1-a/machineTypes/n2-standard-16",
		Labels:      map[string]string{"goog-gke-node": ""},
		Scheduling:  &compute.Scheduling{ProvisioningModel: "SPOT", Preemptible: true},
		Disks: []*compute.AttachedDisk{
			{
				Boot: true,
				InitializeParams: &compute.AttachedDiskInitializeParams{
					DiskType:    "projects/test-project/zones/us-central1-a/diskTypes/pd-balanced",
					SourceImage: "image-amd64",
				},
			},
		},
		NetworkInterfaces: []*compute.NetworkInterface{{Network: "default"}},
		Tags:              &compute.Tags{Items: []string{"gke-node"}},
	}

	props := instancePropertiesFromInstance(inst)

	// MachineType must be dropped — the flexibility policy supplies it, and a
	// zone-pinned value would conflict with GCE's zone choice.
	require.Empty(t, props.MachineType)

	// Disk type must be zone-agnostic so GCE resolves it in whichever zone it picks.
	require.Equal(t, "pd-balanced", props.Disks[0].InitializeParams.DiskType)
	require.Equal(t, "image-amd64", props.Disks[0].InitializeParams.SourceImage)

	// Everything else carries over.
	require.Equal(t, "SPOT", props.Scheduling.ProvisioningModel)
	require.True(t, props.Scheduling.Preemptible)
	require.Equal(t, map[string]string{"goog-gke-node": ""}, props.Labels)
	require.Equal(t, []string{"gke-node"}, props.Tags.Items)
	require.Len(t, props.NetworkInterfaces, 1)
}

// TestBuildBulkInsertResource_WireFormat pins the JSON actually sent to GCE.
// count/minCount/rank carry `,string` struct tags, and machineType must be
// absent so the flexibility policy governs machine type selection.
func TestBuildBulkInsertResource_WireFormat(t *testing.T) {
	t.Parallel()

	policy := groupBulkCandidates([]bulkCandidate{
		bulkTestCandidate("n2-standard-16", "same", 1.0, "us-central1-a"),
		bulkTestCandidate("n2-highcpu-16", "same", 2.0, "us-central1-a"),
	})[0].flexibilityPolicy()

	props := instancePropertiesFromInstance(&compute.Instance{
		MachineType: "zones/us-central1-a/machineTypes/n2-standard-16",
		Scheduling:  &compute.Scheduling{ProvisioningModel: "SPOT"},
		Disks: []*compute.AttachedDisk{{
			Boot: true,
			InitializeParams: &compute.AttachedDiskInitializeParams{
				DiskType: "projects/test-project/zones/us-central1-a/diskTypes/pd-balanced",
			},
		}},
	})

	resource := buildBulkInsertResource("karpenter-node-1", props, policy,
		bulkLocationPolicy([]string{"us-central1-a", "us-central1-b"}, []string{"us-central1-a", "us-central1-b", "us-central1-c"}))

	raw, err := resource.MarshalJSON()
	require.NoError(t, err)
	decoded := map[string]any{}
	require.NoError(t, json.Unmarshal(raw, &decoded))

	// count/minCount serialize as strings via the `,string` tag.
	require.Equal(t, "1", decoded["count"])
	require.Equal(t, "1", decoded["minCount"])

	// The instance name is the perInstanceProperties key, and namePattern must
	// not be set alongside it.
	perInstance := decoded["perInstanceProperties"].(map[string]any)
	require.Contains(t, perInstance, "karpenter-node-1")
	require.NotContains(t, decoded, "namePattern")

	// machineType must be absent — GCE picks it from the flexibility policy.
	instanceProps := decoded["instanceProperties"].(map[string]any)
	require.NotContains(t, instanceProps, "machineType")
	// Disk type is zone-agnostic.
	disk := instanceProps["disks"].([]any)[0].(map[string]any)
	require.Equal(t, "pd-balanced", disk["initializeParams"].(map[string]any)["diskType"])

	selections := decoded["instanceFlexibilityPolicy"].(map[string]any)["instanceSelections"].(map[string]any)
	require.Len(t, selections, 2)
	// rank 0 is omitted by omitempty (server defaults to 0); rank 1 serializes as "1".
	rank0 := selections["rank-0"].(map[string]any)
	require.NotContains(t, rank0, "rank")
	require.Equal(t, []any{"n2-standard-16"}, rank0["machineTypes"])
	rank1 := selections["rank-1"].(map[string]any)
	require.Equal(t, "1", rank1["rank"])
	require.Equal(t, []any{"n2-highcpu-16"}, rank1["machineTypes"])

	locations := decoded["locationPolicy"].(map[string]any)["locations"].(map[string]any)
	require.Equal(t, "ALLOW", locations["zones/us-central1-a"].(map[string]any)["preference"])
	require.Equal(t, "ALLOW", locations["zones/us-central1-b"].(map[string]any)["preference"])
	require.Equal(t, "DENY", locations["zones/us-central1-c"].(map[string]any)["preference"])
}

func TestBulkLocationPolicy(t *testing.T) {
	t.Parallel()

	// Zones absent from the map are allowed by GCE, so ineligible region zones
	// must be explicitly denied or a topology requirement could be violated.
	policy := bulkLocationPolicy(
		[]string{"us-central1-a", "us-central1-b"},
		[]string{"us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"},
	)
	require.Len(t, policy.Locations, 4)
	require.Equal(t, "ALLOW", policy.Locations["zones/us-central1-a"].Preference)
	require.Equal(t, "ALLOW", policy.Locations["zones/us-central1-b"].Preference)
	require.Equal(t, "DENY", policy.Locations["zones/us-central1-c"].Preference)
	require.Equal(t, "DENY", policy.Locations["zones/us-central1-f"].Preference)
}

func TestBulkLocationPolicy_AllowsEligibleZoneMissingFromRegionListing(t *testing.T) {
	t.Parallel()

	policy := bulkLocationPolicy([]string{"us-central1-a"}, []string{"us-central1-b"})
	require.Equal(t, "ALLOW", policy.Locations["zones/us-central1-a"].Preference)
	require.Equal(t, "DENY", policy.Locations["zones/us-central1-b"].Preference)
}

func bulkSpotInstanceType(name, family string, price float64, kubeReservedMemory string, zones ...string) *cloudprovider.InstanceType {
	instanceType := makeNonGPUIT()
	instanceType.Name = name
	instanceType.Requirements.Add(
		scheduling.NewRequirement(v1alpha1.LabelInstanceFamily, corev1.NodeSelectorOpIn, family),
		scheduling.NewRequirement(v1alpha1.LabelInstanceLocalSsdCount, corev1.NodeSelectorOpIn, "0"),
	)
	instanceType.Overhead.KubeReserved = corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(kubeReservedMemory)}
	instanceType.Offerings = nil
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

// TestCreate_BulkInsertOffersSameShapeMachineTypesAcrossFamiliesAndZones checks
// that one bulk request carries every machine type whose rendered properties
// match, in every zone that offers one of them. Families with the same disk
// support share a request; n2d, which also supports Hyperdisk Throughput,
// gets its own, tried first because it is cheapest.
func TestCreate_BulkInsertOffersSameShapeMachineTypesAcrossFamiliesAndZones(t *testing.T) {
	t.Parallel()

	request, instance := createViaFakeBulkInsert(t, spotOrOnDemandNodeClaim())

	require.Equal(t, "e2-standard-8", instance.Type)
	require.Equal(t, "us-central1-b", instance.Location)
	require.Equal(t, []string{"c2d-standard-8"}, request.InstanceFlexibilityPolicy.InstanceSelections["rank-0"].MachineTypes)
	require.ElementsMatch(t, []string{"n1-standard-8", "e2-standard-8"}, request.InstanceFlexibilityPolicy.InstanceSelections["rank-1"].MachineTypes)
	require.Len(t, request.InstanceFlexibilityPolicy.InstanceSelections, 2)
	require.Equal(t, map[string]compute.LocationPolicyLocation{
		"zones/us-central1-a": {Preference: "ALLOW"},
		"zones/us-central1-b": {Preference: "ALLOW"},
		"zones/us-central1-c": {Preference: "DENY"},
	}, request.LocationPolicy.Locations)

	values := map[string]string{}
	for _, item := range request.InstanceProperties.Metadata.Items {
		values[item.Key] = lo.FromPtr(item.Value)
	}
	require.Contains(t, values["kube-env"], "\nZONE: us-central1\n")
	require.NotContains(t, values["kube-env"], v1alpha1.LabelGKEMachineFamily)
	require.NotContains(t, values["kube-labels"], v1alpha1.LabelGKEMachineFamily)
	require.Contains(t, values["kube-labels"], "disk-type.gke.io/pd-balanced=true")
}

// TestCreate_BulkInsertKeepsNodeClaimZoneRequirement covers a pod bound to a
// zonal volume: core adds the volume's zone to the NodeClaim requirements, and
// the request must not allow any other zone.
func TestCreate_BulkInsertKeepsNodeClaimZoneRequirement(t *testing.T) {
	t.Parallel()

	nodeClaim := spotOrOnDemandNodeClaim()
	nodeClaim.Spec.Requirements = append(nodeClaim.Spec.Requirements, karpv1.NodeSelectorRequirementWithMinValues{
		Key:      corev1.LabelTopologyZone,
		Operator: corev1.NodeSelectorOpIn,
		Values:   []string{"us-central1-a"},
	})

	request, _ := createViaFakeBulkInsert(t, nodeClaim)

	require.Equal(t, map[string]compute.LocationPolicyLocation{
		"zones/us-central1-a": {Preference: "ALLOW"},
		"zones/us-central1-b": {Preference: "DENY"},
		"zones/us-central1-c": {Preference: "DENY"},
	}, request.LocationPolicy.Locations)
	require.Equal(t, []string{"c2d-standard-8"}, request.InstanceFlexibilityPolicy.InstanceSelections["rank-0"].MachineTypes)
	require.Equal(t, []string{"n1-standard-8"}, request.InstanceFlexibilityPolicy.InstanceSelections["rank-1"].MachineTypes)
}

// createViaFakeBulkInsert launches nodeClaim against a fake GCE API that
// rejects the n2d request for capacity, then reports an e2-standard-8 in
// us-central1-b as the VM the next request created. It returns that request.
func createViaFakeBulkInsert(t *testing.T, nodeClaim *karpv1.NodeClaim) (compute.BulkInsertInstanceResource, *Instance) {
	t.Helper()

	var mu sync.Mutex
	var requests []compute.BulkInsertInstanceResource
	p := newFakeComputeProvider(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/regions/us-central1/instances/bulkInsert"):
			var resource compute.BulkInsertInstanceResource
			if err := json.NewDecoder(r.Body).Decode(&resource); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			requests = append(requests, resource)
			mu.Unlock()
			if lo.ContainsBy(lo.Values(resource.InstanceFlexibilityPolicy.InstanceSelections), func(selection compute.InstanceFlexibilityPolicyInstanceSelection) bool {
				return lo.Contains(selection.MachineTypes, "n2d-standard-8")
			}) {
				w.WriteHeader(http.StatusBadRequest)
				writeJSON(w, map[string]any{"error": map[string]any{"errors": []map[string]string{{"reason": "ZONE_RESOURCE_POOL_EXHAUSTED"}}}})
				return
			}
			writeJSON(w, map[string]any{"name": "op-bulk", "status": "DONE"})
		case strings.HasSuffix(r.URL.Path, "/regions/us-central1/operations/op-bulk"):
			writeJSON(w, map[string]any{"name": "op-bulk", "status": "DONE"})
		case strings.HasSuffix(r.URL.Path, "/regions/us-central1"):
			writeJSON(w, map[string]any{"zones": []string{"zones/us-central1-a", "zones/us-central1-b", "zones/us-central1-c"}})
		case strings.HasSuffix(r.URL.Path, "/aggregated/instances"):
			mu.Lock()
			launched := len(requests) > 1
			mu.Unlock()
			if !launched {
				writeJSON(w, map[string]any{})
				return
			}
			writeJSON(w, map[string]any{"items": map[string]any{"zones/us-central1-b": map[string]any{"instances": []map[string]any{{
				"name":        "karpenter-flexible",
				"id":          "2002",
				"machineType": "zones/us-central1-b/machineTypes/e2-standard-8",
				"zone":        "zones/us-central1-b",
				"labels":      map[string]string{"karpenter-sh-nodeclaim-uid": "uid-1"},
			}}}}})
		default:
			http.NotFound(w, r)
		}
	}))
	useFakeCreateDependencies(p, "us-central1-a", "us-central1-b", "us-central1-c")
	p.bulkFlexibleInsert = true

	nodeClaim.Name = "flexible"
	nodeClaim.UID = "uid-1"
	instance, err := p.Create(context.Background(), imagesReadyNodeClass(), nodeClaim, []*cloudprovider.InstanceType{
		bulkSpotInstanceType("n2-standard-16", "n2", 0.2, "2Gi", "us-central1-a"),
		bulkSpotInstanceType("n1-standard-8", "n1", 0.1, "1Gi", "us-central1-a"),
		bulkSpotInstanceType("c2d-standard-8", "c2d", 0.09, "1Gi", "us-central1-a"),
		bulkSpotInstanceType("e2-standard-8", "e2", 0.1, "1Gi", "us-central1-b"),
		bulkSpotInstanceType("n2d-standard-8", "n2d", 0.08, "1Gi", "us-central1-a"),
	})
	require.NoError(t, err)
	require.Len(t, requests, 2)
	require.Equal(t, []string{"n2d-standard-8"}, requests[0].InstanceFlexibilityPolicy.InstanceSelections["rank-0"].MachineTypes,
		"n2d also supports Hyperdisk Throughput, so its disk-type labels differ and it cannot share the request")
	return requests[1], instance
}
