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
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	compute "google.golang.org/api/compute/v1"
	corev1 "k8s.io/api/core/v1"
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

func TestBulkCompatibilityKey(t *testing.T) {
	t.Parallel()

	nodeClass := bulkTestNodeClass()

	amdKey, ok := bulkCompatibilityKey(bulkTestInstanceType("n2-standard-16", "amd64", 1.0, false), nodeClass)
	require.True(t, ok)

	// Same arch/image/GPU-ness collapses to the same key, so these may share a
	// single bulk request body.
	sameKey, ok := bulkCompatibilityKey(bulkTestInstanceType("n2-highmem-16", "amd64", 2.0, false), nodeClass)
	require.True(t, ok)
	require.Equal(t, amdKey, sameKey)

	// Machine families with different bootstrap disk labels cannot share a body.
	differentMetadataKey, ok := bulkCompatibilityKey(bulkTestInstanceType("n2d-standard-16", "amd64", 2.0, false), nodeClass)
	require.True(t, ok)
	require.NotEqual(t, amdKey, differentMetadataKey)

	differentFamily := bulkTestInstanceType("n2-custom-16", "amd64", 2.0, false)
	differentFamily.Requirements.Add(scheduling.NewRequirement(v1alpha1.LabelInstanceFamily, corev1.NodeSelectorOpIn, "n2-custom"))
	differentFamilyKey, ok := bulkCompatibilityKey(differentFamily, nodeClass)
	require.True(t, ok)
	require.NotEqual(t, amdKey, differentFamilyKey)

	// A different architecture resolves a different boot image and must not be
	// bundled — otherwise an arm64 machine would boot the amd64 image.
	armKey, ok := bulkCompatibilityKey(bulkTestInstanceType("t2a-standard-16", "arm64", 1.0, false), nodeClass)
	require.True(t, ok)
	require.NotEqual(t, amdKey, armKey)

	// GPU types get different scheduling/metadata and must not be bundled.
	gpuKey, ok := bulkCompatibilityKey(bulkTestInstanceType("a2-highgpu-1g", "amd64", 5.0, true), nodeClass)
	require.True(t, ok)
	require.NotEqual(t, amdKey, gpuKey)

	// No matching image -> not eligible for the bulk path.
	empty := &v1alpha1.GCENodeClass{}
	_, ok = bulkCompatibilityKey(bulkTestInstanceType("n2-standard-16", "amd64", 1.0, false), empty)
	require.False(t, ok)

	_, ok = bulkCompatibilityKey(bulkTestInstanceType("n4d-highcpu-8", "amd64", 1.0, false), nodeClass)
	require.False(t, ok)
}

func TestFirstBulkCompatibleInstanceType_SkipsIncompatibleDiskType(t *testing.T) {
	t.Parallel()

	instanceTypes := []*cloudprovider.InstanceType{
		bulkTestInstanceType("n4d-highcpu-8", "amd64", 1.0, false),
		bulkTestInstanceType("n2-standard-16", "amd64", 2.0, false),
	}

	instanceType, _, ok := firstBulkCompatibleInstanceType(instanceTypes, bulkTestNodeClass())
	require.True(t, ok)
	require.Equal(t, "n2-standard-16", instanceType.Name)
}

func TestBuildInstanceFlexibilityPolicy_RanksByPriceTier(t *testing.T) {
	t.Parallel()

	nodeClass := bulkTestNodeClass()
	reqs := scheduling.NewRequirements()

	// Price-ordered, as Create() supplies them. Two types share a price and so
	// must land in the same rank tier.
	instanceTypes := []*cloudprovider.InstanceType{
		bulkTestInstanceType("n2-standard-16", "amd64", 1.0, false),
		bulkTestInstanceType("n2-standard-16", "amd64", 1.0, false),
		bulkTestInstanceType("n2-highmem-16", "amd64", 1.0, false),
		bulkTestInstanceType("n2-highmem-16", "amd64", 1.0, false),
		bulkTestInstanceType("n2-highcpu-16", "amd64", 2.0, false),
	}

	key, ok := bulkCompatibilityKey(instanceTypes[0], nodeClass)
	require.True(t, ok)

	policy, bundled := buildInstanceFlexibilityPolicy(instanceTypes, nodeClass, key, reqs)
	require.ElementsMatch(t, []string{"n2-standard-16", "n2-highmem-16", "n2-highcpu-16"}, bundled)
	require.Len(t, policy.InstanceSelections, 2)

	// Cheapest tier is rank 0 and capacity-optimizes across both equally priced types.
	rank0 := policy.InstanceSelections["rank-0"]
	require.EqualValues(t, 0, rank0.Rank)
	require.ElementsMatch(t, []string{"n2-standard-16", "n2-highmem-16"}, rank0.MachineTypes)

	// The pricier type is only used as a capacity fallback.
	rank1 := policy.InstanceSelections["rank-1"]
	require.EqualValues(t, 1, rank1.Rank)
	require.Equal(t, []string{"n2-highcpu-16"}, rank1.MachineTypes)
}

func TestBuildInstanceFlexibilityPolicy_ExcludesIncompatibleTypes(t *testing.T) {
	t.Parallel()

	nodeClass := bulkTestNodeClass()
	reqs := scheduling.NewRequirements()

	instanceTypes := []*cloudprovider.InstanceType{
		bulkTestInstanceType("n2-standard-16", "amd64", 1.0, false),
		bulkTestInstanceType("t2a-standard-16", "arm64", 1.0, false), // different image
		bulkTestInstanceType("a2-highgpu-1g", "amd64", 1.5, true),    // GPU
		bulkTestInstanceType("n2-highcpu-16", "amd64", 2.0, false),
	}

	key, ok := bulkCompatibilityKey(instanceTypes[0], nodeClass)
	require.True(t, ok)

	_, bundled := buildInstanceFlexibilityPolicy(instanceTypes, nodeClass, key, reqs)
	require.Equal(t, []string{"n2-standard-16", "n2-highcpu-16"}, bundled)
}

func TestBuildInstanceFlexibilityPolicy_CapsAtMaxInstanceTypes(t *testing.T) {
	t.Parallel()

	nodeClass := bulkTestNodeClass()
	reqs := scheduling.NewRequirements()

	instanceTypes := make([]*cloudprovider.InstanceType, 0, maxInstanceTypes+5)
	for i := range maxInstanceTypes + 5 {
		instanceTypes = append(instanceTypes, bulkTestInstanceType(fmt.Sprintf("n2-standard-%d", i), "amd64", 1.0, false))
	}

	key, ok := bulkCompatibilityKey(instanceTypes[0], nodeClass)
	require.True(t, ok)

	policy, bundled := buildInstanceFlexibilityPolicy(instanceTypes, nodeClass, key, reqs)
	require.Len(t, bundled, maxInstanceTypes)
	require.Len(t, policy.InstanceSelections, 1)
}

func TestBuildInstanceFlexibilityPolicy_CapsAtMaxInstanceSelections(t *testing.T) {
	t.Parallel()

	nodeClass := bulkTestNodeClass()
	instanceTypes := make([]*cloudprovider.InstanceType, 0, maxInstanceSelections+5)
	for i := range maxInstanceSelections + 5 {
		instanceTypes = append(instanceTypes, bulkTestInstanceType(fmt.Sprintf("n2-standard-%d", i), "amd64", float64(i+1), false))
	}

	key, ok := bulkCompatibilityKey(instanceTypes[0], nodeClass)
	require.True(t, ok)

	policy, bundled := buildInstanceFlexibilityPolicy(instanceTypes, nodeClass, key, scheduling.NewRequirements())
	require.Len(t, policy.InstanceSelections, maxInstanceSelections)
	require.Len(t, bundled, maxInstanceSelections)
}

func TestBuildBulkCandidateBatches_ExhaustsAllCandidates(t *testing.T) {
	t.Parallel()

	instanceTypes := make([]*cloudprovider.InstanceType, 0, maxInstanceSelections*2+5)
	for i := range maxInstanceSelections*2 + 5 {
		instanceTypes = append(instanceTypes, bulkTestInstanceType(fmt.Sprintf("n2-standard-%d", i), "amd64", float64(i+1), false))
	}
	batches := buildBulkCandidateBatches(instanceTypes, bulkTestNodeClass(), scheduling.NewRequirements())

	require.Len(t, batches, 3)
	require.Len(t, batches[0].instanceTypes, maxInstanceSelections)
	require.Len(t, batches[1].instanceTypes, maxInstanceSelections)
	require.Len(t, batches[2].instanceTypes, 5)
	var names []string
	for _, batch := range batches {
		names = append(names, lo.Map(batch.instanceTypes, func(instanceType *cloudprovider.InstanceType, _ int) string {
			return instanceType.Name
		})...)
	}
	require.Len(t, names, len(instanceTypes))
	require.Equal(t, instanceTypes[0].Name, names[0])
	require.Equal(t, instanceTypes[len(instanceTypes)-1].Name, names[len(names)-1])
}

func TestBuildBulkCandidateBatches_PreservesOrderAcrossCompatibilityGroups(t *testing.T) {
	t.Parallel()

	instanceTypes := []*cloudprovider.InstanceType{
		bulkTestInstanceType("n2-standard-16", "amd64", 1, false),
		bulkTestInstanceType("n2d-standard-16", "amd64", 2, false),
		bulkTestInstanceType("n2-highcpu-16", "amd64", 3, false),
	}
	batches := buildBulkCandidateBatches(instanceTypes, bulkTestNodeClass(), scheduling.NewRequirements())

	require.Len(t, batches, 3)
	require.Equal(t, "n2-standard-16", batches[0].instanceTypes[0].Name)
	require.Equal(t, "n2d-standard-16", batches[1].instanceTypes[0].Name)
	require.Equal(t, "n2-highcpu-16", batches[2].instanceTypes[0].Name)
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

func TestOfferingPriceInZone(t *testing.T) {
	t.Parallel()

	instanceType := bulkTestInstanceType("n2-standard-16", "amd64", 1, false)
	instanceType.Offerings = append(instanceType.Offerings, &cloudprovider.Offering{
		Available: true,
		Price:     2,
		Requirements: scheduling.NewRequirements(
			scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, "us-central1-b"),
		),
	})

	require.Equal(t, 1.0, offeringPriceInZone(instanceType, scheduling.NewRequirements(), "us-central1-a"))
	require.Equal(t, 2.0, offeringPriceInZone(instanceType, scheduling.NewRequirements(), "us-central1-b"))
	require.Equal(t, math.MaxFloat64, offeringPriceInZone(instanceType, scheduling.NewRequirements(), "us-central1-c"))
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

	nodeClass := bulkTestNodeClass()
	instanceTypes := []*cloudprovider.InstanceType{
		bulkTestInstanceType("n2-standard-16", "amd64", 1.0, false),
		bulkTestInstanceType("n2-highcpu-16", "amd64", 2.0, false),
	}
	key, ok := bulkCompatibilityKey(instanceTypes[0], nodeClass)
	require.True(t, ok)
	policy, _ := buildInstanceFlexibilityPolicy(instanceTypes, nodeClass, key, scheduling.NewRequirements())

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
