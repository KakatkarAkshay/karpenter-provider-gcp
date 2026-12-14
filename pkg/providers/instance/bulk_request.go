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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/google/uuid"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/compute/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/metadata"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/disktype"
)

const (
	// maxBulkCandidates caps the instance types offered across all bulk requests
	// of one launch, as the AWS provider does for CreateFleet.
	maxBulkCandidates = 60
	// maxInstanceSelections is the GCE limit on instanceSelections in one
	// InstanceFlexibilityPolicy.
	maxInstanceSelections = 20
	// spotRankBand is the relative price range that shares one Spot rank, so
	// GCE chooses within it by preemption likelihood.
	spotRankBand          = 0.05
	bulkRenderConcurrency = 8
	// bulkBootDiskDeviceName is the device name GCE gives a boot disk without
	// one. Per-selection disks are matched by device name.
	bulkBootDiskDeviceName = "persistent-disk-0"
)

// machineMetadataKeys hold every machine- and zone-specific metadata value. A
// bulk request omits them; they are set once GCE has chosen the machine type
// and zone.
var machineMetadataKeys = sets.New(metadata.KubeEnvKey, metadata.KubeletConfigKey, metadata.KubeLabelsKey)

// bulkCandidate is one instance type rendered for bulk requests. zones and
// price are refreshed before every request from the offerings that are still
// available.
type bulkCandidate struct {
	instanceType *cloudprovider.InstanceType
	machineType  *computepb.MachineType
	ssdCount     int
	image        launchImage
	properties   *compute.InstanceProperties
	requestKey   string
	diskKey      string
	zones        []string
	price        float64
}

func (c *bulkCandidate) name() string {
	return c.instanceType.Name
}

func (p *DefaultProvider) renderBulkCandidates(ctx context.Context, launch *bulkLaunch, instanceTypes []*cloudprovider.InstanceType) []*bulkCandidate {
	rendered := make([]*bulkCandidate, len(instanceTypes))
	var group errgroup.Group
	group.SetLimit(bulkRenderConcurrency)
	for i, instanceType := range instanceTypes {
		group.Go(func() error {
			candidate, err := p.renderBulkCandidate(ctx, launch, instanceType)
			if err != nil {
				log.FromContext(ctx).V(1).Info("skipping bulk insert candidate", "instanceType", instanceType.Name, "error", err)
				return nil
			}
			rendered[i] = candidate
			return nil
		})
	}
	_ = group.Wait()
	return lo.Compact(rendered)
}

// renderBulkCandidate renders the instance type with the per-type code in the
// first zone that offers it. Only the machine-specific metadata, which is set
// after placement, depends on the zone.
func (p *DefaultProvider) renderBulkCandidate(ctx context.Context, launch *bulkLaunch, instanceType *cloudprovider.InstanceType) (*bulkCandidate, error) {
	zones := p.offeredBulkZones(launch, instanceType)
	if len(zones) == 0 {
		return nil, fmt.Errorf("no available %s offering in the eligible zones", launch.capacityType)
	}
	if !supportsNodeClassDisks(instanceType, launch.nodeClass) {
		return nil, fmt.Errorf("cannot use a disk category the node class sets")
	}
	ssdCount, err := resolveCreateSSDCount(instanceType)
	if err != nil {
		return nil, err
	}
	image, err := p.resolveLaunchImage(ctx, launch.nodeClass, instanceType)
	if err != nil {
		return nil, err
	}
	candidate := &bulkCandidate{
		instanceType: instanceType,
		machineType:  p.instanceTypeProvider.GetMachineType(instanceType.Name),
		ssdCount:     ssdCount,
		image:        image,
	}
	built, err := p.renderCandidateInstance(ctx, launch, candidate, zones[0], launch.podRange)
	if err != nil {
		return nil, err
	}
	candidate.properties = bulkInstanceProperties(built)
	if candidate.requestKey, candidate.diskKey, err = bulkRequestKeys(candidate.properties, instanceType); err != nil {
		return nil, err
	}
	return candidate, nil
}

func (p *DefaultProvider) renderCandidateInstance(ctx context.Context, launch *bulkLaunch, candidate *bulkCandidate, zone, podRange string) (*compute.Instance, error) {
	return p.buildInstance(ctx, launch.nodeClaim, launch.nodeClass, candidate.instanceType, launch.sourceMetadata, launch.clusterConfig,
		zone, launch.instanceName, launch.capacityType, candidate.machineType, candidate.ssdCount, podRange, candidate.image)
}

// offeredBulkZones returns the eligible zones in which the instance type has an
// available offering that is not marked unavailable.
func (p *DefaultProvider) offeredBulkZones(launch *bulkLaunch, instanceType *cloudprovider.InstanceType) []string {
	return lo.Filter(filterZonesByOfferings(launch.zones, launch.requirements, instanceType, launch.capacityType), func(zone string, _ int) bool {
		return !p.unavailableOfferings.IsUnavailable(instanceType.Name, zone, launch.capacityType)
	})
}

// liveBulkCandidates refreshes the zones and prices of the candidates that can
// still be offered, cheapest first.
func (p *DefaultProvider) liveBulkCandidates(launch *bulkLaunch, candidates []*bulkCandidate) []*bulkCandidate {
	var live []*bulkCandidate
	for _, candidate := range candidates {
		if launch.dropped.Has(candidate.name()) || p.bulkTypeRejected(launch.nodeClass, candidate.name()) {
			continue
		}
		candidate.zones = p.offeredBulkZones(launch, candidate.instanceType)
		if len(candidate.zones) == 0 {
			continue
		}
		candidate.price = cheapestPriceInZones(candidate.instanceType, launch.requirements, launch.capacityType, candidate.zones)
		live = append(live, candidate)
	}
	sort.SliceStable(live, func(i, j int) bool {
		return live[i].price < live[j].price
	})
	return live
}

// bulkInstanceProperties maps a rendered instance onto the shape bulkInsert
// takes: no machine type, no machine-specific metadata, bare disk type names
// and an explicit boot disk device name.
func bulkInstanceProperties(inst *compute.Instance) *compute.InstanceProperties {
	props := &compute.InstanceProperties{
		AdvancedMachineFeatures:    inst.AdvancedMachineFeatures,
		CanIpForward:               inst.CanIpForward,
		ConfidentialInstanceConfig: inst.ConfidentialInstanceConfig,
		Disks:                      bulkDisks(inst.Disks),
		GuestAccelerators:          inst.GuestAccelerators,
		Labels:                     inst.Labels,
		Metadata:                   sharedMetadata(inst.Metadata),
		MinCpuPlatform:             inst.MinCpuPlatform,
		NetworkInterfaces:          inst.NetworkInterfaces,
		ReservationAffinity:        inst.ReservationAffinity,
		Scheduling:                 inst.Scheduling,
		ServiceAccounts:            inst.ServiceAccounts,
		ShieldedInstanceConfig:     inst.ShieldedInstanceConfig,
		Tags:                       inst.Tags,
	}
	if inst.Params != nil {
		props.ResourceManagerTags = inst.Params.ResourceManagerTags
	}
	return props
}

func bulkDisks(disks []*compute.AttachedDisk) []*compute.AttachedDisk {
	return lo.Map(disks, func(disk *compute.AttachedDisk, _ int) *compute.AttachedDisk {
		rendered := *disk
		if disk.InitializeParams != nil {
			params := *disk.InitializeParams
			params.DiskType = lastPathSegment(params.DiskType)
			rendered.InitializeParams = &params
		}
		if rendered.Boot && rendered.DeviceName == "" {
			rendered.DeviceName = bulkBootDiskDeviceName
		}
		return &rendered
	})
}

func sharedMetadata(md *compute.Metadata) *compute.Metadata {
	if md == nil {
		return nil
	}
	return &compute.Metadata{Items: lo.Filter(md.Items, func(item *compute.MetadataItems, _ int) bool {
		return item != nil && !machineMetadataKeys.Has(item.Key)
	})}
}

func machineMetadataItems(md *compute.Metadata) []*compute.MetadataItems {
	if md == nil {
		return nil
	}
	return lo.Filter(md.Items, func(item *compute.MetadataItems, _ int) bool {
		return item != nil && machineMetadataKeys.Has(item.Key)
	})
}

// bulkRequestKeys returns the key of the request a candidate can join and the
// key of its disk list. Candidates whose disks differ share a request only when
// every disk has a device name, which per-selection disks are matched by.
// Minimum CPU platform, advanced machine features and Confidential VM support
// differ by machine family, so a node class that sets them keeps families
// apart.
func bulkRequestKeys(props *compute.InstanceProperties, instanceType *cloudprovider.InstanceType) (string, string, error) {
	shared := *props
	shared.Disks = nil
	body, err := json.Marshal(&shared)
	if err != nil {
		return "", "", err
	}
	disks, err := json.Marshal(props.Disks)
	if err != nil {
		return "", "", err
	}
	key := string(body)
	if props.MinCpuPlatform != "" || props.AdvancedMachineFeatures != nil || props.ConfidentialInstanceConfig != nil {
		key = instanceFamily(instanceType) + "|" + key
	}
	if !lo.EveryBy(props.Disks, func(disk *compute.AttachedDisk) bool { return disk.DeviceName != "" }) {
		key += "|" + string(disks)
	}
	return key, string(disks), nil
}

// bulkSelection is one instance selection: the machine types of one rank that
// share a disk list.
type bulkSelection struct {
	diskKey      string
	disks        []*compute.AttachedDisk
	machineTypes []string
}

type bulkRank struct {
	// price is the price of the cheapest member, which starts a Spot band.
	price      float64
	selections []*bulkSelection
}

// bulkRequest is one bulkInsert request: consecutive candidates in price order
// that share a request key, within GCE's limits.
type bulkRequest struct {
	capacityType string
	properties   *compute.InstanceProperties
	ranks        []*bulkRank
	members      []*bulkCandidate
	// memberZones holds the zones each member was offered in by this request.
	memberZones map[string][]string
	zones       []string
}

func groupBulkRequests(candidates []*bulkCandidate, capacityType string) []*bulkRequest {
	var requests []*bulkRequest
	open := map[string]*bulkRequest{}
	for _, candidate := range candidates {
		request, ok := open[candidate.requestKey]
		if !ok || !request.accepts(candidate) {
			request = &bulkRequest{capacityType: capacityType, properties: candidate.properties, memberZones: map[string][]string{}}
			open[candidate.requestKey] = request
			requests = append(requests, request)
		}
		request.add(candidate)
	}
	return requests
}

func (r *bulkRequest) joinsLastRank(candidate *bulkCandidate) bool {
	if len(r.ranks) == 0 {
		return false
	}
	last := r.ranks[len(r.ranks)-1]
	if r.capacityType == karpv1.CapacityTypeSpot {
		return candidate.price <= last.price*(1+spotRankBand)
	}
	return candidate.price == last.price
}

func (r *bulkRequest) accepts(candidate *bulkCandidate) bool {
	if len(r.members) >= maxInstanceTypes {
		return false
	}
	if r.joinsLastRank(candidate) && r.ranks[len(r.ranks)-1].selection(candidate.diskKey) != nil {
		return true
	}
	return r.selectionCount() < maxInstanceSelections
}

func (r *bulkRequest) add(candidate *bulkCandidate) {
	if !r.joinsLastRank(candidate) {
		r.ranks = append(r.ranks, &bulkRank{price: candidate.price})
	}
	rank := r.ranks[len(r.ranks)-1]
	selection := rank.selection(candidate.diskKey)
	if selection == nil {
		selection = &bulkSelection{diskKey: candidate.diskKey, disks: candidate.properties.Disks}
		rank.selections = append(rank.selections, selection)
	}
	selection.machineTypes = append(selection.machineTypes, candidate.name())
	r.members = append(r.members, candidate)
	r.memberZones[candidate.name()] = slices.Clone(candidate.zones)
	for _, zone := range candidate.zones {
		if !lo.Contains(r.zones, zone) {
			r.zones = append(r.zones, zone)
		}
	}
	sort.Strings(r.zones)
}

func (r *bulkRank) selection(diskKey string) *bulkSelection {
	selection, _ := lo.Find(r.selections, func(s *bulkSelection) bool { return s.diskKey == diskKey })
	return selection
}

func (r *bulkRequest) selectionCount() int {
	return lo.SumBy(r.ranks, func(rank *bulkRank) int { return len(rank.selections) })
}

func (r *bulkRequest) machineTypes() []string {
	return lo.Map(r.members, func(c *bulkCandidate, _ int) string { return c.name() })
}

func (r *bulkRequest) member(machineType string) *bulkCandidate {
	member, _ := lo.Find(r.members, func(c *bulkCandidate) bool { return c.name() == machineType })
	return member
}

// namedMember returns the member whose machine type text names.
func (r *bulkRequest) namedMember(text string) *bulkCandidate {
	member, _ := lo.Find(r.members, func(c *bulkCandidate) bool { return containsToken(text, c.name()) })
	return member
}

// resource renders the request. The disks of the cheapest member are the
// request's disks; a selection with a different disk list overrides them.
func (r *bulkRequest) resource(instanceName string, regionZones []string) *compute.BulkInsertInstanceResource {
	baseDisks := r.members[0].diskKey
	selections := map[string]compute.InstanceFlexibilityPolicyInstanceSelection{}
	for rank, tier := range r.ranks {
		for i, selection := range tier.selections {
			name := fmt.Sprintf("rank-%d", rank)
			if len(tier.selections) > 1 {
				name = fmt.Sprintf("rank-%d-%d", rank, i)
			}
			entry := compute.InstanceFlexibilityPolicyInstanceSelection{MachineTypes: selection.machineTypes, Rank: int64(rank)}
			if selection.diskKey != baseDisks {
				entry.Disks = selection.disks
			}
			selections[name] = entry
		}
	}
	return buildBulkInsertResource(instanceName, r.properties,
		&compute.InstanceFlexibilityPolicy{InstanceSelections: selections}, bulkLocationPolicy(r.zones, regionZones))
}

// bulkRequestID lets GCE deduplicate a retry of the same request for the same
// NodeClaim.
func bulkRequestID(nodeClaimUID string, resource *compute.BulkInsertInstanceResource) (string, error) {
	body, err := json.Marshal(resource)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(nodeClaimUID+"/"+hex.EncodeToString(sum[:]))).String(), nil
}

// buildBulkInsertResource assembles the bulkInsert request for exactly one VM.
// count/minCount of 1 make it all-or-nothing, so a placement failure creates
// nothing.
func buildBulkInsertResource(
	instanceName string, props *compute.InstanceProperties,
	flexPolicy *compute.InstanceFlexibilityPolicy, locationPolicy *compute.LocationPolicy,
) *compute.BulkInsertInstanceResource {
	return &compute.BulkInsertInstanceResource{
		Count:                     1,
		MinCount:                  1,
		InstanceProperties:        props,
		InstanceFlexibilityPolicy: flexPolicy,
		LocationPolicy:            locationPolicy,
		// The name is the map key; the inner Name field is output-only, and
		// namePattern is mutually exclusive with perInstanceProperties.
		PerInstanceProperties: map[string]compute.BulkInsertInstanceResourcePerInstanceProperties{
			instanceName: {},
		},
	}
}

// bulkLocationPolicy lets GCE place the VM in any eligible zone by capacity.
// Ineligible zones are denied explicitly: a zone absent from the map is allowed
// by default, which would let GCE violate the topology requirement.
func bulkLocationPolicy(eligible, allRegionZones []string) *compute.LocationPolicy {
	allowed := sets.New(eligible...)
	locations := make(map[string]compute.LocationPolicyLocation, len(allRegionZones))
	for _, z := range allRegionZones {
		preference := "DENY"
		if allowed.Has(z) {
			preference = "ALLOW"
		}
		locations["zones/"+z] = compute.LocationPolicyLocation{Preference: preference}
	}
	for _, z := range eligible {
		if _, ok := locations["zones/"+z]; !ok {
			locations["zones/"+z] = compute.LocationPolicyLocation{Preference: "ALLOW"}
		}
	}
	return &compute.LocationPolicy{Locations: locations}
}

// containsToken reports whether text contains token delimited by characters
// that cannot continue a machine type or zone name.
func containsToken(text, token string) bool {
	for offset := 0; token != ""; {
		i := strings.Index(text[offset:], token)
		if i < 0 {
			return false
		}
		start, end := offset+i, offset+i+len(token)
		if !isNameChar(text, start-1) && !isNameChar(text, end) {
			return true
		}
		offset = start + 1
	}
	return false
}

func isNameChar(text string, i int) bool {
	if i < 0 || i >= len(text) {
		return false
	}
	c := text[i]
	return c == '-' || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}

func supportsNodeClassDisks(instanceType *cloudprovider.InstanceType, nodeClass *v1alpha1.GCENodeClass) bool {
	return lo.EveryBy(nodeClass.Spec.Disks, func(disk v1alpha1.Disk) bool {
		return disk.Category == "" || disktype.SupportsDiskType(instanceType.Name, string(disk.Category))
	})
}

func cheapestPriceInZones(instanceType *cloudprovider.InstanceType, reqs scheduling.Requirements, capacityType string, zones []string) float64 {
	reqs = scheduling.NewRequirements(reqs.Values()...)
	reqs[karpv1.CapacityTypeLabelKey] = scheduling.NewRequirement(karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, capacityType)
	reqs[corev1.LabelTopologyZone] = scheduling.NewRequirement(corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zones...)
	compatible := instanceType.Offerings.Available().Compatible(reqs)
	if len(compatible) == 0 {
		return math.MaxFloat64
	}
	return compatible.Cheapest().Price
}

// filterZonesByOfferings keeps the zones in which instanceType has an available
// offering compatible with reqs for capacityType.
func filterZonesByOfferings(zones []string, reqs scheduling.Requirements, instanceType *cloudprovider.InstanceType, capacityType string) []string {
	reqs = scheduling.NewRequirements(reqs.Values()...)
	reqs[karpv1.CapacityTypeLabelKey] = scheduling.NewRequirement(
		karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, capacityType,
	)
	offered := sets.New[string]()
	for _, offering := range instanceType.Offerings.Available() {
		if reqs.Compatible(offering.Requirements, scheduling.AllowUndefinedWellKnownLabels) != nil {
			continue
		}
		if zone := offering.Requirements.Get(corev1.LabelTopologyZone).Any(); zone != "" {
			offered.Insert(zone)
		}
	}
	return lo.Filter(zones, func(zone string, _ int) bool {
		return offered.Has(zone)
	})
}
