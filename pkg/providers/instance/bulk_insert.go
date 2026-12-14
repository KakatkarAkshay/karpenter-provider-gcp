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
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/samber/lo"
	compute "google.golang.org/api/compute/v1"
	"google.golang.org/api/container/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/disktype"
)

// tryCreateViaBulkFlexibleInsert launches a node via regional bulkInsert with
// count=1. Each request offers GCE every candidate machine type that renders
// the same instance properties, ranked by price, in every eligible zone that
// offers one of them, and GCE places the VM by capacity. handled=false means
// the caller must fall back to the per-instance-type loop; when handled is
// true, err is the final outcome.
func (p *DefaultProvider) tryCreateViaBulkFlexibleInsert(
	ctx context.Context, nodeClass *v1alpha1.GCENodeClass, nodeClaim *karpv1.NodeClaim,
	instanceTypes []*cloudprovider.InstanceType, capacityType string, freeIPs map[string]int64,
) (instance *Instance, handled bool, err error) {
	zones, err := p.bulkZones(ctx, nodeClaim, instanceTypes, capacityType)
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot resolve zones for bulk insert, falling back", "error", err)
		return nil, false, nil //nolint:nilerr // Eligibility failures fall back to the existing per-type launch path.
	}

	regionZones, err := p.getZonesInRegion(ctx)
	if err != nil {
		log.FromContext(ctx).V(1).Info("cannot list region zones for bulk location policy, falling back",
			"region", p.region, "error", err)
		return nil, false, nil
	}

	sourceMetadata, err := p.nodePoolTemplateProvider.GetSourceTemplateMetadata(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to get source template metadata")
		return nil, false, nil
	}
	clusterConfig, err := p.gkeProvider.GetClusterConfig(ctx)
	if err != nil {
		log.FromContext(ctx).Error(err, "failed to fetch cluster config")
		return nil, false, nil
	}
	// bulkInsert renders one request, so it uses the range with the most free IPs;
	// the per-instance-type path still walks every range when this one is exhausted.
	podRanges := rankPodRangeNames(resolvedPodRangeNames(nodeClass, clusterConfig), freeIPs)
	if len(podRanges) == 0 {
		return nil, false, nil
	}

	launch := bulkLaunch{
		nodeClass:      nodeClass,
		nodeClaim:      nodeClaim,
		sourceMetadata: sourceMetadata,
		clusterConfig:  clusterConfig,
		instanceName:   fmt.Sprintf("karpenter-%s", nodeClaim.Name),
		capacityType:   capacityType,
		podRange:       podRanges[0],
		zones:          zones,
	}
	for _, batch := range groupBulkCandidates(p.renderBulkCandidates(ctx, launch, instanceTypes)) {
		resource := buildBulkInsertResource(launch.instanceName, batch.properties, batch.flexibilityPolicy(),
			bulkLocationPolicy(batch.zones, regionZones))
		log.FromContext(ctx).Info("Creating instance via regional bulkInsert",
			"instanceName", launch.instanceName, "capacityType", capacityType, "region", p.region,
			"candidateMachineTypes", batch.machineTypes, "zones", batch.zones)

		instance, err = p.createViaBulkFlexibleInsert(ctx, nodeClaim, resource, launch.instanceName,
			batch.imageID, capacityType)
		if err == nil || isTerminalCreateError(err) || !cloudprovider.IsInsufficientCapacityError(err) {
			return instance, true, err
		}
	}
	log.FromContext(ctx).Info("bulk insert exhausted all candidate batches, falling back to per-instance-type insert",
		"nodeClaim", nodeClaim.Name, "zones", zones)
	return nil, false, nil
}

func (p *DefaultProvider) createViaBulkFlexibleInsert(
	ctx context.Context, nodeClaim *karpv1.NodeClaim, resource *compute.BulkInsertInstanceResource,
	instanceName, imageID, capacityType string,
) (*Instance, error) {
	op, err := p.computeService.RegionInstances.BulkInsert(p.projectID, p.region, resource).Context(ctx).Do()
	if err != nil {
		details, insufficient := extractInsertInsufficientCapacityDetails(err)
		if insufficient {
			log.FromContext(ctx).Info("bulkInsert reported insufficient capacity",
				"reason", details.message, "reasonCode", details.code)
			capacityErr := cloudprovider.NewInsufficientCapacityError(
				fmt.Errorf("region %s bulk insert insufficient capacity: %s", p.region, details.message))
			if isIPSpaceExhausted(details) {
				return nil, &terminalCreateError{error: capacityErr}
			}
			return nil, capacityErr
		}
		return nil, fmt.Errorf("region %s bulk insert: %w", p.region, err)
	}

	if err := p.waitRegionOperationDone(ctx, op.Name); err != nil {
		return nil, err
	}

	// Read back to learn which machine type and zone GCE chose.
	created, err := p.findInstanceByNodeClaim(ctx, nodeClaim)
	if err != nil {
		return nil, fmt.Errorf("looking up bulk-created instance %s: %w", instanceName, err)
	}
	if created == nil {
		return nil, fmt.Errorf("bulk insert operation completed but instance %s was not found", instanceName)
	}

	numericID, err := ownedNumericID(created, nodeClaim)
	if err != nil {
		return nil, err
	}

	chosenType := lastPathSegment(created.MachineType)
	chosenZone := lastPathSegment(created.Zone)
	log.FromContext(ctx).Info("Created instance via bulkInsert",
		"instanceName", created.Name, "instanceType", chosenType, "zone", chosenZone,
		"projectID", p.projectID, "region", p.region, "providerID", created.Name,
		"Labels", created.Labels, "Status", created.Status)

	return bulkCreatedInstance(created, numericID, p.projectID, imageID, capacityType), nil
}

func bulkCreatedInstance(created *compute.Instance, numericID uint64, projectID, imageID, capacityType string) *Instance {
	return &Instance{
		InstanceID:   created.Name,
		Name:         created.Name,
		NumericID:    numericID,
		Type:         lastPathSegment(created.MachineType),
		Location:     lastPathSegment(created.Zone),
		ProjectID:    projectID,
		ImageID:      imageID,
		CreationTime: time.Now(),
		CapacityType: capacityType,
		Tags:         created.Labels,
		Labels:       created.Labels,
		Status:       InstanceStatusProvisioning,
	}
}

// buildBulkInsertResource assembles the bulkInsert request for exactly one VM.
// count/minCount of 1 make it all-or-nothing, so a placement failure creates
// nothing and the NodeClaim is retried.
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
	allowed := sets.NewString(eligible...)
	locations := make(map[string]compute.LocationPolicyLocation, len(allRegionZones))
	for _, z := range allRegionZones {
		preference := "DENY"
		if allowed.Has(z) {
			preference = "ALLOW"
		}
		locations["zones/"+z] = compute.LocationPolicyLocation{Preference: preference}
	}
	// Allow any eligible zone the region listing did not report.
	for _, z := range eligible {
		if _, ok := locations["zones/"+z]; !ok {
			locations["zones/"+z] = compute.LocationPolicyLocation{Preference: "ALLOW"}
		}
	}
	return &compute.LocationPolicy{Locations: locations}
}

func (p *DefaultProvider) bulkZones(
	ctx context.Context, nodeClaim *karpv1.NodeClaim, instanceTypes []*cloudprovider.InstanceType, capacityType string,
) ([]string, error) {
	zones, err := p.gkeProvider.ResolveClusterZones(ctx)
	if err != nil {
		return nil, err
	}
	reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
	zones = filterZonesByRequirement(zones, reqs)
	zones = lo.Filter(zones, func(zone string, _ int) bool {
		return lo.SomeBy(instanceTypes, func(instanceType *cloudprovider.InstanceType) bool {
			return !p.unavailableOfferings.IsUnavailable(instanceType.Name, zone, capacityType) &&
				len(filterZonesByOfferings([]string{zone}, reqs, instanceType, capacityType)) > 0
		})
	})
	if len(zones) == 0 {
		return nil, cloudprovider.NewInsufficientCapacityError(
			fmt.Errorf("no compatible %s offerings in eligible zones", capacityType))
	}
	return zones, nil
}

type bulkLaunch struct {
	nodeClass      *v1alpha1.GCENodeClass
	nodeClaim      *karpv1.NodeClaim
	sourceMetadata *compute.Metadata
	clusterConfig  *container.Cluster
	instanceName   string
	capacityType   string
	podRange       string
	zones          []string
}

// bulkCandidate is one machine type rendered for a bulk request, with the
// eligible zones that offer it.
type bulkCandidate struct {
	machineType string
	zones       []string
	price       float64
	imageID     string
	properties  *compute.InstanceProperties
	signature   string
}

// renderBulkCandidates renders every launchable instance type with the
// settings a request shared across machine types uses. Candidates whose
// signatures match can be offered to GCE in one request.
func (p *DefaultProvider) renderBulkCandidates(
	ctx context.Context, launch bulkLaunch, instanceTypes []*cloudprovider.InstanceType,
) []bulkCandidate {
	reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(launch.nodeClaim.Spec.Requirements...)
	var candidates []bulkCandidate
	for _, instanceType := range instanceTypes {
		zones := lo.Filter(launch.zones, func(zone string, _ int) bool {
			return !p.unavailableOfferings.IsUnavailable(instanceType.Name, zone, launch.capacityType) &&
				len(filterZonesByOfferings([]string{zone}, reqs, instanceType, launch.capacityType)) > 0
		})
		ssdCount, err := resolveCreateSSDCount(instanceType)
		if len(zones) == 0 || err != nil || !supportsNodeClassDisks(instanceType, launch.nodeClass) {
			continue
		}
		image, err := p.resolveLaunchImage(ctx, launch.nodeClass, instanceType)
		if err != nil {
			log.FromContext(ctx).V(1).Info("cannot resolve launch image for bulk insert, skipping",
				"instanceType", instanceType.Name, "error", err)
			continue
		}
		mt := p.instanceTypeProvider.GetMachineType(instanceType.Name)
		// Attached GPU models are chosen per zone.
		zoneSets := [][]string{zones}
		if instanceTypeHasGPU(instanceType) {
			zoneSets = lo.Chunk(zones, 1)
		}
		for _, zoneSet := range zoneSets {
			built, err := p.buildInstance(ctx, launch.nodeClaim, launch.nodeClass, instanceType, launch.sourceMetadata,
				launch.clusterConfig, zoneSet[0], launch.instanceName, launch.capacityType, mt, ssdCount, launch.podRange, image, true)
			if err != nil {
				log.FromContext(ctx).V(1).Info("cannot render bulk insert candidate, skipping",
					"instanceType", instanceType.Name, "zone", zoneSet[0], "error", err)
				continue
			}
			properties := instancePropertiesFromInstance(built)
			signature, err := bulkSignature(properties, instanceType)
			if err != nil {
				continue
			}
			candidates = append(candidates, bulkCandidate{
				machineType: instanceType.Name,
				zones:       zoneSet,
				price:       cheapestPriceInZones(instanceType, reqs, launch.capacityType, zoneSet),
				imageID:     image.SourceImage,
				properties:  properties,
				signature:   signature,
			})
		}
	}
	return candidates
}

// bulkSignature identifies the request body a candidate needs. Minimum CPU
// platform, advanced machine features and Confidential VM support differ by
// machine family, so a node class that sets them keeps each family separate.
func bulkSignature(properties *compute.InstanceProperties, instanceType *cloudprovider.InstanceType) (string, error) {
	body, err := json.Marshal(properties)
	if err != nil {
		return "", err
	}
	if properties.MinCpuPlatform != "" || properties.AdvancedMachineFeatures != nil || properties.ConfidentialInstanceConfig != nil {
		return instanceFamily(instanceType) + "|" + string(body), nil
	}
	return string(body), nil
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

// bulkBatch is one bulkInsert request: machine types that share a request
// body, in ascending price tiers that become the flexibility policy's ranks.
type bulkBatch struct {
	properties   *compute.InstanceProperties
	imageID      string
	zones        []string
	machineTypes []string
	tiers        [][]string
	tierPrices   []float64
}

// groupBulkCandidates groups candidates with the same signature into batches
// within GCE's limits on machine types and instance selections, cheapest batch
// first.
func groupBulkCandidates(candidates []bulkCandidate) []*bulkBatch {
	sort.SliceStable(candidates, func(i, j int) bool {
		return candidates[i].price < candidates[j].price
	})
	var batches []*bulkBatch
	open := map[string]*bulkBatch{}
	for _, candidate := range candidates {
		batch, ok := open[candidate.signature]
		if !ok || !batch.accepts(candidate) {
			batch = &bulkBatch{properties: candidate.properties, imageID: candidate.imageID}
			open[candidate.signature] = batch
			batches = append(batches, batch)
		}
		batch.add(candidate)
	}
	return batches
}

func (b *bulkBatch) accepts(candidate bulkCandidate) bool {
	if lo.Contains(b.machineTypes, candidate.machineType) {
		return true
	}
	if len(b.machineTypes) >= maxInstanceTypes {
		return false
	}
	return len(b.tierPrices) < maxInstanceSelections || b.tierPrices[len(b.tierPrices)-1] == candidate.price
}

func (b *bulkBatch) add(candidate bulkCandidate) {
	for _, zone := range candidate.zones {
		if !lo.Contains(b.zones, zone) {
			b.zones = append(b.zones, zone)
		}
	}
	if lo.Contains(b.machineTypes, candidate.machineType) {
		return
	}
	b.machineTypes = append(b.machineTypes, candidate.machineType)
	if last := len(b.tierPrices) - 1; last >= 0 && b.tierPrices[last] == candidate.price {
		b.tiers[last] = append(b.tiers[last], candidate.machineType)
		return
	}
	b.tierPrices = append(b.tierPrices, candidate.price)
	b.tiers = append(b.tiers, []string{candidate.machineType})
}

func (b *bulkBatch) flexibilityPolicy() *compute.InstanceFlexibilityPolicy {
	selections := make(map[string]compute.InstanceFlexibilityPolicyInstanceSelection, len(b.tiers))
	for rank, machineTypes := range b.tiers {
		selections[fmt.Sprintf("rank-%d", rank)] = compute.InstanceFlexibilityPolicyInstanceSelection{
			MachineTypes: machineTypes,
			Rank:         int64(rank),
		}
	}
	return &compute.InstanceFlexibilityPolicy{InstanceSelections: selections}
}

// instancePropertiesFromInstance maps a built instance onto the InstanceProperties
// shape bulkInsert requires. MachineType is dropped since the flexibility policy
// supplies it, and zonal disk types are reduced to bare names for the chosen zone.
func instancePropertiesFromInstance(inst *compute.Instance) *compute.InstanceProperties {
	props := &compute.InstanceProperties{
		AdvancedMachineFeatures:    inst.AdvancedMachineFeatures,
		CanIpForward:               inst.CanIpForward,
		ConfidentialInstanceConfig: inst.ConfidentialInstanceConfig,
		Disks:                      inst.Disks,
		GuestAccelerators:          inst.GuestAccelerators,
		Labels:                     inst.Labels,
		Metadata:                   inst.Metadata,
		MinCpuPlatform:             inst.MinCpuPlatform,
		NetworkInterfaces:          inst.NetworkInterfaces,
		ReservationAffinity:        inst.ReservationAffinity,
		Scheduling:                 inst.Scheduling,
		ServiceAccounts:            inst.ServiceAccounts,
		ShieldedInstanceConfig:     inst.ShieldedInstanceConfig,
		Tags:                       inst.Tags,
	}
	for _, d := range props.Disks {
		if d.InitializeParams != nil && d.InitializeParams.DiskType != "" {
			d.InitializeParams.DiskType = lastPathSegment(d.InitializeParams.DiskType)
		}
	}
	return props
}

// waitRegionOperationDone mirrors waitOperationDone against RegionOperations.
// Capacity failures cannot be attributed to a specific offering here, since GCE
// owns machine-type and zone selection, so no offering is marked unavailable.
func (p *DefaultProvider) waitRegionOperationDone(ctx context.Context, operationName string) error {
	waitCtx := ctx
	cancel := func() {}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(ctx, defaultZoneOperationTimeout)
	}
	defer cancel()

	ticker := time.NewTicker(zoneOperationPollInterval)
	defer ticker.Stop()

	for {
		op, err := p.computeService.RegionOperations.Get(p.projectID, p.region, operationName).Context(waitCtx).Do()
		if err != nil {
			if waitCtx.Err() != nil {
				return fmt.Errorf("waiting for region operation %s: %w", operationName, waitCtx.Err())
			}
			if isTransientError(err) {
				log.FromContext(ctx).V(1).Info("transient error polling region operation, retrying",
					"operation", operationName, "region", p.region, "error", err)
				if tickErr := waitForNextTick(waitCtx, ticker); tickErr != nil {
					return fmt.Errorf("waiting for region operation %s: %w", operationName, tickErr)
				}
				continue
			}
			return fmt.Errorf("getting region operation: %w", err)
		}

		if op.Status == "DONE" {
			if op.Error != nil {
				return p.handleRegionOperationError(op)
			}
			return nil
		}

		if err := waitForNextTick(waitCtx, ticker); err != nil {
			return fmt.Errorf("waiting for region operation %s: %w", operationName, err)
		}
	}
}

func (p *DefaultProvider) handleRegionOperationError(op *compute.Operation) error {
	if capacityError, found := lo.Find(op.Error.Errors, isInsufficientCapacityError); found {
		reason := capacityError.Message
		if reason == "" {
			reason = capacityError.Code
		}
		err := cloudprovider.NewInsufficientCapacityError(
			fmt.Errorf("region %s bulk insert insufficient capacity: %s", p.region, reason))
		if isIPSpaceExhausted(insufficientCapacityDetails{code: capacityError.Code}) {
			return &terminalCreateError{error: err}
		}
		return err
	}
	errorMsgs := lo.Map(op.Error.Errors, func(e *compute.OperationErrorErrors, _ int) string {
		return e.Message
	})
	return fmt.Errorf("region bulk insert operation failed: %s", strings.Join(errorMsgs, "; "))
}

// maxInstanceSelections is the GCE limit on instanceSelections in one
// InstanceFlexibilityPolicy.
const maxInstanceSelections = 20

// terminalCreateError marks a launch failure that no other candidate can fix,
// such as an exhausted pod IP range shared by every machine type.
type terminalCreateError struct {
	error
}

func (e *terminalCreateError) Unwrap() error {
	return e.error
}

func isTerminalCreateError(err error) bool {
	var terminalErr *terminalCreateError
	return errors.As(err, &terminalErr)
}

// filterZonesByOfferings keeps the zones in which instanceType has an available
// offering compatible with reqs for capacityType.
func filterZonesByOfferings(zones []string, reqs scheduling.Requirements, instanceType *cloudprovider.InstanceType, capacityType string) []string {
	reqs = scheduling.NewRequirements(reqs.Values()...)
	reqs[karpv1.CapacityTypeLabelKey] = scheduling.NewRequirement(
		karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, capacityType,
	)
	offered := sets.NewString()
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
