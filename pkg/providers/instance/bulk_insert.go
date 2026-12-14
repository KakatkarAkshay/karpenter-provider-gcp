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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/disktype"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/imagefamily"
)

// tryCreateViaBulkFlexibleInsert launches a node via regional bulkInsert with
// count=1, letting GCE pick the machine type from the ranked candidate set by
// capacity. handled=false means the caller must fall back to the
// per-instance-type loop; when handled is true, err is the final outcome.
//
//nolint:gocyclo // linear eligibility checks followed by the ranked batch loop
func (p *DefaultProvider) tryCreateViaBulkFlexibleInsert(
	ctx context.Context, nodeClass *v1alpha1.GCENodeClass, nodeClaim *karpv1.NodeClaim,
	instanceTypes []*cloudprovider.InstanceType, capacityType string, freeIPs map[string]int64,
) (instance *Instance, handled bool, err error) {
	reqs := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
	reqs[karpv1.CapacityTypeLabelKey] = scheduling.NewRequirement(
		karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, capacityType,
	)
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
	podRange := podRanges[0]

	instanceName := fmt.Sprintf("karpenter-%s", nodeClaim.Name)
	type bulkAttempt struct {
		zone  string
		batch bulkCandidateBatch
		price float64
	}
	var attempts []bulkAttempt
	for _, zone := range zones {
		zoneReqs := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
		zoneReqs[karpv1.CapacityTypeLabelKey] = scheduling.NewRequirement(
			karpv1.CapacityTypeLabelKey, corev1.NodeSelectorOpIn, capacityType,
		)
		zoneReqs[corev1.LabelTopologyZone] = scheduling.NewRequirement(
			corev1.LabelTopologyZone, corev1.NodeSelectorOpIn, zone,
		)
		zoneTypes := lo.Filter(instanceTypes, func(instanceType *cloudprovider.InstanceType, _ int) bool {
			return !p.unavailableOfferings.IsUnavailable(instanceType.Name, zone, capacityType) &&
				len(filterZonesByOfferings([]string{zone}, reqs, instanceType, capacityType)) > 0
		})
		sort.SliceStable(zoneTypes, func(i, j int) bool {
			return offeringPriceInZone(zoneTypes[i], zoneReqs, zone) < offeringPriceInZone(zoneTypes[j], zoneReqs, zone)
		})
		for _, batch := range buildBulkCandidateBatches(zoneTypes, nodeClass, zoneReqs) {
			attempts = append(attempts, bulkAttempt{zone: zone, batch: batch, price: offeringPriceInZone(batch.instanceTypes[0], zoneReqs, zone)})
		}
	}
	sort.SliceStable(attempts, func(i, j int) bool {
		return attempts[i].price < attempts[j].price
	})
	for _, attempt := range attempts {
		primary := attempt.batch.instanceTypes[0]
		ssdCount, err := resolveCreateSSDCount(primary)
		if err != nil {
			return nil, true, err
		}
		mt := p.instanceTypeProvider.GetMachineType(primary.Name)
		launch, launchErr := p.resolveLaunchImage(ctx, nodeClass, primary)
		if launchErr != nil {
			log.FromContext(ctx).V(1).Info("cannot resolve launch image for bulk insert batch, skipping", "zone", attempt.zone, "error", launchErr)
			continue
		}
		base, buildErr := p.buildInstance(ctx, nodeClaim, nodeClass, primary, sourceMetadata, clusterConfig, attempt.zone, instanceName, capacityType, mt, ssdCount, podRange, launch)
		if buildErr != nil {
			log.FromContext(ctx).V(1).Info("cannot render bulk insert batch, skipping", "zone", attempt.zone, "error", buildErr)
			continue
		}
		bundled := lo.Map(attempt.batch.instanceTypes, func(instanceType *cloudprovider.InstanceType, _ int) string {
			return instanceType.Name
		})
		resource := buildBulkInsertResource(instanceName, instancePropertiesFromInstance(base), attempt.batch.policy,
			bulkLocationPolicy([]string{attempt.zone}, regionZones))
		log.FromContext(ctx).Info("Creating instance via regional bulkInsert",
			"instanceName", instanceName, "capacityType", capacityType, "region", p.region,
			"candidateMachineTypes", bundled, "zones", []string{attempt.zone})

		instance, err = p.createViaBulkFlexibleInsert(ctx, nodeClaim, resource, instanceName,
			launch.SourceImage, capacityType)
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

type bulkCandidateBatch struct {
	instanceTypes []*cloudprovider.InstanceType
	policy        *compute.InstanceFlexibilityPolicy
}

func offeringPriceInZone(instanceType *cloudprovider.InstanceType, reqs scheduling.Requirements, zone string) float64 {
	price := math.MaxFloat64
	for _, offering := range instanceType.Offerings.Available() {
		if reqs.Compatible(offering.Requirements, scheduling.AllowUndefinedWellKnownLabels) != nil ||
			offering.Requirements.Get(corev1.LabelTopologyZone).Any() != zone {
			continue
		}
		price = min(price, offering.Price)
	}
	return price
}

func buildBulkCandidateBatches(
	instanceTypes []*cloudprovider.InstanceType, nodeClass *v1alpha1.GCENodeClass, reqs scheduling.Requirements,
) []bulkCandidateBatch {
	seenNames := sets.NewString()
	var candidates []*cloudprovider.InstanceType
	var keys []string
	for _, instanceType := range instanceTypes {
		key, ok := bulkCompatibilityKey(instanceType, nodeClass)
		if !ok || seenNames.Has(instanceType.Name) {
			continue
		}
		seenNames.Insert(instanceType.Name)
		candidates = append(candidates, instanceType)
		keys = append(keys, key)
	}

	var batches []bulkCandidateBatch
	for len(candidates) > 0 {
		key := keys[0]
		segmentEnd := 1
		for segmentEnd < len(candidates) && keys[segmentEnd] == key {
			segmentEnd++
		}
		remaining := candidates[:segmentEnd]
		for len(remaining) > 0 {
			policy, bundled := buildInstanceFlexibilityPolicy(remaining, nodeClass, key, reqs)
			if len(bundled) == 0 {
				break
			}
			selectedNames := sets.NewString(bundled...)
			selected := lo.Filter(remaining, func(instanceType *cloudprovider.InstanceType, _ int) bool {
				return selectedNames.Has(instanceType.Name)
			})
			batches = append(batches, bulkCandidateBatch{instanceTypes: selected, policy: policy})
			remaining = lo.Reject(remaining, func(instanceType *cloudprovider.InstanceType, _ int) bool {
				return selectedNames.Has(instanceType.Name)
			})
		}
		candidates = candidates[segmentEnd:]
		keys = keys[segmentEnd:]
	}
	return batches
}

// bulkCompatibilityKey identifies instance types whose rendered properties are
// interchangeable within one bulk request. The rendered body varies by
// architecture, boot image and type-specific bootstrap metadata. Types with no
// image or incompatible disks are excluded.
func bulkCompatibilityKey(instanceType *cloudprovider.InstanceType, nodeClass *v1alpha1.GCENodeClass) (string, bool) {
	ssdCount, err := resolveCreateSSDCount(instanceType)
	if err != nil {
		return "", false
	}
	for _, disk := range nodeClass.Spec.Disks {
		if disk.Category != "" && !disktype.SupportsDiskType(instanceType.Name, string(disk.Category)) {
			return "", false
		}
	}
	arch := "amd64"
	if instanceType.Requirements.Get(corev1.LabelArchStable).Has(imagefamily.OSArchARM64Requirement) {
		arch = "arm64"
	}
	image, found := lo.Find(nodeClass.Status.Images, func(image v1alpha1.Image) bool {
		reqs := scheduling.NewNodeSelectorRequirements(image.Requirements...)
		return reqs.Compatible(instanceType.Requirements, scheduling.AllowUndefinedWellKnownLabels) == nil
	})
	if !found {
		return "", false
	}
	diskLabels, _ := disktype.LabelsForInstanceType(instanceType.Name)
	gpuLabels, gpuTaints := gpuInstanceMetadata(nodeClass, instanceType, instanceTypeHasGPU(instanceType))
	var kubeReserved corev1.ResourceList
	if instanceType.Overhead != nil {
		kubeReserved = instanceType.Overhead.KubeReserved
	}
	metadataKey, _ := json.Marshal(struct {
		MachineFamily string
		KubeReserved  corev1.ResourceList
		DiskLabels    map[string]string
		GPULabels     map[string]string
		GPUTaints     []corev1.Taint
		SSDCount      int
	}{
		MachineFamily: instanceFamily(instanceType),
		KubeReserved:  kubeReserved,
		DiskLabels:    diskLabels,
		GPULabels:     gpuLabels,
		GPUTaints:     gpuTaints,
		SSDCount:      ssdCount,
	})
	return fmt.Sprintf("%s|%s|%s", arch, image.SourceImage, metadataKey), true
}

func firstBulkCompatibleInstanceType(
	instanceTypes []*cloudprovider.InstanceType, nodeClass *v1alpha1.GCENodeClass,
) (*cloudprovider.InstanceType, string, bool) {
	for _, instanceType := range instanceTypes {
		if key, ok := bulkCompatibilityKey(instanceType, nodeClass); ok {
			return instanceType, key, true
		}
	}
	return nil, "", false
}

// buildInstanceFlexibilityPolicy turns the price-ordered candidates sharing
// primaryKey into rank tiers by price, capped at GCE's type and selection limits.
func buildInstanceFlexibilityPolicy(
	instanceTypes []*cloudprovider.InstanceType, nodeClass *v1alpha1.GCENodeClass,
	primaryKey string, reqs scheduling.Requirements,
) (*compute.InstanceFlexibilityPolicy, []string) {
	var tierPrices []float64
	tierTypes := map[float64][]string{}
	var bundled []string
	bundledSet := sets.NewString()

	for _, it := range instanceTypes {
		if len(bundled) >= maxInstanceTypes {
			break
		}
		key, ok := bulkCompatibilityKey(it, nodeClass)
		if !ok || key != primaryKey || bundledSet.Has(it.Name) {
			continue
		}
		price := cheapestOfferingPrice(it, reqs)
		if _, seen := tierTypes[price]; !seen {
			if len(tierPrices) >= maxInstanceSelections {
				break
			}
			tierPrices = append(tierPrices, price)
		}
		tierTypes[price] = append(tierTypes[price], it.Name)
		bundled = append(bundled, it.Name)
		bundledSet.Insert(it.Name)
	}

	// instanceTypes is sorted cheapest-first, so tierPrices is ascending.
	selections := make(map[string]compute.InstanceFlexibilityPolicyInstanceSelection, len(tierPrices))
	for rank, price := range tierPrices {
		selections[fmt.Sprintf("rank-%d", rank)] = compute.InstanceFlexibilityPolicyInstanceSelection{
			MachineTypes: tierTypes[price],
			Rank:         int64(rank),
		}
	}
	return &compute.InstanceFlexibilityPolicy{InstanceSelections: selections}, bundled
}

func cheapestOfferingPrice(instanceType *cloudprovider.InstanceType, reqs scheduling.Requirements) float64 {
	compatible := instanceType.Offerings.Available().Compatible(reqs)
	if len(compatible) == 0 {
		return math.MaxFloat64
	}
	return compatible.Cheapest().Price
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
const maxInstanceSelections = 10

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
