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
	"errors"
	"fmt"
	"time"

	"github.com/samber/lo"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/container/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/operator/options"
)

const (
	// bulkCapacityTypeBudget bounds the time one launch spends on bulk requests
	// for one capacity type.
	bulkCapacityTypeBudget = 2 * time.Minute
	// bulkOperationTTL is how long a bulk request whose outcome is unknown is
	// kept for the NodeClaim, so the next launch attempt resumes it.
	bulkOperationTTL = 10 * time.Minute
)

// bulkLaunch is the state of one NodeClaim launch through bulkInsert for one
// capacity type.
type bulkLaunch struct {
	nodeClass        *v1alpha1.GCENodeClass
	nodeClaim        *karpv1.NodeClaim
	sourceMetadata   *compute.Metadata
	clusterConfig    *container.Cluster
	instanceName     string
	capacityType     string
	requirements     scheduling.Requirements
	instanceTypes    []*cloudprovider.InstanceType
	zones            []string
	regionZones      []string
	podRanges        []string
	podRangeIndex    int
	podRange         string
	discoveredRanges bool
	candidates       []*bulkCandidate
	dropped          sets.Set[string]
	retriedRejection bool
}

// bulkAttempt is one bulkInsert call. It is kept per NodeClaim UID while its
// outcome is unknown and resent with the same requestId, which GCE
// deduplicates.
type bulkAttempt struct {
	request      *bulkRequest
	resource     *compute.BulkInsertInstanceResource
	requestID    string
	capacityType string
	podRange     string
}

type createStartKey struct{}

func withCreateStart(ctx context.Context, start time.Time) context.Context {
	return context.WithValue(ctx, createStartKey{}, start)
}

func sinceCreate(ctx context.Context) time.Duration {
	if start, ok := ctx.Value(createStartKey{}).(time.Time); ok {
		return time.Since(start)
	}
	return 0
}

// tryCreateViaBulkFlexibleInsert launches a node via regional bulkInsert with
// count=1. GCE places the VM by capacity among the offered machine types and
// zones. handled=false means the caller must use the per-instance-type path,
// and err then says why; when handled is true, err is the final outcome.
func (p *DefaultProvider) tryCreateViaBulkFlexibleInsert(
	ctx context.Context, nodeClass *v1alpha1.GCENodeClass, nodeClaim *karpv1.NodeClaim,
	instanceTypes []*cloudprovider.InstanceType, capacityType string, freeIPs map[string]int64,
) (*Instance, bool, error) {
	pending, hasPending := p.trackedBulkAttempt(nodeClaim)
	if hasPending && pending.capacityType != capacityType {
		return nil, true, fmt.Errorf("bulk insert for %s capacity of %s is still pending", pending.capacityType, nodeClaim.Name)
	}
	launch, err := p.newBulkLaunch(ctx, nodeClass, nodeClaim, instanceTypes, capacityType, freeIPs)
	if err != nil {
		return nil, hasPending, err
	}
	if hasPending {
		p.usePodRange(ctx, launch, pending.podRange)
	} else {
		pending = nil
	}
	return p.runBulkLaunch(ctx, launch, pending)
}

func (p *DefaultProvider) newBulkLaunch(
	ctx context.Context, nodeClass *v1alpha1.GCENodeClass, nodeClaim *karpv1.NodeClaim,
	instanceTypes []*cloudprovider.InstanceType, capacityType string, freeIPs map[string]int64,
) (*bulkLaunch, error) {
	requirements := scheduling.NewNodeSelectorRequirementsWithMinValues(nodeClaim.Spec.Requirements...)
	truncated, err := cloudprovider.InstanceTypes(instanceTypes).Truncate(ctx, requirements, maxBulkCandidates)
	if err != nil {
		return nil, fmt.Errorf("truncating bulk candidates: %w", err)
	}
	zones, err := p.bulkZones(ctx, requirements, truncated, capacityType)
	if err != nil {
		return nil, err
	}
	launch := &bulkLaunch{
		nodeClass:        nodeClass,
		nodeClaim:        nodeClaim,
		instanceName:     fmt.Sprintf("karpenter-%s", nodeClaim.Name),
		capacityType:     capacityType,
		requirements:     requirements,
		instanceTypes:    truncated,
		zones:            zones,
		discoveredRanges: len(nodeClass.PodSubnetRangeNames()) == 0,
		dropped:          sets.New[string](),
	}
	if err := p.resolveBulkLaunchContext(ctx, launch, freeIPs); err != nil {
		return nil, err
	}
	launch.candidates = p.renderBulkCandidates(ctx, launch, launch.instanceTypes)
	if len(launch.candidates) == 0 {
		return nil, fmt.Errorf("no instance type renders for bulk insert")
	}
	return launch, nil
}

func (p *DefaultProvider) resolveBulkLaunchContext(ctx context.Context, launch *bulkLaunch, freeIPs map[string]int64) error {
	var err error
	if launch.regionZones, err = p.getZonesInRegion(ctx); err != nil {
		return fmt.Errorf("listing zones of region %s: %w", p.region, err)
	}
	if launch.sourceMetadata, err = p.nodePoolTemplateProvider.GetSourceTemplateMetadata(ctx); err != nil {
		return fmt.Errorf("getting source template metadata: %w", err)
	}
	if launch.clusterConfig, err = p.gkeProvider.GetClusterConfig(ctx); err != nil {
		return fmt.Errorf("getting cluster config: %w", err)
	}
	launch.podRanges = rankPodRangeNames(resolvedPodRangeNames(launch.nodeClass, launch.clusterConfig), freeIPs)
	if len(launch.podRanges) == 0 {
		return fmt.Errorf("no pod secondary ranges available")
	}
	launch.podRange = launch.podRanges[0]
	return nil
}

func (p *DefaultProvider) bulkZones(
	ctx context.Context, reqs scheduling.Requirements, instanceTypes []*cloudprovider.InstanceType, capacityType string,
) ([]string, error) {
	zones, err := p.gkeProvider.ResolveClusterZones(ctx)
	if err != nil {
		return nil, err
	}
	zones = filterZonesByRequirement(zones, reqs)
	zones = lo.Filter(zones, func(zone string, _ int) bool {
		return lo.SomeBy(instanceTypes, func(instanceType *cloudprovider.InstanceType) bool {
			return !p.unavailableOfferings.IsUnavailable(instanceType.Name, zone, capacityType) &&
				len(filterZonesByOfferings([]string{zone}, reqs, instanceType, capacityType)) > 0
		})
	})
	if len(zones) == 0 {
		return nil, fmt.Errorf("no compatible %s offerings in eligible zones", capacityType)
	}
	return zones, nil
}

// usePodRange switches the launch to the pod range of a resumed request.
func (p *DefaultProvider) usePodRange(ctx context.Context, launch *bulkLaunch, podRange string) {
	if podRange == launch.podRange {
		return
	}
	launch.podRangeIndex = max(lo.IndexOf(launch.podRanges, podRange), 0)
	launch.podRange = podRange
	launch.candidates = p.renderBulkCandidates(ctx, launch, launch.instanceTypes)
}

// advancePodRange moves the launch to the next pod range and reports whether
// one was left.
func (p *DefaultProvider) advancePodRange(ctx context.Context, launch *bulkLaunch) bool {
	if launch.podRangeIndex+1 >= len(launch.podRanges) {
		return false
	}
	launch.podRangeIndex++
	p.usePodRange(ctx, launch, launch.podRanges[launch.podRangeIndex])
	return true
}

// runBulkLaunch sends bulk requests, cheapest candidates first, until one
// places the VM, the candidates or the budget run out, or a failure ends it.
func (p *DefaultProvider) runBulkLaunch(ctx context.Context, launch *bulkLaunch, pending *bulkAttempt) (*Instance, bool, error) {
	deadline := time.Now().Add(bulkCapacityTypeBudget)
	var lastErr error
	for attempt := pending; time.Now().Before(deadline); attempt = nil {
		if attempt == nil {
			next, err := p.nextBulkAttempt(launch)
			if err != nil {
				return nil, true, err
			}
			if next == nil {
				break
			}
			attempt = next
		}
		instance, failure := p.launchBulkAttempt(ctx, launch, attempt)
		if failure == nil {
			return instance, true, nil
		}
		lastErr = failure.err
		if stop, handled, err := p.handleBulkFailure(ctx, launch, attempt, failure); stop {
			return nil, handled, err
		}
	}
	reason := fmt.Sprintf("no %s capacity for any bulk insert candidate", launch.capacityType)
	if lastErr != nil {
		return nil, true, cloudprovider.NewInsufficientCapacityError(fmt.Errorf("%s: %w", reason, lastErr))
	}
	return nil, true, cloudprovider.NewInsufficientCapacityError(errors.New(reason))
}

// nextBulkAttempt builds the request of the cheapest candidates that can still
// be offered. It returns nil when none can.
func (p *DefaultProvider) nextBulkAttempt(launch *bulkLaunch) (*bulkAttempt, error) {
	live := p.liveBulkCandidates(launch, launch.candidates)
	if len(live) == 0 {
		return nil, nil
	}
	request := groupBulkRequests(live, launch.capacityType)[0]
	resource := request.resource(launch.instanceName, launch.regionZones)
	requestID, err := bulkRequestID(string(launch.nodeClaim.UID), resource)
	if err != nil {
		return nil, fmt.Errorf("encoding bulk insert request: %w", err)
	}
	return &bulkAttempt{
		request:      request,
		resource:     resource,
		requestID:    requestID,
		capacityType: launch.capacityType,
		podRange:     launch.podRange,
	}, nil
}

func (p *DefaultProvider) launchBulkAttempt(ctx context.Context, launch *bulkLaunch, attempt *bulkAttempt) (*Instance, *bulkFailure) {
	p.trackBulkAttempt(launch.nodeClaim, attempt)
	log.FromContext(ctx).Info("Creating instance via regional bulkInsert",
		"instanceName", launch.instanceName, "capacityType", launch.capacityType, "region", p.region,
		"candidateMachineTypes", attempt.request.machineTypes(), "zones", attempt.request.zones,
		"podRange", attempt.podRange, "requestID", attempt.requestID, "sinceCreate", sinceCreate(ctx))
	op, err := p.computeService.RegionInstances.BulkInsert(p.projectID, p.region, attempt.resource).
		RequestId(attempt.requestID).Context(ctx).Do()
	if err != nil {
		failure := p.classifyBulkInsertError(ctx, launch, attempt.request, err)
		p.settleBulkAttempt(launch.nodeClaim, &failure)
		return nil, &failure
	}
	placement, failure := p.watchBulkOperation(ctx, launch, attempt.request, op.Name)
	p.settleBulkAttempt(launch.nodeClaim, failure)
	if failure != nil {
		return nil, failure
	}
	log.FromContext(ctx).Info("Created instance via bulkInsert",
		"instanceName", placement.instance.Name, "instanceType", placement.member.name(), "zone", placement.zone,
		"projectID", p.projectID, "region", p.region, "Labels", placement.instance.Labels, "Status", placement.instance.Status)
	return placement.created(p.projectID, launch.capacityType), nil
}

// handleBulkFailure applies a failed request's outcome to the launch. stop
// reports whether the launch ends, with handled and err as its result.
func (p *DefaultProvider) handleBulkFailure(ctx context.Context, launch *bulkLaunch, attempt *bulkAttempt, failure *bulkFailure) (stop, handled bool, err error) {
	switch failure.outcome {
	case bulkRetry:
		return false, true, nil
	case bulkNextPodRange:
		p.invalidatePodRangeCaches(&compute.Instance{NetworkInterfaces: attempt.request.properties.NetworkInterfaces},
			launch.discoveredRanges, failure.rejectedPodRange)
		if p.advancePodRange(ctx, launch) {
			log.FromContext(ctx).Info("pod range unusable for bulk insert, trying next range", "range", attempt.podRange, "error", failure.err)
			return false, true, nil
		}
		if failure.rejectedPodRange {
			return true, true, failure.err
		}
		// Every machine type shares the subnet, so no candidate can launch.
		return true, true, &terminalCreateError{error: cloudprovider.NewInsufficientCapacityError(failure.err)}
	case bulkPerType:
		handled, err := p.bulkFallback(ctx, launch, failure.err)
		return true, handled, err
	default:
		return true, true, failure.err
	}
}

// bulkFallback hands the launch to the per-instance-type path, unless a VM with
// the instance name exists, which only adoption may handle.
func (p *DefaultProvider) bulkFallback(ctx context.Context, launch *bulkLaunch, cause error) (bool, error) {
	existing, err := p.findInstanceByNodeClaim(ctx, launch.nodeClaim)
	if err != nil {
		return true, fmt.Errorf("checking for instance %s before falling back from bulk insert: %w", launch.instanceName, err)
	}
	if existing != nil {
		return true, fmt.Errorf("instance %s exists after a failed bulk insert: %w", launch.instanceName, cause)
	}
	log.FromContext(ctx).Info("bulk insert failed, falling back to per-instance-type insert",
		"nodeClaim", launch.nodeClaim.Name, "error", cause)
	return false, cause
}

func (p *DefaultProvider) trackBulkAttempt(nodeClaim *karpv1.NodeClaim, attempt *bulkAttempt) {
	p.bulkOperations.Set(string(nodeClaim.UID), attempt, bulkOperationTTL)
}

func (p *DefaultProvider) trackedBulkAttempt(nodeClaim *karpv1.NodeClaim) (*bulkAttempt, bool) {
	value, ok := p.bulkOperations.Get(string(nodeClaim.UID))
	if !ok {
		return nil, false
	}
	attempt, ok := value.(*bulkAttempt)
	return attempt, ok
}

// settleBulkAttempt forgets the request unless its outcome is unknown.
func (p *DefaultProvider) settleBulkAttempt(nodeClaim *karpv1.NodeClaim, failure *bulkFailure) {
	if failure == nil || !failure.pending {
		p.bulkOperations.Delete(string(nodeClaim.UID))
	}
}

func bulkTypeKey(nodeClass *v1alpha1.GCENodeClass, instanceType string) string {
	return nodeClass.Name + "/" + instanceType
}

// rejectBulkType keeps a machine type GCE rejected out of the node class's bulk
// requests for the unsupported configuration TTL.
func (p *DefaultProvider) rejectBulkType(ctx context.Context, nodeClass *v1alpha1.GCENodeClass, instanceType string) {
	ttl := lo.CoalesceOrEmpty(lo.FromPtr(options.FromContext(ctx)).UnsupportedConfigurationTTL, options.DefaultUnsupportedConfigurationTTL)
	p.bulkRejectedTypes.Set(bulkTypeKey(nodeClass, instanceType), struct{}{}, ttl)
}

func (p *DefaultProvider) bulkTypeRejected(nodeClass *v1alpha1.GCENodeClass, instanceType string) bool {
	_, rejected := p.bulkRejectedTypes.Get(bulkTypeKey(nodeClass, instanceType))
	return rejected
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

// terminalCreateError marks a launch failure that no other candidate can fix,
// such as an exhausted pod IP range shared by every machine type.
type terminalCreateError struct {
	error
}

func (e *terminalCreateError) Unwrap() error {
	return e.error
}

func isTerminalCreateError(err error) bool {
	_, ok := errors.AsType[*terminalCreateError](err)
	return ok
}
