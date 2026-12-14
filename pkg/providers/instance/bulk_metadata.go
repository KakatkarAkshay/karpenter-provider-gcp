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
	"slices"
	"time"

	"github.com/samber/lo"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/googleapi"
	"sigs.k8s.io/controller-runtime/pkg/log"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/metadata"
)

// bulkMetadataConflictBudget bounds the retries of a setMetadata call that
// lost a fingerprint race.
const bulkMetadataConflictBudget = 30 * time.Second

var (
	errBulkInstanceGone = errors.New("instance no longer exists")
	// errBulkLaunchPending marks a VM whose bulk launch has not set its
	// machine-specific metadata yet.
	errBulkLaunchPending = errors.New("bulk launch has not set the instance metadata yet")
)

// adoptionRetryError is returned for a VM that cannot be adopted yet.
type adoptionRetryError struct {
	error
}

func (e *adoptionRetryError) Unwrap() error {
	return e.error
}

// bulkPlacement is the VM GCE created for a bulk request, after its
// machine-specific metadata was set.
type bulkPlacement struct {
	instance  *compute.Instance
	numericID uint64
	member    *bulkCandidate
	zone      string
	rendered  *compute.Instance
}

func (b *bulkPlacement) created(projectID, capacityType string) *Instance {
	created := bulkCreatedInstance(b.instance, b.numericID, projectID, b.member.image.SourceImage, capacityType)
	created.KubeLabels = launchedKubeLabels(b.rendered)
	return created
}

// watchBulkOperation waits for the regional operation and sets the
// machine-specific metadata as soon as the VM appears, before its guest reads
// it.
func (p *DefaultProvider) watchBulkOperation(ctx context.Context, launch *bulkLaunch, request *bulkRequest, operation string) (*bulkPlacement, *bulkFailure) {
	waitCtx, cancel := context.WithTimeout(ctx, defaultZoneOperationTimeout)
	defer cancel()
	ticker := time.NewTicker(zoneOperationPollInterval)
	defer ticker.Stop()

	var placement *bulkPlacement
	for {
		if placement == nil {
			var failure *bulkFailure
			if placement, failure = p.pollBulkPlacement(waitCtx, launch, request); failure != nil {
				return nil, failure
			}
		}
		op, err := p.computeService.RegionOperations.Get(p.projectID, p.region, operation).Context(waitCtx).Do()
		switch {
		case err == nil && op.Status == "DONE":
			return p.finishBulkOperation(waitCtx, launch, request, op, placement)
		case err != nil && !isTransientError(err):
			return nil, pendingBulkFailure(fmt.Errorf("getting region operation %s: %w", operation, err))
		}
		if err := waitForNextTick(waitCtx, ticker); err != nil {
			return nil, pendingBulkFailure(fmt.Errorf("waiting for region operation %s: %w", operation, err))
		}
	}
}

func pendingBulkFailure(err error) *bulkFailure {
	return &bulkFailure{outcome: bulkFail, err: err, pending: true}
}

// pollBulkPlacement returns the placement once the VM exists. Lookup errors
// are retried on the next poll.
func (p *DefaultProvider) pollBulkPlacement(ctx context.Context, launch *bulkLaunch, request *bulkRequest) (*bulkPlacement, *bulkFailure) {
	created, err := p.findInstanceByNodeClaim(ctx, launch.nodeClaim)
	if err != nil {
		log.FromContext(ctx).V(1).Info("failed to look up bulk-created instance, retrying", "instanceName", launch.instanceName, "error", err)
		return nil, nil
	}
	if created == nil {
		return nil, nil
	}
	return p.placeBulkInstance(ctx, launch, request, created)
}

func (p *DefaultProvider) finishBulkOperation(ctx context.Context, launch *bulkLaunch, request *bulkRequest, op *compute.Operation, placement *bulkPlacement) (*bulkPlacement, *bulkFailure) {
	if op.Error != nil {
		failure := p.classifyBulkOperationErrors(ctx, launch, request, op)
		return nil, &failure
	}
	if placement != nil {
		return placement, nil
	}
	created, err := p.findInstanceByNodeClaim(ctx, launch.nodeClaim)
	if err != nil {
		return nil, pendingBulkFailure(fmt.Errorf("looking up bulk-created instance %s: %w", launch.instanceName, err))
	}
	if created == nil {
		return nil, &bulkFailure{outcome: bulkPerType, err: fmt.Errorf("bulk insert operation %s completed without instance %s", op.Name, launch.instanceName)}
	}
	return p.placeBulkInstance(ctx, launch, request, created)
}

// placeBulkInstance checks that GCE placed the VM as the request offered and
// sets the metadata rendered for the chosen machine type and zone.
func (p *DefaultProvider) placeBulkInstance(ctx context.Context, launch *bulkLaunch, request *bulkRequest, created *compute.Instance) (*bulkPlacement, *bulkFailure) {
	numericID, err := ownedNumericID(created, launch.nodeClaim)
	if err != nil {
		return nil, &bulkFailure{outcome: bulkFail, err: err}
	}
	machineType, zone := lastPathSegment(created.MachineType), lastPathSegment(created.Zone)
	member := request.member(machineType)
	if member == nil || !lo.Contains(request.memberZones[machineType], zone) {
		p.deleteBulkInstance(ctx, zone, created.Name)
		return nil, &bulkFailure{outcome: bulkFail, err: fmt.Errorf(
			"bulk insert placed %s as %s in %s, which the request did not offer", created.Name, machineType, zone)}
	}
	rendered, err := p.renderCandidateInstance(ctx, launch, member, zone, launch.podRange)
	if err == nil {
		err = p.setBulkMetadata(ctx, zone, created.Name, machineMetadataItems(rendered.Metadata))
	}
	switch {
	case err == nil:
		return &bulkPlacement{instance: created, numericID: numericID, member: member, zone: zone, rendered: rendered}, nil
	case errors.Is(err, errBulkInstanceGone):
		details := insufficientCapacityDetails{
			code:    "ZONE_RESOURCE_POOL_EXHAUSTED",
			message: fmt.Sprintf("instance %s was deleted before its metadata was set", created.Name),
		}
		return nil, &bulkFailure{outcome: bulkRetry, err: p.markInsufficientCapacity(ctx, machineType, zone, launch.capacityType, details)}
	default:
		p.deleteBulkInstance(ctx, zone, created.Name)
		return nil, &bulkFailure{outcome: bulkFail, err: fmt.Errorf("setting metadata of bulk-created instance %s: %w", created.Name, err)}
	}
}

// setBulkMetadata adds the machine-specific items to the VM's metadata,
// retrying while another writer changes the fingerprint.
func (p *DefaultProvider) setBulkMetadata(ctx context.Context, zone, name string, items []*compute.MetadataItems) error {
	deadline := time.Now().Add(bulkMetadataConflictBudget)
	for {
		err := p.trySetBulkMetadata(ctx, zone, name, items)
		if !isPreconditionFailed(err) || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(zoneOperationPollInterval):
		}
	}
}

func (p *DefaultProvider) trySetBulkMetadata(ctx context.Context, zone, name string, items []*compute.MetadataItems) error {
	live, err := p.getInstance(ctx, zone, name)
	if err != nil {
		return err
	}
	if live == nil {
		return errBulkInstanceGone
	}
	op, err := p.computeService.Instances.SetMetadata(p.projectID, zone, name, mergeMachineMetadata(live.Metadata, items)).Context(ctx).Do()
	if err != nil {
		if isInstanceNotFoundError(err) {
			return errBulkInstanceGone
		}
		return err
	}
	_, err = p.waitOperationDone(ctx, zone, op.Name)
	return err
}

func mergeMachineMetadata(live *compute.Metadata, items []*compute.MetadataItems) *compute.Metadata {
	merged := &compute.Metadata{Items: slices.Clone(items)}
	if live == nil {
		return merged
	}
	merged.Fingerprint = live.Fingerprint
	for _, item := range live.Items {
		if item != nil && !machineMetadataKeys.Has(item.Key) {
			merged.Items = append(merged.Items, item)
		}
	}
	return merged
}

func isPreconditionFailed(err error) bool {
	apiErr, ok := errors.AsType[*googleapi.Error](err)
	return ok && apiErr.Code == 412
}

// deleteBulkInstance deletes a VM a bulk launch cannot use. It runs even when
// the launch was canceled, so the VM does not outlive it.
func (p *DefaultProvider) deleteBulkInstance(ctx context.Context, zone, name string) {
	ctx = context.WithoutCancel(ctx)
	if _, err := p.computeService.Instances.Delete(p.projectID, zone, name).Context(ctx).Do(); err != nil && !isInstanceNotFoundError(err) {
		log.FromContext(ctx).Error(err, "failed to delete bulk-created instance", "instance", name, "zone", zone)
		return
	}
	log.FromContext(ctx).Info("Deleted bulk-created instance", "instance", name, "zone", zone)
}

// checkAdoptable reports whether a VM of this NodeClaim can be adopted. A VM
// that is going away, or one without kube-env that no bulk launch is still
// completing, cannot be. The latter is deleted.
func (p *DefaultProvider) checkAdoptable(ctx context.Context, existing *compute.Instance, nodeClaim *karpv1.NodeClaim) error {
	if existing.Status == InstanceStatusStopping || existing.Status == InstanceStatusTerminated {
		return &adoptionRetryError{fmt.Errorf("instance %s is %s", existing.Name, existing.Status)}
	}
	if hasMetadataKey(existing.Metadata, metadata.KubeEnvKey) {
		return nil
	}
	if _, pending := p.trackedBulkAttempt(nodeClaim); pending {
		return &adoptionRetryError{fmt.Errorf("instance %s: %w", existing.Name, errBulkLaunchPending)}
	}
	p.deleteBulkInstance(ctx, lastPathSegment(existing.Zone), existing.Name)
	return &adoptionRetryError{fmt.Errorf("deleted instance %s, which has no %s metadata", existing.Name, metadata.KubeEnvKey)}
}

func hasMetadataKey(md *compute.Metadata, key string) bool {
	return md != nil && lo.SomeBy(md.Items, func(item *compute.MetadataItems) bool {
		return item != nil && item.Key == key
	})
}
