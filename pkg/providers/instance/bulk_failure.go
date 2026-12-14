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
	"strings"

	"github.com/samber/lo"
	"google.golang.org/api/compute/v1"
	"google.golang.org/api/googleapi"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
)

// bulkOutcome is what a launch does after a bulk request failed.
type bulkOutcome int

const (
	// bulkRetry offers the candidates that are still available again.
	bulkRetry bulkOutcome = iota
	bulkNextPodRange
	// bulkEndCapacityType stops bulk launches for the capacity type with an
	// insufficient capacity error.
	bulkEndCapacityType
	bulkPerType
	bulkFail
)

type bulkFailure struct {
	outcome bulkOutcome
	err     error
	// pending means the request may still create the VM, so it stays tracked.
	pending          bool
	rejectedPodRange bool
}

// bulkMinCountNotReached wraps the cause of a failed bulk operation.
const bulkMinCountNotReached = "VM_MIN_COUNT_NOT_REACHED"

var bulkStockoutCodes = sets.New(
	"ZONE_RESOURCE_POOL_EXHAUSTED",
	"ZONE_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS",
	"REGION_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS",
)

func (p *DefaultProvider) classifyBulkOperationErrors(ctx context.Context, launch *bulkLaunch, request *bulkRequest, op *compute.Operation) bulkFailure {
	for _, opErr := range op.Error.Errors {
		if opErr == nil || opErr.Code == bulkMinCountNotReached {
			continue
		}
		details := operationErrorDetails(opErr, op.Name)
		if failure, ok := p.classifyBulkCapacity(ctx, launch, request, details, operationQuotaMetric(opErr), operationErrorText(opErr)); ok {
			return failure
		}
	}
	messages := lo.FilterMap(op.Error.Errors, func(e *compute.OperationErrorErrors, _ int) (string, bool) {
		if e == nil {
			return "", false
		}
		return lo.CoalesceOrEmpty(e.Message, e.Code), true
	})
	return bulkFailure{outcome: bulkPerType, err: fmt.Errorf("bulk insert operation %s failed: %s", op.Name, strings.Join(messages, "; "))}
}

// classifyBulkInsertError classifies a bulkInsert call that GCE rejected or
// that did not return. A call without an answer may still have created the VM,
// so it never falls back to the per-type path.
func (p *DefaultProvider) classifyBulkInsertError(ctx context.Context, launch *bulkLaunch, request *bulkRequest, err error) bulkFailure {
	apiErr, ok := errors.AsType[*googleapi.Error](err)
	if !ok || apiErr.Code >= 500 || ctx.Err() != nil {
		return bulkFailure{outcome: bulkFail, err: fmt.Errorf("region %s bulk insert: %w", p.region, err), pending: true}
	}
	if isRejectedPodRange(err, launch.podRange) {
		return bulkFailure{outcome: bulkNextPodRange, err: err, rejectedPodRange: true}
	}
	if retryable, handled := handleBootDiskTooSmallError(err, true); !retryable {
		return bulkFailure{outcome: bulkFail, err: handled}
	}
	if retryable, handled := handleResourceNotReadyError(err, true); !retryable {
		return bulkFailure{outcome: bulkFail, err: handled}
	}
	if apiErr.Code == 409 {
		return bulkFailure{outcome: bulkFail, err: fmt.Errorf("instance %s already exists, adopting it on the next attempt: %w", launch.instanceName, err)}
	}
	text := apiErrorText(apiErr)
	if details, insufficient := extractInsertInsufficientCapacityDetails(err); insufficient {
		if failure, ok := p.classifyBulkCapacity(ctx, launch, request, details, apiErrorQuotaMetric(apiErr), text); ok {
			return failure
		}
	}
	if apiErr.Code == 400 {
		return p.rejectNamedBulkType(ctx, launch, request, text, err)
	}
	return bulkFailure{outcome: bulkPerType, err: err}
}

func (p *DefaultProvider) classifyBulkCapacity(ctx context.Context, launch *bulkLaunch, request *bulkRequest, details insufficientCapacityDetails, quotaMetric, text string) (bulkFailure, bool) {
	switch {
	case bulkStockoutCodes.Has(details.code):
		return p.markBulkStockout(ctx, launch, request, details), true
	case isIPSpaceExhausted(details):
		return bulkFailure{outcome: bulkNextPodRange, err: fmt.Errorf("pod range %s IP space exhausted: %s", launch.podRange, details.message)}, true
	case isQuotaExceeded(details):
		return p.handleBulkQuota(ctx, launch, request, details, quotaMetric), true
	case isUnsupportedConfiguration(details):
		return p.markBulkUnsupported(ctx, launch, request, details, text), true
	}
	return bulkFailure{}, false
}

// markBulkStockout marks every offered machine type and zone of the request,
// because GCE does not report which of them it tried.
func (p *DefaultProvider) markBulkStockout(ctx context.Context, launch *bulkLaunch, request *bulkRequest, details insufficientCapacityDetails) bulkFailure {
	ttl := insufficientCapacityBackoffTTL(ctx, details)
	for _, member := range request.members {
		for _, zone := range request.memberZones[member.name()] {
			if !p.unavailableOfferings.IsUnavailable(member.name(), zone, launch.capacityType) {
				p.unavailableOfferings.MarkUnavailableWithTTL(ctx, details.message, member.name(), zone, launch.capacityType, ttl)
			}
		}
	}
	return bulkFailure{outcome: bulkRetry, err: cloudprovider.NewInsufficientCapacityError(fmt.Errorf(
		"%s bulk request for %s in %s unavailable %s (code=%s): %s", launch.capacityType,
		strings.Join(request.machineTypes(), ","), strings.Join(request.zones, ","), ttl, details.code, details.message))}
}

// markBulkUnsupported marks the machine type and zone GCE reported and drops
// the machine type from the launch.
func (p *DefaultProvider) markBulkUnsupported(ctx context.Context, launch *bulkLaunch, request *bulkRequest, details insufficientCapacityDetails, text string) bulkFailure {
	member := request.namedMember(text)
	if member == nil {
		return bulkFailure{outcome: bulkPerType, err: fmt.Errorf("unsupported configuration without a machine type: %s", details.message)}
	}
	zones := request.memberZones[member.name()]
	if named := lo.Filter(zones, func(zone string, _ int) bool { return containsToken(text, zone) }); len(named) > 0 {
		zones = named
	}
	var err error
	for _, zone := range zones {
		err = p.markInsufficientCapacity(ctx, member.name(), zone, launch.capacityType, details)
	}
	launch.dropped.Insert(member.name())
	return bulkFailure{outcome: bulkRetry, err: err}
}

// handleBulkQuota marks the candidates the exceeded quota metric limits.
// Regional CPU and instance quotas limit every candidate of the capacity type.
func (p *DefaultProvider) handleBulkQuota(ctx context.Context, launch *bulkLaunch, request *bulkRequest, details insufficientCapacityDetails, metric string) bulkFailure {
	if quotaExceededTTL(ctx) == 0 {
		return bulkFailure{outcome: bulkFail, err: fmt.Errorf("region %s bulk insert quota exceeded: %s", p.region, details.message)}
	}
	base := strings.TrimPrefix(metric, "PREEMPTIBLE_")
	var limited func(*bulkCandidate) bool
	switch {
	case base == "":
		return bulkFailure{outcome: bulkPerType, err: fmt.Errorf("quota exceeded without a quota metric: %s", details.message)}
	case base == "CPUS" || base == "INSTANCES":
		return bulkFailure{outcome: bulkEndCapacityType, err: cloudprovider.NewInsufficientCapacityError(fmt.Errorf(
			"region %s %s quota %s exceeded: %s", p.region, launch.capacityType, metric, details.message))}
	case strings.HasSuffix(base, "_CPUS"):
		family := strings.ToLower(strings.TrimSuffix(base, "_CPUS"))
		limited = func(c *bulkCandidate) bool { return instanceFamily(c.instanceType) == family }
	case strings.HasSuffix(base, "_GPUS"):
		limited = func(c *bulkCandidate) bool { return instanceTypeHasGPU(c.instanceType) }
	case strings.HasPrefix(base, "LOCAL_SSD"):
		limited = func(c *bulkCandidate) bool { return c.ssdCount > 0 }
	default:
		return bulkFailure{outcome: bulkEndCapacityType, err: cloudprovider.NewInsufficientCapacityError(fmt.Errorf(
			"region %s quota %s exceeded: %s", p.region, metric, details.message))}
	}
	affected := lo.Filter(launch.candidates, func(c *bulkCandidate, _ int) bool { return limited(c) })
	if len(affected) == 0 {
		return bulkFailure{outcome: bulkPerType, err: fmt.Errorf("quota %s exceeded for no candidate: %s", metric, details.message)}
	}
	var err error
	for _, candidate := range affected {
		zone := lo.FirstOr(request.memberZones[candidate.name()], lo.FirstOr(candidate.zones, ""))
		err = p.markQuotaExceeded(ctx, candidate.instanceType, zone, launch.capacityType, details)
	}
	log.FromContext(ctx).Info("bulk insert quota exceeded, dropping limited candidates", "metric", metric,
		"instanceTypes", lo.Map(affected, func(c *bulkCandidate, _ int) string { return c.name() }))
	return bulkFailure{outcome: bulkRetry, err: err}
}

// rejectNamedBulkType drops a machine type GCE rejected the request for, so
// later launches for the node class do not offer it, and retries once.
func (p *DefaultProvider) rejectNamedBulkType(ctx context.Context, launch *bulkLaunch, request *bulkRequest, text string, err error) bulkFailure {
	member := request.namedMember(text)
	if member == nil || launch.retriedRejection {
		return bulkFailure{outcome: bulkPerType, err: err}
	}
	launch.retriedRejection = true
	p.rejectBulkType(ctx, launch.nodeClass, member.name())
	launch.dropped.Insert(member.name())
	log.FromContext(ctx).Info("bulk insert rejected a machine type, retrying without it", "instanceType", member.name(), "error", err)
	return bulkFailure{outcome: bulkRetry, err: err}
}

// operationErrorDetails reads one operation error, preferring its structured
// reason and localized message.
func operationErrorDetails(opErr *compute.OperationErrorErrors, operation string) insufficientCapacityDetails {
	details := insufficientCapacityDetails{code: opErr.Code, message: opErr.Message, operation: operation}
	for _, detail := range opErr.ErrorDetails {
		if detail == nil {
			continue
		}
		if details.structuredReason == "" && detail.ErrorInfo != nil {
			details.structuredReason = detail.ErrorInfo.Reason
		}
		if detail.LocalizedMessage != nil && detail.LocalizedMessage.Message != "" {
			details.message = detail.LocalizedMessage.Message
		}
	}
	if details.message == "" {
		details.message = details.code
	}
	return details
}

func operationQuotaMetric(opErr *compute.OperationErrorErrors) string {
	for _, detail := range opErr.ErrorDetails {
		if detail != nil && detail.QuotaInfo != nil && detail.QuotaInfo.MetricName != "" {
			return strings.ToUpper(lastPathSegment(detail.QuotaInfo.MetricName))
		}
	}
	return ""
}

func operationErrorText(opErr *compute.OperationErrorErrors) string {
	parts := []string{opErr.Message}
	for _, detail := range opErr.ErrorDetails {
		if detail == nil {
			continue
		}
		if detail.ErrorInfo != nil {
			parts = append(parts, lo.Values(detail.ErrorInfo.Metadatas)...)
		}
		if detail.LocalizedMessage != nil {
			parts = append(parts, detail.LocalizedMessage.Message)
		}
	}
	return strings.Join(parts, " ")
}

func apiErrorText(apiErr *googleapi.Error) string {
	parts := []string{apiErr.Message}
	for _, item := range apiErr.Errors {
		parts = append(parts, item.Message)
	}
	return strings.Join(parts, " ")
}

// apiErrorQuotaMetric reads the quotaInfo metric from the decoded error
// details of a rejected call.
func apiErrorQuotaMetric(apiErr *googleapi.Error) string {
	for _, detail := range apiErr.Details {
		fields, ok := detail.(map[string]any)
		if !ok {
			continue
		}
		if info, ok := fields["quotaInfo"].(map[string]any); ok {
			if metric, ok := info["metricName"].(string); ok && metric != "" {
				return strings.ToUpper(lastPathSegment(metric))
			}
		}
	}
	return ""
}
