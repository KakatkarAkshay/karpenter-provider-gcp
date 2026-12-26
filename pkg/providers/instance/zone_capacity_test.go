/*
Copyright 2026 The Karpenter GCP Authors.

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
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/compute/v1"
	corev1 "k8s.io/api/core/v1"
	karpv1 "sigs.k8s.io/karpenter/pkg/apis/v1"
	"sigs.k8s.io/karpenter/pkg/cloudprovider"
	"sigs.k8s.io/karpenter/pkg/scheduling"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/offerings/unavailableofferings"
)

// zoneStockoutProvider stocks out the "<instance type>/<zone>" keys of stockouts, naming the mapped zones
// as available.
func zoneStockoutProvider(t *testing.T, stockouts map[string]string, leftoverZone string) (*DefaultProvider, func() []string) {
	t.Helper()
	return newZoneStockoutProvider(t, func(_ int, instanceType, zone string) (string, bool) {
		available, stockedOut := stockouts[instanceType+"/"+zone]
		return available, stockedOut
	}, leftoverZone)
}

// newZoneStockoutProvider returns a provider whose fake GCE API asks stockout whether to reject the
// numbered insert and which zones to name as available. leftoverZone holds a VM despite its failed insert.
func newZoneStockoutProvider(t *testing.T, stockout func(attempt int, instanceType, zone string) (string, bool), leftoverZone string) (*DefaultProvider, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var inserts []string
	var leftover *compute.Instance
	p := newFakeComputeProvider(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		_, zone, _ := strings.Cut(r.URL.Path, "/zones/")
		zone, _, _ = strings.Cut(zone, "/")
		switch {
		case r.Method == http.MethodPost:
			inst := &compute.Instance{}
			if err := json.NewDecoder(r.Body).Decode(inst); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			attempt := lastPathSegment(inst.MachineType) + "/" + zone
			inserts = append(inserts, attempt)
			if zone == leftoverZone {
				leftover = inst
				leftover.Id = 1001
			}
			writeJSON(w, map[string]any{"name": strings.ReplaceAll(attempt, "/", "--"), "status": "RUNNING"})
		case strings.Contains(r.URL.Path, "/operations/"):
			instanceType, _, _ := strings.Cut(lastPathSegment(r.URL.Path), "--")
			op := map[string]any{"name": "op-1", "status": "DONE", "targetId": "1001"}
			if available, stockedOut := stockout(len(inserts), instanceType, zone); stockedOut {
				op["error"] = map[string]any{"errors": []map[string]any{{
					"code": "ZONE_RESOURCE_POOL_EXHAUSTED_WITH_DETAILS",
					"errorDetails": []map[string]any{{"errorInfo": map[string]any{
						"reason":    "resource_availability",
						"metadatas": map[string]string{"zone": zone, "zonesAvailable": available},
					}}},
				}}}
			}
			writeJSON(w, op)
		case leftover != nil && strings.HasSuffix(r.URL.Path, "/zones/"+leftoverZone+"/instances/"+leftover.Name):
			writeJSON(w, leftover)
		case strings.HasSuffix(r.URL.Path, "/aggregated/instances"):
			writeJSON(w, map[string]any{})
		default:
			http.NotFound(w, r)
		}
	}))
	useFakeCreateDependencies(p, "us-central1-a", "us-central1-b", "us-central1-c")
	return p, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(inserts)
	}
}

func zonalIT(name string, spotPrice float64, zones ...string) *cloudprovider.InstanceType {
	it := makeNonGPUIT()
	it.Name = name
	it.Offerings = nil
	it.Requirements.Add(scheduling.NewRequirement(v1alpha1.LabelInstanceLocalSsdCount, corev1.NodeSelectorOpIn, "0"))
	for _, zone := range zones {
		for capacityType, price := range map[string]float64{karpv1.CapacityTypeSpot: spotPrice, karpv1.CapacityTypeOnDemand: spotPrice * 4} {
			offering := zonalOffering(capacityType, zone)
			offering.Price = price
			it.Offerings = append(it.Offerings, offering)
		}
	}
	return it
}

func nodeClaimIn(capacityType string, zones ...string) *karpv1.NodeClaim {
	nodeClaim := spotOrOnDemandNodeClaim()
	nodeClaim.Name = "hint"
	nodeClaim.Spec.Requirements[0].Values = []string{capacityType}
	if len(zones) > 0 {
		nodeClaim.Spec.Requirements = append(nodeClaim.Spec.Requirements, karpv1.NodeSelectorRequirementWithMinValues{
			Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: zones,
		})
	}
	return nodeClaim
}

func TestCreate_RetriesTheSameTypeInAZoneWithCapacity(t *testing.T) {
	t.Parallel()

	const a, b, c = "us-central1-a", "us-central1-b", "us-central1-c"
	ctx := context.Background()

	for _, capacityType := range []string{karpv1.CapacityTypeSpot, karpv1.CapacityTypeOnDemand} {
		for _, tc := range []struct {
			name      string
			stockouts map[string]string
			zones     []string
			marked    []string
			want      []string
		}{
			{
				name:      "hinted zone",
				stockouts: map[string]string{"n2-standard-4/" + a: c},
				marked:    []string{b, c},
				want:      []string{"n2-standard-4/" + a, "n2-standard-8/" + a},
			},
			{
				name:      "zone the NodeClaim forbids",
				stockouts: map[string]string{"n2-standard-4/" + a: b + "," + c},
				zones:     []string{a},
				want:      []string{"n2-standard-4/" + a, "n2-standard-8/" + a},
			},
			{
				name:      "no hint",
				stockouts: map[string]string{"n2-standard-4/" + a: ""},
				zones:     []string{a},
				want:      []string{"n2-standard-4/" + a, "n2-standard-8/" + a},
			},
		} {
			t.Run(capacityType+"/skips/"+tc.name, func(t *testing.T) {
				t.Parallel()
				p, inserts := zoneStockoutProvider(t, tc.stockouts, "")
				for _, zone := range tc.marked {
					p.unavailableOfferings.MarkUnavailable(ctx, "test", "n2-standard-4", zone, capacityType)
					p.unavailableOfferings.MarkUnavailable(ctx, "test", "n2-standard-8", zone, capacityType)
				}
				instance, err := p.Create(ctx, imagesReadyNodeClass(), nodeClaimIn(capacityType, tc.zones...), []*cloudprovider.InstanceType{
					zonalIT("n2-standard-4", 0.05, a, b, c), zonalIT("n2-standard-8", 0.1, a, b, c),
				})
				require.NoError(t, err)
				require.Equal(t, "n2-standard-8", instance.Type)
				require.Equal(t, tc.want, inserts())
			})
		}

		for _, rejected := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/launches after %d rejected zones", capacityType, rejected), func(t *testing.T) {
				t.Parallel()
				p, inserts := newZoneStockoutProvider(t, func(attempt int, _, _ string) (string, bool) {
					return strings.Join([]string{a, b, c}, ", "), attempt <= rejected
				}, "")
				instance, err := p.Create(ctx, imagesReadyNodeClass(), nodeClaimIn(capacityType), []*cloudprovider.InstanceType{
					zonalIT("n2-standard-4", 0.05, a, b, c), zonalIT("n2-standard-8", 0.1, a, b, c),
				})
				require.NoError(t, err)
				require.Equal(t, "n2-standard-4", instance.Type)
				require.Equal(t, capacityType, instance.CapacityType)
				require.Len(t, inserts(), rejected+1)
				require.Len(t, lo.Uniq(inserts()), rejected+1, "a rejected zone must not be tried again")
				require.Equal(t, "n2-standard-4/"+instance.Location, inserts()[rejected])
			})
		}
	}
}

func TestCreate_StopsWhenEveryHintedZoneIsStockedOut(t *testing.T) {
	t.Parallel()

	const all = "us-central1-a,us-central1-b,us-central1-c"
	p, inserts := zoneStockoutProvider(t, map[string]string{
		"n2-standard-4/us-central1-a": all, "n2-standard-4/us-central1-b": all, "n2-standard-4/us-central1-c": all,
	}, "")

	_, err := p.Create(context.Background(), imagesReadyNodeClass(), nodeClaimIn(karpv1.CapacityTypeSpot), []*cloudprovider.InstanceType{
		zonalIT("n2-standard-4", 0.05, strings.Split(all, ",")...),
	})

	require.True(t, cloudprovider.IsInsufficientCapacityError(err))
	require.ElementsMatch(t, []string{"n2-standard-4/us-central1-a", "n2-standard-4/us-central1-b", "n2-standard-4/us-central1-c"}, inserts())
}

func TestCreate_HintedRetryAdoptsAVMLeftByTheRejectedInsert(t *testing.T) {
	t.Parallel()

	const a, b = "us-central1-a", "us-central1-b"
	p, inserts := zoneStockoutProvider(t, map[string]string{"n2-standard-4/" + a: b}, a)
	it := zonalIT("n2-standard-4", 0.05, a, b)
	for _, offering := range it.Offerings {
		if offering.Zone() == a {
			offering.Price /= 2
		}
	}

	instance, err := p.Create(context.Background(), imagesReadyNodeClass(), nodeClaimIn(karpv1.CapacityTypeSpot), []*cloudprovider.InstanceType{it})

	require.NoError(t, err)
	require.Equal(t, a, instance.Location)
	require.Equal(t, []string{"n2-standard-4/" + a}, inserts(), "a leftover VM must be adopted, not duplicated in the hinted zone")
}

func TestSelectZone_SpotSpreadsOverTheCheapestZones(t *testing.T) {
	t.Parallel()

	zones := []string{"us-central1-a", "us-central1-b", "us-central1-c"}
	p := &DefaultProvider{
		gkeProvider:          &fakeGKEProvider{zones: zones},
		unavailableOfferings: unavailableofferings.NewUnavailableOfferings(),
	}
	it := zonalIT("n2-standard-4", 0.05, zones...)
	for _, offering := range it.Offerings {
		if offering.Zone() == zones[2] {
			offering.Price *= 2
		}
	}

	picked := map[string]int{}
	for range 200 {
		zone, err := p.selectZone(context.Background(), nodeClaimIn(karpv1.CapacityTypeSpot), it, karpv1.CapacityTypeSpot)
		require.NoError(t, err)
		picked[zone]++
	}
	require.Contains(t, picked, zones[0])
	require.Contains(t, picked, zones[1])
	require.NotContains(t, picked, zones[2], "a more expensive zone must not be picked")
}

func TestSelectZone_SpotReturnsICEWhenNoOfferingIsCompatible(t *testing.T) {
	t.Parallel()

	p := &DefaultProvider{
		gkeProvider:          &fakeGKEProvider{zones: []string{"us-central1-a"}},
		unavailableOfferings: unavailableofferings.NewUnavailableOfferings(),
	}
	it := zonalIT("n2-standard-4", 0.05, "us-central1-a")

	zone, err := p.selectZone(context.Background(), nodeClaimIn("reserved"), it, karpv1.CapacityTypeSpot)
	require.True(t, cloudprovider.IsInsufficientCapacityError(err), "zone=%q err=%v", zone, err)
}

func TestSelectZoneWithCapacity_FollowsOnlyStockoutHints(t *testing.T) {
	t.Parallel()

	const a, b = "us-central1-a", "us-central1-b"
	p := &DefaultProvider{
		gkeProvider:          &fakeGKEProvider{zones: []string{a, b}},
		unavailableOfferings: unavailableofferings.NewUnavailableOfferings(),
	}
	it := zonalIT("n2-standard-4", 0.05, a, b)
	launchErr := func(reason string) error {
		return &insufficientCapacityError{details: insufficientCapacityDetails{structuredReason: reason, zonesAvailable: []string{b}}}
	}

	for reason, want := range map[string]string{
		"resource_availability":      b,
		"configuration_availability": "",
		"":                           "",
	} {
		t.Run("reason="+reason, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, want, p.selectZoneWithCapacity(context.Background(), nodeClaimIn(karpv1.CapacityTypeSpot), it, karpv1.CapacityTypeSpot, launchErr(reason), []string{a}))
		})
	}
}
