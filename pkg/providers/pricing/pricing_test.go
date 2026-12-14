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

package pricing_test

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"os"
	"slices"
	"testing"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/pricing"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/pricing/instanceprice"
)

const (
	fakeOnDemandPrice = 0.100
	fakeSpotPrice     = 0.030
)

type fakePricingClient struct{}

func (f *fakePricingClient) FetchRegionPrices(_ context.Context, _ string) (instanceprice.Prices, error) {
	od := make(map[string]float64, len(testInstanceTypes))
	spot := make(map[string]float64, len(testInstanceTypes))
	for _, it := range testInstanceTypes {
		od[it] = fakeOnDemandPrice
		spot[it] = fakeSpotPrice
	}
	return instanceprice.Prices{OnDemand: od, Spot: spot}, nil
}

var (
	testRegion        = "europe-west4"
	testInstanceTypes = []string{
		"e2-standard-32",
		"n2-standard-16",
		"c2-standard-8",
		"m1-ultramem-40",
		"a2-highgpu-1g",
	}
)

func TestDefaultProvider_LivenessProbe(t *testing.T) {
	provider, err := pricing.NewDefaultProvider(context.Background(), nil, testRegion)
	if err != nil {
		t.Errorf("NewDefaultProvider failed: %v", err)
	}

	if err := provider.LivenessProbe(&http.Request{}); err != nil {
		t.Errorf("LivenessProbe failed: %v", err)
	}
}

func TestDefaultProvider_InitialPrices(t *testing.T) {
	// Initialize the provider with europe-west4 region
	provider, err := pricing.NewDefaultProvider(context.Background(), nil, testRegion)
	if err != nil {
		t.Errorf("NewDefaultProvider failed: %v", err)
	}

	// Get all instance types
	instanceTypes := provider.InstanceTypes()
	if len(instanceTypes) == 0 {
		t.Fatal("No instance types found")
	}

	// Test getting ondemand prices for various instance types
	for _, instanceType := range testInstanceTypes {
		_, found := provider.OnDemandPrice(instanceType)
		if !found {
			t.Errorf("Failed to find on-demand price for %s", instanceType)
			continue
		}
	}

	// Initial spot prices are the embedded ones, not the on-demand fallback.
	embedded := embeddedPrices(t)
	for _, instanceType := range testInstanceTypes {
		onDemandPrice, _ := provider.OnDemandPrice(instanceType)
		want, ok := embedded.Spot[instanceType]
		if !ok || want == onDemandPrice*pricing.SpotFallbackRatio {
			t.Fatalf("test needs an embedded spot price for %s that differs from the fallback", instanceType)
		}
		if got, _ := provider.SpotPrice(instanceType, "europe-west4-a"); got != want {
			t.Errorf("spot price for %s = %f, want embedded %f", instanceType, got, want)
		}
	}

	// Test getting price for a non-existent instance type
	_, found := provider.OnDemandPrice("non-existent-type")
	if found {
		t.Error("Expected to not find price for non-existent instance type")
	}

	_, found = provider.SpotPrice("non-existent-type", "europe-west4-a")
	if found {
		t.Error("Expected to not find spot price for non-existent instance type")
	}
}

func TestDefaultProvider_OnDemandPrice(t *testing.T) {
	provider, err := pricing.NewDefaultProvider(context.Background(), &fakePricingClient{}, testRegion)
	if err != nil {
		t.Errorf("NewDefaultProvider failed: %v", err)
	}

	// Test price update
	if err := provider.UpdatePrices(context.Background()); err != nil {
		t.Fatalf("Failed to update on-demand pricing: %v", err)
	}

	// Test getting prices for various instance types
	for _, instanceType := range testInstanceTypes {
		onDemandPrice, found := provider.OnDemandPrice(instanceType)
		if !found {
			t.Errorf("Failed to find on-demand price for %s", instanceType)
			continue
		}
		if onDemandPrice != fakeOnDemandPrice {
			t.Errorf("Expected on-demand price %f for %s, got %f", fakeOnDemandPrice, instanceType, onDemandPrice)
		}

		spotPrice, found := provider.SpotPrice(instanceType, "europe-west4-a")
		if !found {
			t.Errorf("Failed to find spot price for %s", instanceType)
			continue
		}
		if spotPrice != fakeSpotPrice {
			t.Errorf("Expected spot price %f for %s, got %f", fakeSpotPrice, instanceType, spotPrice)
		}
	}
}

func TestDefaultProvider_InstanceTypes(t *testing.T) {
	provider, err := pricing.NewDefaultProvider(context.Background(), &fakePricingClient{}, testRegion)
	if err != nil {
		t.Errorf("NewDefaultProvider failed: %v", err)
	}

	// Updating prices to retrieve instance types from runtime prices
	if err := provider.UpdatePrices(context.Background()); err != nil {
		t.Fatalf("Failed to update on-demand pricing: %v", err)
	}

	// Get all instance types
	instanceTypes := provider.InstanceTypes()
	if len(instanceTypes) == 0 {
		t.Fatal("No instance types found")
	}

	// Check if all test instance types are in the list
	for _, testInstanceType := range testInstanceTypes {
		if !slices.Contains(instanceTypes, testInstanceType) {
			t.Errorf("%s not found in instance types list", testInstanceType)
		}
	}
}

func embeddedPrices(t *testing.T) instanceprice.Prices {
	t.Helper()
	raw, err := os.ReadFile("initial-prices.json")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Prices map[string]instanceprice.Prices `json:"prices"`
	}
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatal(err)
	}
	return file.Prices[testRegion]
}

type onDemandOnlyPricingClient struct{}

func (onDemandOnlyPricingClient) FetchRegionPrices(_ context.Context, _ string) (instanceprice.Prices, error) {
	return instanceprice.Prices{OnDemand: map[string]float64{"n2-standard-2": fakeOnDemandPrice}}, nil
}

func TestDefaultProvider_SpotPriceFallback(t *testing.T) {
	provider, err := pricing.NewDefaultProvider(context.Background(), onDemandOnlyPricingClient{}, testRegion)
	if err != nil {
		t.Fatalf("NewDefaultProvider failed: %v", err)
	}
	if err := provider.UpdatePrices(context.Background()); err != nil {
		t.Fatalf("UpdatePrices failed: %v", err)
	}
	got, ok := provider.SpotPrice("n2-standard-2", "europe-west4-a")
	if want := fakeOnDemandPrice * pricing.SpotFallbackRatio; !ok || math.Abs(got-want) > 1e-12 {
		t.Errorf("spot price = %f, %v; want fallback %f", got, ok, want)
	}
}
