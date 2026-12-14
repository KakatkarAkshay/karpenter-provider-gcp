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

package instanceprice

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/api/cloudbilling/v1"
)

const testRegion = "us-central1"

func testSKU(description, usageType string, nanos int64, regions ...string) *cloudbilling.Sku {
	if len(regions) == 0 {
		regions = []string{testRegion}
	}
	return &cloudbilling.Sku{
		Description:    description,
		ServiceRegions: regions,
		Category:       &cloudbilling.Category{UsageType: usageType},
		PricingInfo: []*cloudbilling.PricingInfo{{
			PricingExpression: &cloudbilling.PricingExpression{
				UsageUnit:   "h",
				TieredRates: []*cloudbilling.TierRate{{UnitPrice: &cloudbilling.Money{Nanos: nanos}}},
			},
		}},
	}
}

func testUnitPrices(skus ...*cloudbilling.Sku) unitPrices {
	var parsed []unitSKU
	for _, sku := range skus {
		if s, ok := parseSKU(sku); ok {
			parsed = append(parsed, s)
		}
	}
	return regionUnitPrices(parsed, testRegion)
}

func TestUnitOf(t *testing.T) {
	tests := []struct {
		description string
		want        unit
		wantOK      bool
	}{
		{"N2 Instance Core running in Americas", unit{cpu, "n2"}, true},
		{"N2 Instance Ram running in Americas", unit{ram, "n2"}, true},
		{"Spot Preemptible N2 Instance Core running in Americas", unit{cpu, "n2"}, true},
		{"N2 Custom Instance Core running in Americas", unit{}, false},
		{"N2D AMD Instance Ram running in Americas", unit{ram, "n2d"}, true},
		{"N1 Predefined Instance Core running in Americas", unit{cpu, "n1"}, true},
		{"C4A Arm Instance Core running in Americas", unit{cpu, "c4a"}, true},
		{"Compute optimized Core running in Americas", unit{cpu, "c2"}, true},
		{"Spot Preemptible Compute optimized Instance Ram running in Dammam", unit{ram, "c2"}, true},
		{"Memory-optimized Instance Core running in Americas", unit{cpu, "m1"}, true},
		{"Memory Optimized Upgrade Premium for Memory-optimized Instance Ram running in Americas", unit{ram, "m2"}, true},
		{"M4Ultramem224 Instance Core running in Americas", unit{cpu, "m4ultramem224"}, true},
		{"Z4D-HIGHMEM-HIGHLSSD Instance Ram running in Americas", unit{ram, "z4d-highlssd"}, true},
		{"Z4D-HIGHMEM-HIGHLSSD Instance Local SSD running in Americas", unit{localSSD, "z4d-highlssd"}, true},
		{"Nvidia L4 GPU running in Americas", unit{gpu, "nvidia-l4"}, true},
		{"Nvidia L4 GPU attached to Spot Preemptible VMs running in Americas", unit{gpu, "nvidia-l4"}, true},
		{"Nvidia Tesla A100 80GB GPU running in Americas", unit{gpu, "nvidia-a100-80gb"}, true},
		{"Nvidia H100 80GB Mega GPU running in Americas", unit{gpu, "nvidia-h100-mega-80gb"}, true},
		{"Nvidia H100 80GB GPU running in Americas (DWS Defined Duration)", unit{}, false},
		{"Nvidia H100 80GB GPU running in Americas Calendar Mode", unit{}, false},
		{"Micro Instance with burstable CPU running in Americas", unit{flatRate, "f1-micro"}, true},
		{"Spot Preemptible Small Instance with 1 VCPU running in Americas", unit{flatRate, "g1-small"}, true},
		{"Spot Preemptible 1/8 vGPU no lssd running in Iowa", unit{flatRate, vGPUEighthSKUPrefix}, true},
		{"1/8 vGPU no lssd attached to DWS Defined Duration VMs running in Iowa", unit{}, false},
		{"Spot Preemptible C4 Instance Local SSD running in Americas", unit{localSSD, "c4"}, true},
		{"C4N Instance Local SSD running in Americas", unit{localSSD, "c4n"}, true},
		{"SSD backed Local Storage", unit{localSSD, ""}, true},
		{"SSD backed Local Storage attached to Spot Preemptible VMs", unit{localSSD, ""}, true},
		{"SSD backed PD Capacity", unit{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.description, func(t *testing.T) {
			got, ok := unitOf(tt.description)
			assert.Equal(t, tt.wantOK, ok)
			if ok {
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestHourlyPrice(t *testing.T) {
	sku := func(usageUnit string, units, nanos int64) *cloudbilling.Sku {
		s := testSKU("N2 Instance Core", usageOnDemand, nanos)
		s.PricingInfo[0].PricingExpression.UsageUnit = usageUnit
		s.PricingInfo[0].PricingExpression.TieredRates[0].UnitPrice.Units = units
		return s
	}
	tiered := sku("h", 0, 31611000)
	tiered.PricingInfo[0].PricingExpression.TieredRates = append(tiered.PricingInfo[0].PricingExpression.TieredRates,
		&cloudbilling.TierRate{StartUsageAmount: 100, UnitPrice: &cloudbilling.Money{Nanos: 1}})

	tests := []struct {
		name string
		sku  *cloudbilling.Sku
		want float64
	}{
		{"per hour", sku("h", 0, 31611000), 0.031611},
		{"units and nanos", sku("h", 1, 500000000), 1.5},
		{"per GiB hour", sku("GiBy.h", 0, 4237000), 0.004237},
		{"per GB hour", sku("GBy.h", 0, 4237000), 0.004237 * 1.073741824},
		{"per GiB month", sku("GiBy.mo", 0, 80000000), 0.08 / 730},
		{"base tier", tiered, 0.031611},
		{"no pricing info", &cloudbilling.Sku{}, 0},
		{"no tiers", &cloudbilling.Sku{PricingInfo: []*cloudbilling.PricingInfo{{PricingExpression: &cloudbilling.PricingExpression{}}}}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.InDelta(t, tt.want, hourlyPrice(tt.sku), 1e-12)
		})
	}
}

func TestParseSKU(t *testing.T) {
	got, ok := parseSKU(testSKU("Spot Preemptible N2 Instance Core running in Americas", usageSpot, 9500000, "us-central1", "us-east1"))
	assert.True(t, ok)
	assert.Equal(t, unitSKU{unit: unit{cpu, "n2"}, spot: true, price: 0.0095, regions: []string{"us-central1", "us-east1"}}, got)

	uncategorized := testSKU("N2 Instance Core running in Americas", usageOnDemand, 1)
	uncategorized.Category = nil
	for name, sku := range map[string]*cloudbilling.Sku{
		"commitment":     testSKU("N2 Instance Core running in Americas", "Commit1Yr", 1),
		"no category":    uncategorized,
		"unknown unit":   testSKU("Network Egress", usageOnDemand, 1),
		"free base tier": testSKU("N2 Instance Core running in Americas", usageOnDemand, 0),
	} {
		t.Run(name, func(t *testing.T) {
			_, ok := parseSKU(sku)
			assert.False(t, ok)
		})
	}
}

func TestRegionUnitPrices(t *testing.T) {
	t.Run("only the region's SKUs", func(t *testing.T) {
		prices := testUnitPrices(
			testSKU("N2 Instance Core running in Americas", usageOnDemand, 31611000),
			testSKU("Spot Preemptible N2 Instance Core running in Americas", usageSpot, 9500000),
			testSKU("N2 Instance Core running in Belgium", usageOnDemand, 99000000, "europe-west1"),
			testSKU("N2 Instance Ram running in Belgium", usageOnDemand, 9000000, "europe-west1"),
		)
		assert.Equal(t, unitPrices{{cpu, "n2"}: {onDemand: 0.031611, spot: 0.0095}}, prices)
	})

	t.Run("highest of overlapping SKUs in any order", func(t *testing.T) {
		low := []*cloudbilling.Sku{
			testSKU("N2 Instance Core running in Americas", usageOnDemand, 30000000),
			testSKU("Spot Preemptible N2 Instance Core running in Americas", usageSpot, 5000000),
			testSKU("Nvidia L4 GPU running in Americas", usageOnDemand, 500000000),
			testSKU("SSD backed Local Storage", usageOnDemand, 100000),
		}
		high := []*cloudbilling.Sku{
			testSKU("N2 Instance Core running in Iowa", usageOnDemand, 31611000),
			testSKU("Spot Preemptible N2 Instance Core running in Iowa", usageSpot, 9500000),
			testSKU("Nvidia L4 GPU running in Iowa", usageOnDemand, 560000000),
			testSKU("SSD backed Local Storage in Iowa", usageOnDemand, 110000),
		}
		want := unitPrices{
			{cpu, "n2"}:        {onDemand: 0.031611, spot: 0.0095},
			{gpu, "nvidia-l4"}: {onDemand: 0.56},
			{localSSD, ""}:     {onDemand: 0.00011},
		}
		assert.Equal(t, want, testUnitPrices(append(low, high...)...))
		assert.Equal(t, want, testUnitPrices(append(high, low...)...))
	})

	t.Run("GPU sold in the region only through reservations has no rate", func(t *testing.T) {
		prices := testUnitPrices(
			testSKU("Nvidia H100 80GB Mega GPU running in Americas Calendar Mode", usageOnDemand, 1000000000),
			testSKU("Nvidia H100 80GB Mega GPU running in Tokyo", usageOnDemand, 800000000, "asia-northeast1"),
			testSKU("Nvidia L4 GPU running in Americas", usageOnDemand, 560000000),
		)
		assert.Equal(t, unitPrices{{gpu, "nvidia-l4"}: {onDemand: 0.56}}, prices)
	})
}
