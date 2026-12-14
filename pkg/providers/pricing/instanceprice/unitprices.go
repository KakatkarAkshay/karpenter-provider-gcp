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
	"slices"
	"strings"

	"google.golang.org/api/cloudbilling/v1"
)

const (
	usageOnDemand = "OnDemand"
	usageSpot     = "Preemptible"

	spotSKUPrefix = "Spot Preemptible "

	// Machine types report memory in GiB, so a price per GB is converted to one per GiB.
	gbPerGiB      = 1.073741824
	hoursPerMonth = 730
)

type component int

const (
	cpu component = iota
	ram
	gpu
	localSSD
	flatRate
)

// unit is something a machine type is billed for: a family's vCPU or GiB of
// RAM, a GPU of an accelerator type, a GiB of local SSD of a family (generic
// when name is empty), or a whole instance of a flat-rate machine type.
type unit struct {
	component component //nolint:unused // read only as part of a map key
	name      string    //nolint:unused // read only as part of a map key
}

// rate is an hourly price in USD. A zero field means no price is known.
type rate struct {
	onDemand float64
	spot     float64
}

func (r *rate) of(spot bool) *float64 {
	if spot {
		return &r.spot
	}
	return &r.onDemand
}

type unitSKU struct {
	unit    unit
	spot    bool
	price   float64
	regions []string
}

type unitPrices map[unit]rate

func parseSKU(sku *cloudbilling.Sku) (unitSKU, bool) {
	if sku.Category == nil || (sku.Category.UsageType != usageOnDemand && sku.Category.UsageType != usageSpot) {
		return unitSKU{}, false
	}
	u, ok := unitOf(sku.Description)
	if !ok {
		return unitSKU{}, false
	}
	price := hourlyPrice(sku)
	if price == 0 {
		return unitSKU{}, false
	}
	return unitSKU{
		unit:    u,
		spot:    sku.Category.UsageType == usageSpot,
		price:   price,
		regions: sku.ServiceRegions,
	}, true
}

func unitOf(description string) (unit, bool) {
	description = strings.TrimPrefix(description, spotSKUPrefix)
	if u, ok := familyUnit(description); ok {
		return u, true
	}
	committed := slices.ContainsFunc(committedGPUSKUMarkers, func(marker string) bool {
		return strings.Contains(description, marker)
	})
	if name, ok := matchPrefix(description, gpuSKUPrefixes); ok {
		return unit{gpu, name}, !committed
	}
	if strings.HasPrefix(description, vGPUEighthSKUPrefix) {
		return unit{flatRate, vGPUEighthSKUPrefix}, !committed
	}
	if name, ok := matchPrefix(description, flatRateSKUPrefixes); ok {
		return unit{flatRate, name}, true
	}
	if name, ok := matchPrefix(description, familyLocalSSDSKUPrefixes); ok {
		return unit{localSSD, name}, true
	}
	if strings.HasPrefix(description, genericLocalSSDSKUPrefix) {
		return unit{localSSD, ""}, true
	}
	return unit{}, false
}

func familyUnit(description string) (unit, bool) {
	for _, family := range familySKUPrefixes {
		rest, ok := strings.CutPrefix(description, family.prefix)
		switch {
		case !ok:
		case strings.HasPrefix(rest, " Core"):
			return unit{cpu, family.name}, true
		case strings.HasPrefix(rest, " Ram"):
			return unit{ram, family.name}, true
		}
	}
	return unit{}, false
}

// hourlyPrice returns the SKU's list price per vCPU, GiB, GPU or instance hour, or 0 if it has none.
func hourlyPrice(sku *cloudbilling.Sku) float64 {
	if len(sku.PricingInfo) == 0 {
		return 0
	}
	expression := sku.PricingInfo[0].PricingExpression
	if expression == nil || len(expression.TieredRates) == 0 || expression.TieredRates[0].UnitPrice == nil {
		return 0
	}
	// Tiers are sorted by the usage they start at, so the first is the base rate.
	money := expression.TieredRates[0].UnitPrice
	price := float64(money.Units) + float64(money.Nanos)/1e9
	switch expression.UsageUnit {
	case "GBy.h":
		return price * gbPerGiB
	case "GiBy.mo":
		return price / hoursPerMonth
	}
	return price
}

// regionUnitPrices keeps the highest rate where SKUs of a unit overlap, as the
// catalog's M1 and M2 SKUs do in some regions, so no price is below a list price.
func regionUnitPrices(skus []unitSKU, region string) unitPrices {
	prices := unitPrices{}
	for _, sku := range skus {
		if slices.Contains(sku.regions, region) {
			r := prices[sku.unit]
			*r.of(sku.spot) = max(*r.of(sku.spot), sku.price)
			prices[sku.unit] = r
		}
	}
	return prices
}
