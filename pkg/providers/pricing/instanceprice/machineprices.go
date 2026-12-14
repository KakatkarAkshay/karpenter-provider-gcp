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
	"regexp"
	"strconv"
	"strings"

	"cloud.google.com/go/compute/apiv1/computepb"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/utils/localssd"
)

// Prices holds hourly on-demand and spot prices by machine type.
type Prices struct {
	OnDemand map[string]float64 `json:"on_demand,omitempty"`
	Spot     map[string]float64 `json:"spot,omitempty"`
}

type accelerator struct {
	acceleratorType string
	count           int32
}

type machineSpec struct {
	vCPUs        int32
	memoryMiB    int64
	sharedCPU    bool
	localSSDGiB  int64
	accelerators []accelerator
}

var localSSDCountRe = regexp.MustCompile(`(?i)(\d+)\s+local\s+ssd`)

func parseMachineType(mt *computepb.MachineType) (string, machineSpec, bool) {
	if mt.Name == nil || mt.GuestCpus == nil || mt.MemoryMb == nil {
		return "", machineSpec{}, false
	}
	spec := machineSpec{
		vCPUs:       mt.GetGuestCpus(),
		memoryMiB:   int64(mt.GetMemoryMb()),
		sharedCPU:   mt.GetIsSharedCpu(),
		localSSDGiB: localssd.TotalGiB(mt.GetName(), localSSDCount(mt)),
	}
	for _, a := range mt.GetAccelerators() {
		if a.GuestAcceleratorType != nil && a.GuestAcceleratorCount != nil {
			spec.accelerators = append(spec.accelerators, accelerator{a.GetGuestAcceleratorType(), a.GetGuestAcceleratorCount()})
		}
	}
	return mt.GetName(), spec, true
}

func localSSDCount(mt *computepb.MachineType) int {
	if count := mt.GetBundledLocalSsds().GetPartitionCount(); count > 0 {
		return int(count)
	}
	// Some machine types only state their bundled disks in the description, e.g. "..., 16 Local SSDs".
	if m := localSSDCountRe.FindStringSubmatch(mt.GetDescription()); m != nil {
		count, _ := strconv.Atoi(m[1])
		return count
	}
	return 0
}

func machinePrices(units unitPrices, specs map[string]machineSpec) Prices {
	prices := Prices{OnDemand: map[string]float64{}, Spot: map[string]float64{}}
	for name, spec := range specs {
		price, ok := units.machinePrice(name, spec)
		if !ok {
			continue
		}
		prices.OnDemand[name] = price.onDemand
		if price.spot > 0 {
			prices.Spot[name] = price.spot
		}
	}
	return prices
}

func (p unitPrices) machinePrice(name string, spec machineSpec) (rate, bool) {
	if unpricedMachineTypes.Has(name) {
		return rate{}, false
	}
	if eighths, ok := vGPUEighths[name]; ok {
		eighth := p[unit{flatRate, vGPUEighthSKUPrefix}]
		return rate{onDemand: eighths * eighth.onDemand, spot: eighths * eighth.spot}, eighth.onDemand > 0
	}
	vCPUs := float64(spec.vCPUs)
	if spec.sharedCPU {
		if price := p[unit{flatRate, name}]; price.onDemand > 0 {
			return price, true
		}
		billed, ok := sharedCoreBilledVCPUs[name]
		if !ok {
			return rate{}, false
		}
		vCPUs = billed
	}
	ramGiB := float64(spec.memoryMiB) / 1024

	family := billingFamily(name)
	core, coreSpot, ok := p.coreCost(family, vCPUs, ramGiB)
	if !ok {
		return rate{}, false
	}
	var premium rate
	if base, isUpgrade := upgradePremiumBase[family]; isUpgrade {
		premium = core
		if core, coreSpot, ok = p.coreCost(base, vCPUs, ramGiB); !ok {
			return rate{}, false
		}
	}
	gpus, ok := p.gpuCost(spec.accelerators)
	if !ok {
		return rate{}, false
	}
	ssd := p.localSSDRate(name, family)
	ssdGiB := float64(spec.localSSDGiB)

	price := rate{onDemand: core.onDemand + premium.onDemand + gpus.onDemand + ssdGiB*ssd.onDemand}
	// Without both Spot CPU and RAM SKUs the price list has no Spot price for the type.
	if coreSpot {
		price.spot = core.spot + premium.spot + gpus.spot + ssdGiB*ssd.spot
	}
	return price, true
}

func billingFamily(machineType string) string {
	if family, ok := matchPrefix(machineType, billingFamilyOverrides); ok {
		return family
	}
	family, _, _ := strings.Cut(machineType, "-")
	// Z4D rates depend on the local SSD tier, which ends the machine type name before any -metal.
	if family == "z4d" {
		name := strings.TrimSuffix(machineType, "-metal")
		return family + "-" + name[strings.LastIndex(name, "-")+1:]
	}
	return family
}

// coreCost reports whether the family has both CPU and RAM rates, and whether it has both Spot rates.
func (p unitPrices) coreCost(family string, vCPUs, ramGiB float64) (cost rate, hasSpot, ok bool) {
	cpuRate, ramRate := p[unit{cpu, family}], p[unit{ram, family}]
	if cpuRate.onDemand == 0 || ramRate.onDemand == 0 {
		return rate{}, false, false
	}
	cost = rate{
		onDemand: vCPUs*cpuRate.onDemand + ramGiB*ramRate.onDemand,
		spot:     vCPUs*cpuRate.spot + ramGiB*ramRate.spot,
	}
	return cost, cpuRate.spot > 0 && ramRate.spot > 0, true
}

func (p unitPrices) gpuCost(accelerators []accelerator) (rate, bool) {
	var cost rate
	for _, a := range accelerators {
		r := p[unit{gpu, a.acceleratorType}].spotOrOnDemand()
		if r.onDemand == 0 {
			return rate{}, false
		}
		count := float64(a.count)
		cost.onDemand += count * r.onDemand
		cost.spot += count * r.spot
	}
	return cost, true
}

func (p unitPrices) localSSDRate(machineType, family string) rate {
	r, ok := p[unit{localSSD, family}]
	if !ok && (!strings.HasSuffix(machineType, "-lssd") || genericLocalSSDFamilies.Has(family)) {
		r = p[unit{localSSD, ""}]
	}
	return r.spotOrOnDemand()
}

// spotOrOnDemand prices a GPU or disk without a Spot SKU at its on-demand rate
// on Spot VMs, since it is still billed there.
func (r rate) spotOrOnDemand() rate {
	if r.spot == 0 {
		r.spot = r.onDemand
	}
	return r
}
