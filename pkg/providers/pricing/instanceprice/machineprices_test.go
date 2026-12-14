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
	"strings"
	"testing"

	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
)

func TestMachinePrice(t *testing.T) {
	units := unitPrices{
		{cpu, "n2"}:                     {onDemand: 0.5, spot: 0.15},
		{ram, "n2"}:                     {onDemand: 0.1, spot: 0.03},
		{cpu, "e2"}:                     {onDemand: 1, spot: 0.3},
		{ram, "e2"}:                     {onDemand: 0.2, spot: 0.06},
		{flatRate, "f1-micro"}:          {onDemand: 0.0076, spot: 0.0021},
		{flatRate, vGPUEighthSKUPrefix}: {onDemand: 0.64688, spot: 0.2565},
		{cpu, "h3"}:                     {onDemand: 0.04},
		{ram, "h3"}:                     {onDemand: 0.005},
		{cpu, "m1"}:                     {onDemand: 0.03, spot: 0.01},
		{ram, "m1"}:                     {onDemand: 0.004, spot: 0.001},
		{cpu, "m2"}:                     {onDemand: 0.01, spot: 0.002},
		{ram, "m2"}:                     {onDemand: 0.001, spot: 0.0005},
		{cpu, "g4"}:                     {onDemand: 0.0489, spot: 0.00978},
		{ram, "g4"}:                     {onDemand: 0.00587, spot: 0.001176},
		{gpu, "nvidia-rtx-pro-6000"}:    {onDemand: 1.09565, spot: 0.2191},
		{cpu, "a2"}:                     {onDemand: 0.03, spot: 0.01},
		{ram, "a2"}:                     {onDemand: 0.004, spot: 0.001},
		{gpu, "nvidia-tesla-a100"}:      {onDemand: 3},
		{cpu, "a3plus"}:                 {onDemand: 0.05, spot: 0.01},
		{ram, "a3plus"}:                 {onDemand: 0.006, spot: 0.001},
		{gpu, "nvidia-h100-mega-80gb"}:  {onDemand: 1, spot: 0.5},
		{cpu, "c3"}:                     {onDemand: 0.04, spot: 0.01},
		{ram, "c3"}:                     {onDemand: 0.005, spot: 0.001},
		{cpu, "c4"}:                     {onDemand: 0.04, spot: 0.01},
		{ram, "c4"}:                     {onDemand: 0.005, spot: 0.001},
		{cpu, "c4d"}:                    {onDemand: 0.04, spot: 0.01},
		{ram, "c4d"}:                    {onDemand: 0.005, spot: 0.001},
		{localSSD, "c4"}:                {onDemand: 0.0002, spot: 0.0001},
		{localSSD, ""}:                  {onDemand: 0.0001},
		{cpu, "z4d-highlssd"}:           {onDemand: 0.06},
		{ram, "z4d-highlssd"}:           {onDemand: 0.008},
		{localSSD, "z4d-highlssd"}:      {onDemand: 0.00005},
		{cpu, "z4d-standardlssd"}:       {onDemand: 0.05},
		{ram, "z4d-standardlssd"}:       {onDemand: 0.007},
		{localSSD, "z4d-standardlssd"}:  {onDemand: 0.00004},
	}
	gpus := func(acceleratorType string, count int32) []accelerator {
		return []accelerator{{acceleratorType, count}}
	}

	tests := []struct {
		name         string
		spec         machineSpec
		wantOnDemand float64
		wantSpot     float64
	}{
		{"n2-standard-2", machineSpec{vCPUs: 2, memoryMiB: 8192}, 1.8, 0.54},
		{"n2-custom-4-16384", machineSpec{vCPUs: 4, memoryMiB: 16384}, 3.6, 1.08},
		{"e2-micro", machineSpec{vCPUs: 2, memoryMiB: 1024, sharedCPU: true}, 0.45, 0.135},
		{"f1-micro", machineSpec{vCPUs: 1, memoryMiB: 614, sharedCPU: true}, 0.0076, 0.0021},
		{"h3-standard-88", machineSpec{vCPUs: 88, memoryMiB: 360448}, 5.28, 0},
		{"m1-megamem-96", machineSpec{vCPUs: 96, memoryMiB: 1024 * 1024}, 6.976, 1.984},
		{"m2-megamem-416", machineSpec{vCPUs: 416, memoryMiB: 1024 * 1024}, 21.76, 6.528},
		{"g4-standard-6", machineSpec{vCPUs: 6, memoryMiB: 22528, accelerators: gpus("nvidia-rtx-pro-6000", 1)}, 0.64688, 0.2565},
		{"g4-standard-24", machineSpec{vCPUs: 24, memoryMiB: 92160, accelerators: gpus("nvidia-rtx-pro-6000", 1)}, 2.58752, 1.026},
		{"g4-standard-48", machineSpec{vCPUs: 48, memoryMiB: 184320, accelerators: gpus("nvidia-rtx-pro-6000", 1)}, 4.49945, 0.90022},
		{"a2-highgpu-2g", machineSpec{vCPUs: 24, memoryMiB: 174080, accelerators: gpus("nvidia-tesla-a100", 2)}, 7.4, 6.41},
		{"a3-megagpu-8g", machineSpec{vCPUs: 208, memoryMiB: 1949696, accelerators: gpus("nvidia-h100-mega-80gb", 8)}, 29.824, 7.984},
		{"n2-standard-2 with local SSD", machineSpec{vCPUs: 2, memoryMiB: 8192, localSSDGiB: 375}, 1.8375, 0.5775},
		{"c3-standard-8-lssd", machineSpec{vCPUs: 8, memoryMiB: 32768, localSSDGiB: 750}, 0.555, 0.187},
		{"c4-standard-8-lssd", machineSpec{vCPUs: 8, memoryMiB: 30720, localSSDGiB: 375}, 0.545, 0.1475},
		{"c4d-standard-8-lssd", machineSpec{vCPUs: 8, memoryMiB: 31744, localSSDGiB: 375}, 0.475, 0.111},
		{"z4d-highmem-8-highlssd", machineSpec{vCPUs: 8, memoryMiB: 64512, localSSDGiB: 3500}, 1.159, 0},
		{"z4d-highmem-16-standardlssd", machineSpec{vCPUs: 16, memoryMiB: 129024, localSSDGiB: 3500}, 1.822, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name, _, _ := strings.Cut(tt.name, " ")
			price, ok := units.machinePrice(name, tt.spec)
			assert.True(t, ok)
			assert.InDelta(t, tt.wantOnDemand, price.onDemand, 1e-9)
			assert.InDelta(t, tt.wantSpot, price.spot, 1e-9)
		})
	}

	for name, spec := range map[string]machineSpec{
		"x9-standard-4":   {vCPUs: 4, memoryMiB: 16384},
		"n1-ultramem-40":  {vCPUs: 40, memoryMiB: 984064},
		"g1-small":        {vCPUs: 1, memoryMiB: 1740, sharedCPU: true},
		"m2-ultramemx-96": {vCPUs: 96, memoryMiB: 1024},
		"a2-highgpu-1g":   {vCPUs: 12, memoryMiB: 87040, accelerators: gpus("nvidia-unknown", 1)},
	} {
		t.Run(name+" is not priced", func(t *testing.T) {
			_, ok := units.machinePrice(name, spec)
			assert.False(t, ok)
		})
	}

	t.Run("family local SSD rate replaces the generic one", func(t *testing.T) {
		c4n := unitPrices{
			{cpu, "c4n"}:   {onDemand: 0.04, spot: 0.01},
			{ram, "c4n"}:   {onDemand: 0.005, spot: 0.001},
			{localSSD, ""}: {onDemand: 0.0001, spot: 0.00006},
		}
		spec := machineSpec{vCPUs: 8, memoryMiB: 32768, localSSDGiB: 375}
		price, _ := c4n.machinePrice("c4n-standard-8-lssd", spec)
		assert.InDelta(t, 0.5175, price.onDemand, 1e-9)
		assert.InDelta(t, 0.1345, price.spot, 1e-9)

		c4n[unit{localSSD, "c4n"}] = rate{onDemand: 0.0002, spot: 0.00014}
		price, _ = c4n.machinePrice("c4n-standard-8-lssd", spec)
		assert.InDelta(t, 0.555, price.onDemand, 1e-9)
		assert.InDelta(t, 0.1645, price.spot, 1e-9)
	})

	t.Run("upgrade premium alone is not a price", func(t *testing.T) {
		_, ok := unitPrices{{cpu, "m2"}: {onDemand: 0.01}}.machinePrice("m2-megamem-416", machineSpec{vCPUs: 416, memoryMiB: 1024})
		assert.False(t, ok)
	})
}

func TestMachinePrices(t *testing.T) {
	units := unitPrices{
		{cpu, "n2"}: {onDemand: 0.5, spot: 0.15},
		{ram, "n2"}: {onDemand: 0.1, spot: 0.03},
		{cpu, "h3"}: {onDemand: 0.04},
		{ram, "h3"}: {onDemand: 0.01},
	}
	prices := machinePrices(units, map[string]machineSpec{
		"n2-standard-2":  {vCPUs: 2, memoryMiB: 8192},
		"h3-standard-88": {vCPUs: 88, memoryMiB: 0},
		"x9-standard-4":  {vCPUs: 4, memoryMiB: 16384},
	})
	assert.InDeltaMapValues(t, map[string]float64{"n2-standard-2": 1.8, "h3-standard-88": 3.52}, prices.OnDemand, 1e-9)
	assert.InDeltaMapValues(t, map[string]float64{"n2-standard-2": 0.54}, prices.Spot, 1e-9)
}

func TestBillingFamily(t *testing.T) {
	for machineType, want := range map[string]string{
		"n2-standard-8":                      "n2",
		"n2d-standard-8":                     "n2d",
		"a3-highgpu-8g":                      "a3",
		"a3-megagpu-8g":                      "a3plus",
		"a3-ultragpu-8g-nolssd":              "a3ultra",
		"m4-ultramem-112":                    "m4",
		"m4-ultramem-224":                    "m4ultramem224",
		"z4d-highmem-8-highlssd":             "z4d-highlssd",
		"z4d-highmem-192-standardlssd":       "z4d-standardlssd",
		"z4d-highmem-384-standardlssd-metal": "z4d-standardlssd",
		"h4d-megamem-192-lssd":               "h4dmegamem192",
		"z4m-highmem-192-metal":              "z4m",
	} {
		assert.Equal(t, want, billingFamily(machineType), machineType)
	}
}

func TestParseMachineType(t *testing.T) {
	tests := []struct {
		name string
		mt   *computepb.MachineType
		want machineSpec
	}{
		{
			name: "plain",
			mt:   &computepb.MachineType{Name: lo.ToPtr("n2-standard-2"), GuestCpus: lo.ToPtr[int32](2), MemoryMb: lo.ToPtr[int32](8192)},
			want: machineSpec{vCPUs: 2, memoryMiB: 8192},
		},
		{
			name: "shared core",
			mt:   &computepb.MachineType{Name: lo.ToPtr("e2-micro"), GuestCpus: lo.ToPtr[int32](2), MemoryMb: lo.ToPtr[int32](1024), IsSharedCpu: lo.ToPtr(true)},
			want: machineSpec{vCPUs: 2, memoryMiB: 1024, sharedCPU: true},
		},
		{
			name: "bundled local SSDs",
			mt: &computepb.MachineType{
				Name: lo.ToPtr("z3-highmem-88-highlssd"), GuestCpus: lo.ToPtr[int32](88), MemoryMb: lo.ToPtr[int32](720896),
				BundledLocalSsds: &computepb.BundledLocalSsds{PartitionCount: lo.ToPtr[int32](12)},
			},
			want: machineSpec{vCPUs: 88, memoryMiB: 720896, localSSDGiB: 36000},
		},
		{
			name: "local SSDs and GPUs in the description",
			mt: &computepb.MachineType{
				Name: lo.ToPtr("a3-highgpu-8g"), GuestCpus: lo.ToPtr[int32](208), MemoryMb: lo.ToPtr[int32](1916928),
				Description:  lo.ToPtr("208 vCPUs, 1872 GB RAM, 8 NVIDIA H100, 16 Local SSDs"),
				Accelerators: []*computepb.Accelerators{{GuestAcceleratorType: lo.ToPtr("nvidia-h100-80gb"), GuestAcceleratorCount: lo.ToPtr[int32](8)}},
			},
			want: machineSpec{vCPUs: 208, memoryMiB: 1916928, localSSDGiB: 6000, accelerators: []accelerator{{"nvidia-h100-80gb", 8}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name, got, ok := parseMachineType(tt.mt)
			assert.True(t, ok)
			assert.Equal(t, tt.mt.GetName(), name)
			assert.Equal(t, tt.want, got)
		})
	}

	_, _, ok := parseMachineType(&computepb.MachineType{Name: lo.ToPtr("n2-standard-2")})
	assert.False(t, ok)
}
