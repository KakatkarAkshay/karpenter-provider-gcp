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

	"k8s.io/apimachinery/pkg/util/sets"
)

type namedPrefix struct {
	prefix string
	name   string
}

func matchPrefix(s string, table []namedPrefix) (string, bool) {
	for _, e := range table {
		if strings.HasPrefix(s, e.prefix) {
			return e.name, true
		}
	}
	return "", false
}

// A family's CPU SKUs are described as "<prefix> Core ..." and its RAM SKUs as "<prefix> Ram ...".
//
// Source: https://github.com/Cyclenerd/google-cloud-pricing-cost-calculator/blob/master/build/mapping.csv
var familySKUPrefixes = []namedPrefix{
	{"E2 Instance", "e2"},
	{"N1 Predefined Instance", "n1"},
	{"N2 Instance", "n2"},
	{"N2D AMD Instance", "n2d"},
	{"N4 Instance", "n4"},
	{"N4D Instance", "n4d"},
	{"N4A Instance", "n4a"},
	{"T2A Arm Instance", "t2a"},
	{"T2D AMD Instance", "t2d"},
	// Some regions name the C2 SKUs with "Instance", others without.
	{"Compute optimized", "c2"},
	{"Compute optimized Instance", "c2"},
	{"C2D AMD Instance", "c2d"},
	{"C3 Instance", "c3"},
	{"C3D Instance", "c3d"},
	{"C4 Instance", "c4"},
	{"C4D Instance", "c4d"},
	{"C4A Arm Instance", "c4a"},
	{"C4N Instance", "c4n"},
	{"Memory-optimized Instance", "m1"},
	{"Memory Optimized Upgrade Premium for Memory-optimized Instance", "m2"},
	{"M3 Memory-optimized Instance", "m3"},
	{"M4 Instance", "m4"},
	{"M4Ultramem224 Instance", "m4ultramem224"},
	{"A2 Instance", "a2"},
	{"A3 Instance", "a3"},
	{"A3Plus Instance", "a3plus"},
	{"A3Ultra Instance", "a3ultra"},
	{"G2 Instance", "g2"},
	{"G4 Instance", "g4"},
	{"H3 Instance", "h3"},
	{"H4D Instance", "h4d"},
	{"H4D-Megamem-192 Instance", "h4dmegamem192"},
	{"Z3 Instance", "z3"},
	{"Z4D-HIGHMEM-HIGHLSSD Instance", "z4d-highlssd"},
	{"Z4D-HIGHMEM-STANDARDLSSD Instance", "z4d-standardlssd"},
	{"Z4M Instance", "z4m"},
}

// M2 is billed at the M1 rates plus an upgrade premium, which is what the M2 SKUs price.
var upgradePremiumBase = map[string]string{"m2": "m1"}

// Machine types billed under a family other than the one their name starts with.
var billingFamilyOverrides = []namedPrefix{
	{"a3-megagpu", "a3plus"},
	{"a3-plus", "a3plus"},
	{"a3-ultra", "a3ultra"},
	{"h4d-megamem-192", "h4dmegamem192"},
	{"m4-ultramem-224", "m4ultramem224"},
}

// Names are GCE accelerator types, as reported by MachineType.Accelerators.
var gpuSKUPrefixes = []namedPrefix{
	{"Nvidia Tesla A100 GPU", "nvidia-tesla-a100"},
	{"Nvidia Tesla A100 80GB GPU", "nvidia-a100-80gb"},
	{"Nvidia H100 80GB GPU", "nvidia-h100-80gb"},
	{"Nvidia H100 80GB Mega GPU", "nvidia-h100-mega-80gb"},
	{"Nvidia H100 80GB Plus GPU", "nvidia-h100-plus-80gb"},
	{"H200 141GB GPU", "nvidia-h200-141gb"},
	{"Nvidia L4 GPU", "nvidia-l4"},
	{"RTX 6000 96GB", "nvidia-rtx-pro-6000"},
	{"Nvidia Tesla T4 GPU", "nvidia-tesla-t4"},
	{"Nvidia Tesla V100 GPU", "nvidia-tesla-v100"},
	{"Nvidia Tesla P100 GPU", "nvidia-tesla-p100"},
	{"Nvidia Tesla P4 GPU", "nvidia-tesla-p4"},
	{"Nvidia Tesla K80 GPU", "nvidia-tesla-k80"},
}

// Commitment and reservation GPU SKUs share the on-demand description prefix.
var committedGPUSKUMarkers = []string{"DWS", "Calendar Mode", "Reserved"}

// The G4 sizes below 48 vCPUs share one physical GPU. The Compute API reports
// one whole GPU for each of them, but each is billed per eighth of a GPU, its
// vCPUs and RAM included.
//
// Source: https://cloud.google.com/compute/docs/gpus/g4-vms#machine_type_gpu_table
const vGPUEighthSKUPrefix = "1/8 vGPU no lssd"

var vGPUEighths = map[string]float64{
	"g4-standard-6":  1,
	"g4-standard-12": 2,
	"g4-standard-24": 4,
}

const genericLocalSSDSKUPrefix = "SSD backed Local Storage"

var familyLocalSSDSKUPrefixes = []namedPrefix{
	{"C4 Instance Local SSD", "c4"},
	{"C4A Instance Local SSD", "c4a"},
	{"C4D Instance Local SSD", "c4d"},
	{"C4N Instance Local SSD", "c4n"},
	{"H4D Instance Local SSD", "h4d"},
	{"H4D-Megamem-192 Instance Local SSD", "h4dmegamem192"},
	{"Z4D-HIGHMEM-HIGHLSSD Instance Local SSD", "z4d-highlssd"},
	{"Z4D-HIGHMEM-STANDARDLSSD Instance Local SSD", "z4d-standardlssd"},
	{"Z4M Instance Local SSD", "z4m"},
}

// Families whose -lssd machine types are billed for local SSD at the generic
// rate where the region has no local SSD SKU of the family. For any other family,
// such a machine type has the disks included in its CPU and RAM rates.
//
// Source: https://github.com/Cyclenerd/google-cloud-pricing-cost-calculator/pull/465
var genericLocalSSDFamilies = sets.New("c3", "c3d", "c4n")

// Legacy shared-core machine types billed at a flat rate per instance.
var flatRateSKUPrefixes = []namedPrefix{
	{"Micro Instance with burstable CPU", "f1-micro"},
	{"Small Instance with 1 VCPU", "g1-small"},
}

// E2 shared-core machine types are billed for a fraction of the two vCPUs the Compute API reports.
//
// Source: https://cloud.google.com/compute/vm-instance-pricing#sharedcore
var sharedCoreBilledVCPUs = map[string]float64{
	"e2-micro":  0.25,
	"e2-small":  0.5,
	"e2-medium": 1,
}

// Machine types the Compute API still lists but that cannot be priced from their name.
var unpricedMachineTypes = sets.New(
	// Renamed to z3-highmem-88-highlssd and z3-highmem-176-standardlssd.
	"z3-highmem-88",
	"z3-highmem-176",
	// Legacy names of M1 machine types: they are billed at M1 rates, not N1.
	"n1-megamem-96",
	"n1-ultramem-40",
	"n1-ultramem-80",
	"n1-ultramem-160",
	// Undocumented M2 variants.
	"m2-ultramem2x-96",
	"m2-ultramemx-96",
)
