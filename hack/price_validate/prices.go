/*
Copyright 2026 The CloudPilot AI Authors.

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

package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/providers/pricing/instanceprice"
)

var httpClient = &http.Client{Timeout: 30 * time.Second}

type RegionEntry = instanceprice.Prices

type RegionPrices map[string]RegionEntry

type RegionAvailability map[string]map[string]bool

// ScratchDiskSizes maps machine type name to total bundled local SSD capacity in GiB.
// Entries are global (same across all regions) and only present for types with local SSD.
type ScratchDiskSizes map[string]int64

// SSDSpotRates maps region → family_lower → spot $/GiB-hour.
// The special key "all" is the generic rate for families not listed individually.
type SSDSpotRates map[string]map[string]float64

type priceFile struct {
	SavedAt  *time.Time   `json:"saved_at,omitempty"`
	Prices   RegionPrices `json:"prices"`
	SSDRates SSDSpotRates `json:"ssd_rates,omitempty"`
}

func readPriceFile(path string) (*priceFile, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var priceData priceFile
	if err := json.NewDecoder(f).Decode(&priceData); err != nil {
		return nil, fmt.Errorf("decoding %s: %w", path, err)
	}
	return &priceData, nil
}

func writePriceFile(path string, file *priceFile) error {
	data, err := json.Marshal(file)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}

func loadOrFetch(path string, noCache bool, ttl time.Duration, fetch func() (*priceFile, error)) (*priceFile, error) {
	name := filepath.Base(path)
	if !noCache {
		if cached, err := readPriceFile(path); err == nil && cached.SavedAt != nil {
			if age := time.Since(*cached.SavedAt); age < ttl {
				fmt.Printf("  %-14s using cache (%.1fh old)\n", name+":", age.Hours())
				return cached, nil
			}
		}
	}
	fetched, err := fetch()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	fetched.SavedAt = &now
	if err := writePriceFile(path, fetched); err != nil {
		return nil, fmt.Errorf("saving %s: %w", name, err)
	}
	fmt.Printf("  %-14s %d regions\n", name+":", len(fetched.Prices))
	return fetched, nil
}
