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

// Package instanceprice computes hourly machine type prices from the Cloud
// Billing Catalog API's Compute Engine SKUs and the Compute Engine API's
// machine type shapes.
package instanceprice

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	compute "cloud.google.com/go/compute/apiv1"
	"cloud.google.com/go/compute/apiv1/computepb"
	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/cloudbilling/v1"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	htransport "google.golang.org/api/transport/http"
)

const computeEngineService = "services/6F81-5844-456A"

// requestTimeout bounds each API request. A context deadline cannot: the Compute
// client does not attach the context to AggregatedList requests.
const requestTimeout = 2 * time.Minute

type Client struct {
	projectID    string
	billing      *cloudbilling.APIService
	machineTypes *compute.MachineTypesClient
}

// New creates a Client that reads machine types from projectID.
func New(ctx context.Context, projectID string) (*Client, error) {
	return newClient(ctx, projectID, requestTimeout, option.WithScopes("https://www.googleapis.com/auth/cloud-platform"))
}

func newClient(ctx context.Context, projectID string, timeout time.Duration, opts ...option.ClientOption) (*Client, error) {
	httpClient, _, err := htransport.NewClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("creating HTTP client: %w", err)
	}
	httpClient.Timeout = timeout
	opts = append(opts, option.WithHTTPClient(httpClient))
	billing, err := cloudbilling.NewService(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("creating billing service: %w", err)
	}
	machineTypes, err := compute.NewMachineTypesRESTClient(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("creating machine types client: %w", err)
	}
	return &Client{projectID: projectID, billing: billing, machineTypes: machineTypes}, nil
}

func (c *Client) Close() error {
	return c.machineTypes.Close()
}

// FetchRegionPrices returns the prices of every machine type available in region.
func (c *Client) FetchRegionPrices(ctx context.Context, region string) (Prices, error) {
	prices, err := c.fetchPrices(ctx, fmt.Sprintf("(zone eq .*%s-[a-z])", regexp.QuoteMeta(region)))
	return prices[region], err
}

// FetchAllPrices returns the prices of every machine type by region.
func (c *Client) FetchAllPrices(ctx context.Context) (map[string]Prices, error) {
	return c.fetchPrices(ctx, "")
}

func (c *Client) fetchPrices(ctx context.Context, zoneFilter string) (map[string]Prices, error) {
	g, gctx := errgroup.WithContext(ctx)
	var skus []unitSKU
	g.Go(func() (err error) {
		skus, err = c.fetchSKUs(gctx)
		return err
	})
	var specs map[string]map[string]machineSpec
	g.Go(func() (err error) {
		specs, err = c.fetchMachineSpecs(gctx, zoneFilter)
		return err
	})
	if err := g.Wait(); err != nil {
		return nil, err
	}
	prices := make(map[string]Prices, len(specs))
	for region, regionSpecs := range specs {
		prices[region] = machinePrices(regionUnitPrices(skus, region), regionSpecs)
	}
	return prices, nil
}

// The catalog is the same for every region: a SKU lists the regions it applies to.
func (c *Client) fetchSKUs(ctx context.Context) ([]unitSKU, error) {
	var skus []unitSKU
	err := c.billing.Services.Skus.List(computeEngineService).CurrencyCode("USD").
		Pages(ctx, func(page *cloudbilling.ListSkusResponse) error {
			for _, sku := range page.Skus {
				if parsed, ok := parseSKU(sku); ok {
					skus = append(skus, parsed)
				}
			}
			return nil
		})
	if err != nil {
		return nil, fmt.Errorf("listing Compute Engine billing SKUs: %w", err)
	}
	return skus, nil
}

// fetchMachineSpecs returns machine type shapes by region.
func (c *Client) fetchMachineSpecs(ctx context.Context, zoneFilter string) (map[string]map[string]machineSpec, error) {
	specs := map[string]map[string]machineSpec{}
	it := c.machineTypes.AggregatedList(ctx, &computepb.AggregatedListMachineTypesRequest{
		Project: c.projectID,
		Filter:  lo.EmptyableToPtr(zoneFilter),
	})
	for {
		zone, err := it.Next()
		if errors.Is(err, iterator.Done) {
			return specs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("listing machine types: %w", err)
		}
		zoneName := strings.TrimPrefix(zone.Key, "zones/")
		i := strings.LastIndex(zoneName, "-")
		if i < 0 {
			continue
		}
		region := zoneName[:i]
		// A machine type has the same shape in every zone that offers it.
		for _, mt := range zone.Value.GetMachineTypes() {
			if name, spec, ok := parseMachineType(mt); ok {
				if specs[region] == nil {
					specs[region] = map[string]machineSpec{}
				}
				specs[region][name] = spec
			}
		}
	}
}
