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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/cloudbilling/v1"
	"google.golang.org/api/option"
)

const testProject = "test-project"

// fakeAPIs serves two pages of Compute Engine SKUs and two pages of zonal
// machine types, honoring the zone filter like the Compute Engine API does.
func fakeAPIs(t *testing.T, failMachineTypes bool) *httptest.Server {
	skuPages := [][]*cloudbilling.Sku{
		{
			testSKU("N2 Instance Core running in Americas", usageOnDemand, 31611000, "us-central1"),
			testSKU("N2 Instance Ram running in Americas", usageOnDemand, 4237000, "us-central1"),
		},
		{
			testSKU("N2 Instance Core running in Netherlands", usageOnDemand, 34773000, "europe-west4"),
			testSKU("N2 Instance Ram running in Netherlands", usageOnDemand, 4661000, "europe-west4"),
		},
	}
	zonePages := []map[string]any{
		{
			"zones/us-central1-a": map[string]any{"machineTypes": []map[string]any{{"name": "n2-standard-2", "guestCpus": 2, "memoryMb": 8192}}},
			"zones/unexpected":    map[string]any{"machineTypes": []map[string]any{{"name": "n2-standard-8", "guestCpus": 8, "memoryMb": 32768}}},
		},
		{"zones/europe-west4-b": map[string]any{"machineTypes": []map[string]any{{"name": "n2-standard-4", "guestCpus": 4, "memoryMb": 16384}}}},
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page := 0
		if r.URL.Query().Get("pageToken") == "2" {
			page = 1
		}
		next := ""
		if page == 0 {
			next = "2"
		}
		switch path.Clean(r.URL.Path) {
		case "/v1/services/6F81-5844-456A/skus":
			writeJSON(t, w, map[string]any{"skus": skuPages[page], "nextPageToken": next})
		case "/compute/v1/projects/" + testProject + "/aggregated/machineTypes":
			if failMachineTypes {
				http.Error(w, "backend error", http.StatusInternalServerError)
				return
			}
			items := map[string]any{}
			for zone, machineTypes := range zonePages[page] {
				region, _, _ := strings.Cut(strings.TrimPrefix(zone, "zones/"), "-a")
				region, _, _ = strings.Cut(region, "-b")
				if filter := r.URL.Query().Get("filter"); filter == "" || strings.Contains(filter, region) {
					items[zone] = machineTypes
				}
			}
			writeJSON(t, w, map[string]any{"items": items, "nextPageToken": next})
		default:
			http.NotFound(w, r)
		}
	}))
}

func writeJSON(t *testing.T, w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	require.NoError(t, json.NewEncoder(w).Encode(body))
}

func newTestClient(t *testing.T, url string, timeout time.Duration) *Client {
	client, err := newClient(context.Background(), testProject, timeout, option.WithEndpoint(url+"/"), option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestFetchAllPrices(t *testing.T) {
	srv := fakeAPIs(t, false)
	defer srv.Close()

	prices, err := newTestClient(t, srv.URL, requestTimeout).FetchAllPrices(context.Background())
	require.NoError(t, err)
	assert.InDeltaMapValues(t, map[string]float64{"n2-standard-2": 2*0.031611 + 8*0.004237}, prices["us-central1"].OnDemand, 1e-9)
	assert.InDeltaMapValues(t, map[string]float64{"n2-standard-4": 4*0.034773 + 16*0.004661}, prices["europe-west4"].OnDemand, 1e-9)
}

func TestFetchRegionPrices(t *testing.T) {
	srv := fakeAPIs(t, false)
	defer srv.Close()

	prices, err := newTestClient(t, srv.URL, requestTimeout).FetchRegionPrices(context.Background(), "europe-west4")
	require.NoError(t, err)
	assert.InDeltaMapValues(t, map[string]float64{"n2-standard-4": 4*0.034773 + 16*0.004661}, prices.OnDemand, 1e-9)
}

func TestFetchPricesFailure(t *testing.T) {
	srv := fakeAPIs(t, true)
	defer srv.Close()

	_, err := newTestClient(t, srv.URL, requestTimeout).FetchAllPrices(context.Background())
	assert.ErrorContains(t, err, "listing machine types")
}

func TestFetchPricesTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	defer srv.Close()

	_, err := newTestClient(t, srv.URL, 100*time.Millisecond).FetchRegionPrices(context.Background(), "us-central1")
	assert.ErrorContains(t, err, "Client.Timeout exceeded")
}
