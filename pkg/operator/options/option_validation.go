/*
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

package options

import (
	"fmt"
	"regexp"
	"time"

	"go.uber.org/multierr"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
)

func (o *Options) Validate() error {
	return multierr.Combine(
		o.validateRequiredFields(),
		o.validateQuotaExceededTTL(),
		validatePositiveDuration(stockoutTTLFlagName, o.StockoutTTL),
		validatePositiveDuration(ipSpaceExhaustedTTLFlagName, o.IPSpaceExhaustedTTL),
		validatePositiveDuration(unsupportedConfigurationTTLFlagName, o.UnsupportedConfigurationTTL),
		validatePositiveDuration(launchTimeoutFlagName, o.LaunchTimeout),
		o.validateSandboxNodePoolTemplateNames(),
	)
}

var nodePoolNamePattern = regexp.MustCompile(`^[a-z]([-a-z0-9]{0,38}[a-z0-9])?$`)

func (o *Options) validateSandboxNodePoolTemplateNames() error {
	var errs error
	for sandboxType, pool := range o.SandboxNodePoolTemplateNames {
		if sandboxType.GKEValue() == "" {
			errs = multierr.Append(errs, fmt.Errorf("%s has unknown sandbox type %q, must be one of: %s, %s", sandboxNodePoolTemplateNamesFlagName, sandboxType, v1alpha1.SandboxTypeGVisor, v1alpha1.SandboxTypeMicroVM))
		}
		if !nodePoolNamePattern.MatchString(pool) {
			errs = multierr.Append(errs, fmt.Errorf("%s has invalid node pool name %q for sandbox type %q", sandboxNodePoolTemplateNamesFlagName, pool, sandboxType))
		}
	}
	return errs
}

func (o *Options) validateQuotaExceededTTL() error {
	if o.QuotaExceededTTL < 0 {
		return fmt.Errorf("%s must not be negative, got %s", quotaExceededTTLFlagName, o.QuotaExceededTTL)
	}
	return nil
}

func validatePositiveDuration(flagName string, d time.Duration) error {
	if d <= 0 {
		return fmt.Errorf("%s must be positive, got %s", flagName, d)
	}
	return nil
}

func (o *Options) validateRequiredFields() error {
	if o.ProjectID == "" {
		return fmt.Errorf("missing required flag %s or env var %s", projectIDFlagName, projectIDEnvVarName)
	}
	if o.ClusterName == "" {
		return fmt.Errorf("missing required flag %s or env var %s", gkeClusterFlagName, gkeClusterNameEnvVarName)
	}
	if o.ClusterLocation == "" {
		return fmt.Errorf("missing required flag %s or env var %s", clusterLocationFlagName, clusterLocationEnvVarName)
	}
	return nil
}
