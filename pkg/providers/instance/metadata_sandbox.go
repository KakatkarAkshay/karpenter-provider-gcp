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

package instance

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"google.golang.org/api/compute/v1"
	"sigs.k8s.io/yaml"

	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/apis/v1alpha1"
	"github.com/karpenter-gcp/karpenter-provider-gcp/pkg/metadata"
)

// sandboxRuntime is what GKE adds to the bootstrap metadata of a node pool of one sandbox type.
type sandboxRuntime struct {
	// installable is the RENDERED_INSTALLABLES group that installs the runtime at boot.
	installable string
	// kubeEnvPrefixes match the kube-env entries that configure the runtime.
	kubeEnvPrefixes []string
	// handlerEntry, when set, is the kube-env entry that must name the sandbox type.
	handlerEntry string
	// prerequisites are RENDERED_INSTALLABLES groups the runtime depends on, taken from the
	// sandbox pool when the bootstrap pool, of an older GKE version, renders none.
	prerequisites []string
}

// sandboxRuntimes were read from the templates of GKE node pools of each sandbox type.
var sandboxRuntimes = map[v1alpha1.SandboxType]sandboxRuntime{
	v1alpha1.SandboxTypeGVisor: {
		installable:     "gvisor",
		kubeEnvPrefixes: []string{"CONTAINERD_SANDBOX_", "GVISOR_"},
		handlerEntry:    "CONTAINERD_SANDBOX_RUNTIME_HANDLER",
	},
	v1alpha1.SandboxTypeMicroVM: {
		installable: "microvm",
		// The Kata installer registers kata-clh in a containerd drop-in, which containerd
		// loads only once gke-containerd-config has configured it to.
		prerequisites: []string{"gke-containerd-config"},
	},
}

// patchSandboxKubeEnv takes the runtime from a GKE Sandbox pool template, whose
// installer GKE pins to that pool's node version, and never from the source pool.
func patchSandboxKubeEnv(target *metadata.InstanceMetadata, config *v1alpha1.SandboxConfig, sandboxSource *compute.Metadata) error {
	if err := dropSandboxRuntimes(target); err != nil || config == nil {
		return err
	}
	runtime, ok := sandboxRuntimes[config.Type]
	if !ok {
		return fmt.Errorf("unsupported sandbox type %q", config.Type)
	}
	return addSandboxRuntime(target, config.Type, runtime, sandboxSource)
}

// dropSandboxRuntimes decodes RENDERED_INSTALLABLES only when it names an installer, so a
// node class without sandboxConfig never depends on the entry's format.
func dropSandboxRuntimes(target *metadata.InstanceMetadata) error {
	for _, key := range target.KubeEnvKeys() {
		if isSandboxKubeEnvKey(key) {
			target.UnsetKubeEnvEntry(key)
		}
	}
	raw, _ := target.GetKubeEnvEntry("RENDERED_INSTALLABLES")
	if !slices.ContainsFunc(slices.Collect(maps.Values(sandboxRuntimes)), func(runtime sandboxRuntime) bool {
		return strings.Contains(raw, `"`+runtime.installable+`"`)
	}) {
		return nil
	}
	installables, err := renderedInstallables(target)
	if err != nil {
		return err
	}
	inherited := false
	for _, runtime := range sandboxRuntimes {
		if _, ok := installables[runtime.installable]; ok {
			delete(installables, runtime.installable)
			inherited = true
		}
	}
	if !inherited {
		return nil
	}
	return setRenderedInstallables(target, installables)
}

func addSandboxRuntime(target *metadata.InstanceMetadata, sandboxType v1alpha1.SandboxType, runtime sandboxRuntime, sandboxSource *compute.Metadata) error {
	sandbox, err := metadata.FromSourceTemplate(sandboxSource)
	if err != nil {
		return fmt.Errorf("parsing sandbox node pool template: %w", err)
	}
	if runtime.handlerEntry != "" {
		if handler, _ := sandbox.GetKubeEnvEntry(runtime.handlerEntry); kubeEnvScalar(handler) != string(sandboxType) {
			return fmt.Errorf("sandbox node pool template has no %s runtime handler", sandboxType)
		}
	}
	sandboxInstallables, err := renderedInstallables(sandbox)
	if err != nil {
		return fmt.Errorf("sandbox node pool template: %w", err)
	}
	installer, found := sandboxInstallables[runtime.installable]
	if !found {
		return fmt.Errorf("sandbox node pool template has no %s installable", runtime.installable)
	}
	installables, err := renderedInstallables(target)
	if err != nil {
		return err
	}
	for _, key := range sandbox.KubeEnvKeys() {
		if runtime.configures(key) {
			value, _ := sandbox.GetKubeEnvEntry(key)
			target.SetKubeEnvEntry(key, value)
		}
	}
	if installables == nil {
		installables = map[string]json.RawMessage{}
	}
	installables[runtime.installable] = installer
	if err := addPrerequisites(installables, sandboxInstallables, runtime); err != nil {
		return err
	}
	return setRenderedInstallables(target, installables)
}

func addPrerequisites(installables, sandboxInstallables map[string]json.RawMessage, runtime sandboxRuntime) error {
	for _, group := range runtime.prerequisites {
		if _, rendered := installables[group]; rendered {
			continue
		}
		prerequisite, found := sandboxInstallables[group]
		if !found {
			return fmt.Errorf("sandbox node pool template has no %s installable, which %s requires", group, runtime.installable)
		}
		installables[group] = prerequisite
	}
	return nil
}

func (r sandboxRuntime) configures(key string) bool {
	return slices.ContainsFunc(r.kubeEnvPrefixes, func(prefix string) bool {
		return strings.HasPrefix(key, prefix)
	})
}

// kubeEnvScalar returns a raw kube-env value as the node reads it, a YAML scalar that may be quoted.
func kubeEnvScalar(raw string) string {
	var value string
	if err := yaml.Unmarshal([]byte(raw), &value); err != nil {
		return strings.TrimSpace(raw)
	}
	return strings.TrimSpace(value)
}

func isSandboxKubeEnvKey(key string) bool {
	for _, runtime := range sandboxRuntimes {
		if runtime.configures(key) {
			return true
		}
	}
	return false
}

// renderedInstallables decodes the RENDERED_INSTALLABLES kube-env entry, a YAML scalar
// holding JSON, into its installable groups; nil when the entry is absent.
func renderedInstallables(target *metadata.InstanceMetadata) (map[string]json.RawMessage, error) {
	raw, ok := target.GetKubeEnvEntry("RENDERED_INSTALLABLES")
	if !ok {
		return nil, nil
	}
	rendered := strings.TrimSpace(raw)
	if !strings.HasPrefix(rendered, "{") {
		if err := yaml.Unmarshal([]byte(raw), &rendered); err != nil {
			return nil, fmt.Errorf("parsing RENDERED_INSTALLABLES: %w", err)
		}
	}
	var installables map[string]json.RawMessage
	if err := json.Unmarshal([]byte(rendered), &installables); err != nil {
		return nil, fmt.Errorf("parsing RENDERED_INSTALLABLES JSON: %w", err)
	}
	return installables, nil
}

// setRenderedInstallables writes the groups back as GKE does, a single-quoted
// YAML scalar, so the raw-text edits of patchMachineSizedInstallableArgs still apply.
func setRenderedInstallables(target *metadata.InstanceMetadata, installables map[string]json.RawMessage) error {
	encoded, err := json.Marshal(installables)
	if err != nil {
		return fmt.Errorf("encoding RENDERED_INSTALLABLES: %w", err)
	}
	target.SetKubeEnvEntry("RENDERED_INSTALLABLES", "'"+strings.ReplaceAll(string(encoded), "'", "''")+"'")
	return nil
}
