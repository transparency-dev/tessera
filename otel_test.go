// Copyright 2026 The Tessera authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tessera_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// TestOTelResourceDetectorSchemas verifies that every OpenTelemetry resource
// detector in the module's dependency graph imports the same semconv schema
// version as go.opentelemetry.io/otel/sdk/resource.
//
// Merging resources with mismatched schema URLs (for example when
// resource.WithTelemetrySDK is combined with gcp.NewDetector or AWS detectors)
// causes resource.New to return resource.ErrSchemaURLConflict at runtime on
// cloud deployments, even though off-cloud tests see empty resources and pass.
func TestOTelResourceDetectorSchemas(t *testing.T) {
	t.Parallel()

	const (
		sdkResourcePkg = "go.opentelemetry.io/otel/sdk/resource"
		detectorPrefix = "go.opentelemetry.io/contrib/detectors/"
		semconvPrefix  = "go.opentelemetry.io/otel/semconv/v"
	)

	cmd := exec.CommandContext(t.Context(), "go", "list", "-deps", "-json", "./...")
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			t.Fatalf("go list -deps -json ./...: %v\n%s", err, exitErr.Stderr)
		}
		t.Fatalf("go list -deps -json ./...: %v", err)
	}

	type listPkg struct {
		ImportPath string   `json:"ImportPath"`
		Imports    []string `json:"Imports"`
	}

	var sdkSchemas []string
	detectorSchemas := make(map[string][]string)

	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var pkg listPkg
		if err := dec.Decode(&pkg); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("decode go list output: %v", err)
		}

		isSDK := pkg.ImportPath == sdkResourcePkg
		isDetector := strings.HasPrefix(pkg.ImportPath, detectorPrefix)
		if !isSDK && !isDetector {
			continue
		}

		var schemas []string
		for _, imp := range pkg.Imports {
			if rest, ok := strings.CutPrefix(imp, semconvPrefix); ok {
				ver, _, _ := strings.Cut(rest, "/")
				schemas = append(schemas, semconvPrefix+ver)
			}
		}
		slices.Sort(schemas)
		schemas = slices.Compact(schemas)

		if isSDK {
			sdkSchemas = schemas
		} else if len(schemas) > 0 {
			detectorSchemas[pkg.ImportPath] = schemas
		}
	}

	if len(sdkSchemas) != 1 {
		t.Fatalf("expected exactly one semconv import in %s, got %v", sdkResourcePkg, sdkSchemas)
	}
	wantSchema := sdkSchemas[0]

	if len(detectorSchemas) == 0 {
		t.Fatalf("expected at least one %s* package importing %s*", detectorPrefix, semconvPrefix)
	}

	for _, pkg := range slices.Sorted(maps.Keys(detectorSchemas)) {
		got := detectorSchemas[pkg]
		if !slices.Equal(got, []string{wantSchema}) {
			t.Errorf("%s imports %v, want [%s] (matching %s); update OTel detector and SDK versions together to avoid resource.ErrSchemaURLConflict",
				pkg, got, wantSchema, sdkResourcePkg)
		}
	}
}
