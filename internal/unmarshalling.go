package internal

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/yaml"
)

type List[T any] []T

func (value *List[T]) UnmarshalJSON(data []byte) error {
	var single T
	if err := json.Unmarshal(data, &single); err == nil {
		*value = []T{single}
		return nil
	}

	var many []T
	if err := json.Unmarshal(data, &many); err != nil {
		return err
	}

	*value = many
	return nil
}

type (
	Stage  []*unstructured.Unstructured
	Stages []Stage
)

const (
	gkNamespace = "Namespace"
	gkCRD       = "CustomResourceDefinition.apiextensions.k8s.io"
)

func ParseStages(data []byte) (Stages, error) {
	stages, ok := parseStagesJSON(data)
	if !ok {
		var err error
		if stages, err = parseStagesYAML(data); err != nil {
			return nil, err
		}
	}
	return splitPreStages(stages)
}

// splitPreStages moves Namespaces and CRDs of each stage into a stage of their own that precedes it.
func splitPreStages(stages Stages) (Stages, error) {
	var withPreStages []Stage
	for _, stage := range stages {
		var preStage Stage
		var regular Stage
		for _, resource := range stage {
			if resource == nil {
				// An error rather than skipping: silently dropping it could make ArgoCD prune the resource.
				return nil, fmt.Errorf("input must not contain null resources")
			}
			if gk := resource.GroupVersionKind().GroupKind().String(); gk == gkNamespace || gk == gkCRD {
				preStage = append(preStage, resource)
			} else {
				regular = append(regular, resource)
			}
		}
		if len(preStage) > 0 {
			withPreStages = append(withPreStages, preStage)
		}
		if len(regular) > 0 {
			withPreStages = append(withPreStages, regular)
		}
	}
	return Stages(withPreStages), nil
}

// parseStagesJSON is a fast path for flights emitting JSON: it avoids converting the document through
// the YAML parser (up to three times). It only reports ok when encoding/json fully accepts the input,
// so anything else (multi-doc, YAML, invalid) falls back to parseStagesYAML.
func parseStagesJSON(data []byte) (stages Stages, ok bool) {
	// No leading whitespace trimming: YAML rejects some whitespace (tabs) that JSON accepts.
	// YAML also rejects invalid UTF-8 that JSON silently replaces.
	if len(data) == 0 || (data[0] != '{' && data[0] != '[') || !utf8.Valid(data) {
		return nil, false
	}
	// JSON replaces a lone surrogate escape (\ud800) with U+FFFD where YAML rejects it. Any surrogate escape,
	// even a valid pair, takes the YAML path: rare, and exact equivalence is cheaper than pairing them up here.
	if yamlSensitive(data) {
		return nil, false
	}

	defer func() {
		if ok {
			for _, stage := range stages {
				for _, resource := range stage {
					if resource != nil {
						normalizeYAMLNumbers(resource.Object)
					}
				}
			}
		}
	}()

	if data[0] == '{' {
		var resource unstructured.Unstructured
		if err := json.Unmarshal(data, &resource); err != nil {
			return nil, false
		}
		return Stages{{&resource}}, true
	}

	var resources Stage
	if err := json.Unmarshal(data, &resources); err == nil {
		return Stages{resources}, true
	}

	var multiStageResources []Stage
	if err := json.Unmarshal(data, &multiStageResources); err == nil {
		return Stages(multiStageResources), true
	}

	return nil, false
}

// normalizeYAMLNumbers mirrors the YAML to JSON round trip of parseStagesYAML, which re-encodes
// integral floats (1.0, 1e3) as integers that are then decoded as int64.
func normalizeYAMLNumbers(value any) any {
	switch value := value.(type) {
	case map[string]any:
		for k, v := range value {
			value[k] = normalizeYAMLNumbers(v)
		}
	case []any:
		for i, v := range value {
			value[i] = normalizeYAMLNumbers(v)
		}
	case float64:
		if value == math.Trunc(value) && value >= math.MinInt64 && value < math.MaxInt64 {
			// Like the YAML path: via the shortest decimal form, not the exact binary value
			// (1.00000000000001e17 is 100000000000001000 there, not 100000000000000992).
			if i, err := strconv.ParseInt(strconv.FormatFloat(value, 'f', -1, 64), 10, 64); err == nil {
				return i
			}
		}
	}
	return value
}

// yamlSensitive reports input whose values encoding/json would read differently from the YAML path, so it must take
// the YAML path. The contract: where both paths accept an input, the result is identical. The fast path may accept
// valid JSON the YAML path rejects (keys over 1024 bytes, \/, tabs, a line break before ':'), which is a fix, not a change.
//   - surrogate escapes: JSON turns a lone one (\ud800) into U+FFFD, silently altering data (valid pairs bail out too, cheaply).
//   - raw NEL, LS and PS (U+0085, U+2028, U+2029) are YAML line breaks, folded inside strings; other C1 controls,
//     BOM and U+FFFE/F bail out too rather than relying on how YAML treats them.
func yamlSensitive(data []byte) bool {
	if bytes.Contains(data, []byte(`\ud`)) || bytes.Contains(data, []byte(`\uD`)) {
		return true
	}
	for i := 0; i < len(data); {
		if data[i] < 0x80 {
			i++
			continue
		}
		r, size := utf8.DecodeRune(data[i:])
		switch {
		case r >= 0x80 && r <= 0x9f, r == 0x2028, r == 0x2029, r == 0xfeff, r == 0xfffe, r == 0xffff:
			return true
		}
		i += size
	}
	return false
}

func parseStagesYAML(data []byte) (Stages, error) {
	decoder := yaml.NewYAMLToJSONDecoder(bytes.NewReader(data))

	var singleStage Stage
	for {
		var resource unstructured.Unstructured
		if err := decoder.Decode(&resource); err != nil {
			break
		}
		singleStage = append(singleStage, &resource)
	}

	if len(singleStage) > 0 {
		return Stages{singleStage}, nil
	}

	var resources Stage
	if err := yaml.Unmarshal(data, &resources); err == nil {
		return Stages{resources}, nil
	}

	var multiStageResources []Stage
	if err := yaml.Unmarshal(data, &multiStageResources); err != nil {
		return nil, fmt.Errorf("input must be resource, list of resources, or list of list of resources")
	}

	return Stages(multiStageResources), nil
}

func (stages Stages) Flatten() []*unstructured.Unstructured {
	var result []*unstructured.Unstructured
	for _, stage := range stages {
		result = append(result, stage...)
	}
	return result
}
