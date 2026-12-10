package internal

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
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
	return splitPreStages(stages), nil
}

// splitPreStages moves Namespaces and CRDs of each stage into a stage of their own that precedes it.
func splitPreStages(stages Stages) Stages {
	var withPreStages []Stage
	for _, stage := range stages {
		var preStage Stage
		var regular Stage
		for _, resource := range stage {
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
	return Stages(withPreStages)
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
			return int64(value)
		}
	}
	return value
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
