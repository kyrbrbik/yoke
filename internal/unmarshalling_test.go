package internal

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestParseStaging(t *testing.T) {
	cases := []struct {
		Name   string
		Input  string
		Output Stages
		Err    string
	}{
		{
			Name:  "single yaml resource",
			Input: "kind: example",
			Output: Stages{
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "example"}},
				},
			},
		},
		{
			Name:  "single json resource",
			Input: `{"kind": "example"}`,
			Output: Stages{
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "example"}},
				},
			},
		},
		{
			Name:  "multi doc yaml resource",
			Input: "kind: example\n---\nkind: other",
			Output: Stages{
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "example"}},
					&unstructured.Unstructured{Object: map[string]any{"kind": "other"}},
				},
			},
		},
		{
			Name:  "multi doc json resource",
			Input: "{\"kind\": \"example\"}\n---\n{\"kind\": \"other\"}",
			Output: Stages{
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "example"}},
					&unstructured.Unstructured{Object: map[string]any{"kind": "other"}},
				},
			},
		},
		{
			Name:  "structured single stage",
			Input: "[{kind: one}, {kind: two}]",
			Output: Stages{
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "one"}},
					&unstructured.Unstructured{Object: map[string]any{"kind": "two"}},
				},
			},
		},
		{
			Name:  "structured multi stage",
			Input: "[ [{kind: one}], [{kind: two}] ]",
			Output: Stages{
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "one"}},
				},
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "two"}},
				},
			},
		},
		{
			Name:  "invalid resource",
			Input: "hello",
			Err:   "input must be resource, list of resources, or list of list of resources",
		},
		{
			Name: "namespace and crd in stage with resource",
			Input: `[
				{
					kind: Namespace,
					apiVersion: v1,
				},
				{
					kind: CustomResourceDefinition,
					apiVersion: apiextensions.k8s.io/v1,
				},
				{
					kind: Deployment,
			  },
			]`,
			Output: Stages{
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "Namespace", "apiVersion": "v1"}},
					&unstructured.Unstructured{Object: map[string]any{"kind": "CustomResourceDefinition", "apiVersion": "apiextensions.k8s.io/v1"}},
				},
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "Deployment"}},
				},
			},
		},
		{
			Name: "only namespace and crd in stage",
			Input: `[
				{
					kind: Namespace,
					apiVersion: v1,
				},
				{
					kind: CustomResourceDefinition,
					apiVersion: apiextensions.k8s.io/v1,
				},
			]`,
			Output: Stages{
				{
					&unstructured.Unstructured{Object: map[string]any{"kind": "Namespace", "apiVersion": "v1"}},
					&unstructured.Unstructured{Object: map[string]any{"kind": "CustomResourceDefinition", "apiVersion": "apiextensions.k8s.io/v1"}},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			stages, err := ParseStages([]byte(tc.Input))
			if tc.Err != "" {
				require.EqualError(t, err, tc.Err)
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, tc.Output, stages)
		})
	}
}

var parseStagesCorpus = []string{
	"kind: example",
	`{"kind": "example"}`,
	"  \n\t{\"kind\": \"example\"}\n",
	"kind: example\n---\nkind: other",
	"{\"kind\": \"example\"}\n---\n{\"kind\": \"other\"}",
	`{"kind":"a"} {"kind":"b"}`,
	"[{kind: one}, {kind: two}]",
	`[{"kind":"one"},{"kind":"two"}]`,
	"[ [{kind: one}], [{kind: two}] ]",
	`[[{"kind":"one"}],[{"kind":"two"},{"kind":"Namespace","apiVersion":"v1"}]]`,
	"- kind: one\n- kind: two",
	"- - kind: one\n- - kind: two",
	`[{"kind":"Namespace","apiVersion":"v1"},{"kind":"CustomResourceDefinition","apiVersion":"apiextensions.k8s.io/v1"},{"kind":"Deployment"}]`,
	`{"kind":"a","f":1.0,"g":1.5,"i":9223372036854775807,"big":18446744073709551616,"e":1e3,"neg":-0,"s":"é<>&","n":null,"b":true,"arr":[1,"x",{"y":2.50}]}`,
	`{"kind":"a","x":1,"x":2}`,
	`{"kind":"a","y":"yes","z":"2020-01-01","o":"0o17"}`,
	`{"apiVersion":"v1"}`,
	`{}`,
	`[]`,
	`[[]]`,
	`[{"kind":"a"},[{"kind":"b"}]]`,
	`[1,2]`,
	"hello",
	"",
	"null",
	`"string"`,
	`{"kind":"a","x":"\ud800"}`,
	`{"kind":"a","x":"\uD800"}`,
	`{"kind":"a","x":"\ud83d\ude00"}`,
	`{"kind":"0","0":100000000000001e3}`,
	`{"kind":"a","x":"a\/b"}`,
	"{\"kind\":\"a\",\"x\":\"a\x7fb\"}",
	"{\"kind\":\"a\",\"x\":\"a\u0085b\"}",
	"{\"kind\":\"a\",\"x\":\"a\u2028b\"}",
	"{\"kind\":\"a\",\"x\":\"é\"}",
	`[null]`,
	`[{"kind":"a"},null]`,
	`[[null]]`,
	"- null",
	"[]\n\t",
	"{\"kind\":\"a\",\"x\"\r:[]}",
	`{"kind":"a","` + strings.Repeat("k", 1100) + `":1}`,
}

func TestParseStagesJSONFastPathEquivalence(t *testing.T) {
	for _, input := range parseStagesCorpus {
		t.Run(input, func(t *testing.T) {
			requireSameAsYAML(t, []byte(input))
		})
	}
}

func FuzzParseStagesEquivalence(f *testing.F) {
	for _, input := range parseStagesCorpus {
		f.Add([]byte(input))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		// Inputs the fast path declines run the YAML path on both sides, and that path alone is not deterministic:
		// keys like 0 and "0" collide when converted to JSON and map order picks the winner.
		if _, ok := parseStagesJSON(data); !ok {
			t.Skip("not on the JSON fast path")
		}
		requireSameAsYAML(t, data)
	})
}

// requireSameAsYAML asserts ParseStages matches the YAML-only implementation it replaces: the same result whenever
// that accepts the input, and the same error when it rejects it, except for valid JSON the fast path accepts.
// ponytail: exact error parity would mean copying YAML's bugs (keys over 1024 bytes, tabs, \/) into the fast path.
func requireSameAsYAML(t *testing.T, data []byte) {
	t.Helper()

	expected, expectedErr := func() (stages Stages, err error) {
		defer func() {
			if recover() != nil {
				stages, err = nil, errors.New("panic")
			}
		}()
		stages, err = parseStagesYAML(data)
		if err != nil {
			return nil, err
		}
		return splitPreStages(stages)
	}()

	actual, actualErr := func() (stages Stages, err error) {
		defer func() {
			if recover() != nil {
				stages, err = nil, errors.New("panic")
			}
		}()
		return ParseStages(data)
	}()

	if expectedErr != nil {
		if _, fast := parseStagesJSON(data); fast {
			return // valid JSON the YAML path rejects: the fast path may accept it, or fail on something else first.
		}
		require.EqualError(t, actualErr, expectedErr.Error())
		return
	}
	require.NoError(t, actualErr)
	require.Equal(t, expected, actual)
}

func BenchmarkParseStages(b *testing.B) {
	var resources []map[string]any
	for i := range 500 {
		resources = append(resources, map[string]any{
			"apiVersion": "apps/v1",
			"kind":       "Deployment",
			"metadata":   map[string]any{"name": fmt.Sprintf("app-%d", i), "namespace": "default", "labels": map[string]any{"app": "demo", "tier": "backend"}},
			"spec": map[string]any{
				"replicas": 3,
				"template": map[string]any{
					"spec": map[string]any{
						"containers": []any{map[string]any{
							"name":      "app",
							"image":     "ghcr.io/example/app:v1.2.3",
							"args":      []any{"--port=8080", "--verbose"},
							"resources": map[string]any{"limits": map[string]any{"cpu": "500m", "memory": "256Mi"}},
						}},
					},
				},
			},
		})
	}

	jsonList, err := json.Marshal(resources)
	require.NoError(b, err)

	jsonStages, err := json.Marshal([][]map[string]any{resources[:250], resources[250:]})
	require.NoError(b, err)

	for _, bc := range []struct {
		Name string
		Data []byte
	}{
		{Name: "json-list", Data: jsonList},
		{Name: "json-stages", Data: jsonStages},
	} {
		b.Run(bc.Name+"/fast", func(b *testing.B) {
			b.SetBytes(int64(len(bc.Data)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := ParseStages(bc.Data); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(bc.Name+"/yaml", func(b *testing.B) {
			b.SetBytes(int64(len(bc.Data)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := parseStagesYAML(bc.Data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
