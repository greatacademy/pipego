package eval

import (
	"encoding/json"
	"fmt"
	"io"
	"os"

	"gopkg.in/yaml.v3"
)

// ScenarioFile matches Pipecat's multi-scenario YAML file format (`scenarios: [...]`).
type ScenarioFile struct {
	Scenarios []Scenario `yaml:"scenarios" json:"scenarios"`
}

// ParseScenariosYAML parses one or more behavioral eval scenarios from YAML bytes.
func ParseScenariosYAML(data []byte) ([]Scenario, error) {
	var sf ScenarioFile
	if err := yaml.Unmarshal(data, &sf); err != nil {
		return nil, fmt.Errorf("parse eval yaml: %w", err)
	}
	if len(sf.Scenarios) > 0 {
		return sf.Scenarios, nil
	}
	var single Scenario
	if err := yaml.Unmarshal(data, &single); err != nil {
		return nil, fmt.Errorf("parse single scenario yaml: %w", err)
	}
	if single.Name == "" && len(single.Turns) == 0 {
		return nil, fmt.Errorf("no scenarios found in YAML")
	}
	return []Scenario{single}, nil
}

// LoadScenariosFile loads scenarios from a YAML file on disk.
func LoadScenariosFile(path string) ([]Scenario, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseScenariosYAML(data)
}

// WriteJSONL writes one JSON line per Report to w.
func WriteJSONL(w io.Writer, reports []*Report) error {
	enc := json.NewEncoder(w)
	for _, r := range reports {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return nil
}
