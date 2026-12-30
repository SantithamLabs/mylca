package config

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/dkh/mylca/internal/connectors"
	"go.yaml.in/yaml/v3"
)

type Catalog struct {
	Default string           `yaml:"default_model"`
	Models  map[string]Model `yaml:"models"`
}

type Model struct {
	Provider        string `yaml:"connector_provider"`
	Upstream        string `yaml:"upstream_model"`
	ReasoningEffort string `yaml:"reasoning_effort,omitempty"`
}

func normalizeReasoningEffort(effort string) (string, error) {
	switch effort {
	case "":
		return "medium", nil
	case "none", "low", "medium", "high", "xhigh":
		return effort, nil
	default:
		return "", errors.New("reasoning_effort must be none, low, medium, high, or xhigh")
	}
}

var aliasPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._/-]{0,127}$`)

func LoadCatalog(path string) (Catalog, error) {
	f, err := os.Open(path)
	if err != nil {
		return Catalog{}, err
	}
	defer f.Close()
	return readCatalog(f)
}

// ParseCatalog parses and validates a models.yaml document from r.
func ParseCatalog(r io.Reader) (Catalog, error) {
	return readCatalog(r)
}

func readCatalog(r io.Reader) (Catalog, error) {
	d := yaml.NewDecoder(r)
	d.KnownFields(true)
	var c Catalog
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF {
		return Catalog{}, errors.New("invalid model catalog")
	}
	if _, ok := c.Models[c.Default]; !ok {
		return Catalog{}, errors.New("unknown default model")
	}
	for alias, m := range c.Models {
		if !aliasPattern.MatchString(alias) || !aliasPattern.MatchString(m.Provider) || m.Upstream == "" || strings.ContainsAny(m.Upstream, " \t\r\n") {
			return Catalog{}, errors.New("invalid model alias or mapping")
		}
		effort, err := normalizeReasoningEffort(m.ReasoningEffort)
		if err != nil {
			return Catalog{}, fmt.Errorf("model %q: %w", alias, err)
		}
		m.ReasoningEffort = effort
		c.Models[alias] = m
	}
	return c, nil
}

func (c Catalog) Resolve(ctx context.Context, g connectors.Gateway, alias string) (Model, connectors.ModelGateway, error) {
	if alias == "" {
		alias = c.Default
	}
	m, ok := c.Models[alias]
	if !ok {
		return Model{}, connectors.ModelGateway{}, errors.New("unknown model alias")
	}
	gw, err := g.Model(ctx, m.Provider)
	return m, gw, err
}
