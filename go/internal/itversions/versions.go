// Package itversions loads the repository-level integration component manifest.
// It is test support and must not be imported by production SDK packages.
package itversions

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const manifestName = "it-versions.json"

var exactVersion = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+){1,3}$`)

type component struct {
	Version string            `json:"version"`
	Image   string            `json:"image"`
	Images  map[string]string `json:"images"`
}

type Manifest struct {
	path       string
	components map[string]component
}

func Load() (*Manifest, error) {
	root, err := locateRepositoryRoot()
	if err != nil {
		return nil, err
	}
	path := filepath.Join(root, manifestName)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read IT version manifest %s: %w", path, err)
	}
	components := make(map[string]component)
	if err := json.Unmarshal(data, &components); err != nil {
		return nil, fmt.Errorf("invalid IT version manifest %s: %w", path, err)
	}
	manifest := &Manifest{path: path, components: components}
	if err := manifest.Validate(); err != nil {
		return nil, err
	}
	return manifest, nil
}

func (m *Manifest) Version(name string) (string, error) {
	value, err := m.component(name)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(value.Version) == "" {
		return "", fmt.Errorf("missing version for component %q in %s", name, m.path)
	}
	return strings.TrimSpace(value.Version), nil
}

func (m *Manifest) Image(name string) (string, error) {
	value, err := m.component(name)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(value.Image) == "" {
		return "", fmt.Errorf("missing image for component %q in %s", name, m.path)
	}
	return strings.TrimSpace(value.Image), nil
}

func (m *Manifest) RoleImage(name, role string) (string, error) {
	value, err := m.component(name)
	if err != nil {
		return "", err
	}
	image := strings.TrimSpace(value.Images[role])
	if image == "" {
		return "", fmt.Errorf("missing image role %q for component %q in %s", role, name, m.path)
	}
	return image, nil
}

func (m *Manifest) Validate() error {
	for _, name := range []string{
		"gravitino", "doris", "doris_4_0", "clickhouse", "clickhouse_legacy", "clickhouse_24_8",
		"clickhouse_estimates", "clickhouse_26_8", "mysql", "postgresql", "hive", "ldap",
	} {
		version, err := m.Version(name)
		if err != nil {
			return err
		}
		if !exactVersion.MatchString(version) {
			return fmt.Errorf("component %q has non-exact version %q in %s", name, version, m.path)
		}
		if name == "doris" || name == "doris_4_0" {
			if _, err := m.RoleImage(name, "fe"); err != nil {
				return err
			}
			if _, err := m.RoleImage(name, "be"); err != nil {
				return err
			}
		} else if _, err := m.Image(name); err != nil {
			return err
		}
	}
	return nil
}

func DorisComponent(configured string) (string, error) {
	switch configured {
	case "", "doris":
		return "doris", nil
	case "doris_4_0":
		return configured, nil
	default:
		return "", fmt.Errorf("unknown UQ_DORIS_IT_COMPONENT: %q", configured)
	}
}

func MatchesDorisVersion(actual, expected string) bool {
	matched, _ := regexp.MatchString(`(^|[^0-9.])`+regexp.QuoteMeta(expected)+`($|[^0-9.])`, actual)
	return matched
}

func (m *Manifest) Path() string { return m.path }

func (m *Manifest) component(name string) (component, error) {
	normalized := strings.ToLower(strings.TrimSpace(name))
	value, ok := m.components[normalized]
	if !ok {
		return component{}, fmt.Errorf("missing component %q in %s", normalized, m.path)
	}
	return value, nil
}

func locateRepositoryRoot() (string, error) {
	current, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("get working directory: %w", err)
	}
	for {
		candidate := filepath.Join(current, manifestName)
		if info, statErr := os.Stat(candidate); statErr == nil && !info.IsDir() {
			return current, nil
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", fmt.Errorf("cannot locate repository root containing %s from working directory", manifestName)
		}
		current = parent
	}
}
