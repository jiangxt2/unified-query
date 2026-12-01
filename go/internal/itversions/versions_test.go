package itversions

import "testing"

func TestRepositoryManifestContainsExactRequiredVersions(t *testing.T) {
	manifest, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"gravitino": "1.3.1", "doris": "3.0.6.2", "clickhouse": "23.3.22.3", "clickhouse_legacy": "23.3.22.3",
		"clickhouse_24_8": "24.8.14.39", "clickhouse_estimates": "25.3.2.39", "clickhouse_26_8": "26.8.1.2041",
		"mysql": "8.4.10", "postgresql": "16.14", "hive": "4.2.0", "ldap": "2.4.57",
	}
	for component, expected := range want {
		actual, versionErr := manifest.Version(component)
		if versionErr != nil || actual != expected {
			t.Fatalf("%s version = %q, want %q (error %v)", component, actual, expected, versionErr)
		}
	}
	for _, component := range []string{"clickhouse", "clickhouse_legacy", "clickhouse_24_8", "clickhouse_estimates", "clickhouse_26_8"} {
		image, imageErr := manifest.Image(component)
		if imageErr != nil || image != "clickhouse/clickhouse-server:"+want[component] {
			t.Fatalf("%s image = %q, want exact version %q (error %v)", component, image, want[component], imageErr)
		}
	}
}

func TestManifestValidationFailsFastForIncompleteOrFloatingValues(t *testing.T) {
	missing := &Manifest{path: "test", components: map[string]component{}}
	if err := missing.Validate(); err == nil {
		t.Fatal("missing components must fail validation")
	}
	loaded, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	loaded.components["mysql"] = component{Version: "8", Image: "mysql:8"}
	if err := loaded.Validate(); err == nil {
		t.Fatal("floating component version must fail validation")
	}
}
