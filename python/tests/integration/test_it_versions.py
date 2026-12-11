from copy import deepcopy

import pytest

from tests.integration.it_versions import IT_VERSIONS, ITVersions, doris_component, matches_doris_version


def test_repository_manifest_contains_exact_required_versions():
    assert {
        component: IT_VERSIONS.version(component)
        for component in (
            "gravitino", "doris", "doris_4_0", "doris_4_1", "clickhouse", "clickhouse_legacy",
            "clickhouse_24_8", "clickhouse_estimates", "clickhouse_26_8",
            "mysql", "postgresql", "hive", "ldap",
        )
    } == {
        "gravitino": "1.3.1",
        "doris": "3.0.6.2",
        "doris_4_0": "4.0.6",
        "doris_4_1": "4.1.5",
        "clickhouse": "23.3.22.3",
        "clickhouse_legacy": "23.3.22.3",
        "clickhouse_24_8": "24.8.14.39",
        "clickhouse_estimates": "25.3.2.39",
        "clickhouse_26_8": "26.8.1.2041",
        "mysql": "8.4.10",
        "postgresql": "16.14",
        "hive": "4.2.0",
        "ldap": "2.4.57",
    }


@pytest.mark.parametrize(("component", "version"), [("doris", "3.0.6.2"), ("doris_4_0", "4.0.6"), ("doris_4_1", "4.1.5")])
def test_doris_images_match_pinned_version(component, version):
    assert doris_component(component) == component
    assert IT_VERSIONS.image(component, "fe") == f"apache/doris:fe-{version}"
    assert IT_VERSIONS.image(component, "be") == f"apache/doris:be-{version}"


def test_doris_component_defaults_and_rejects_other_engines():
    assert doris_component(None) == "doris"
    assert doris_component("") == "doris"
    with pytest.raises(ValueError, match="Unknown UQ_DORIS_IT_COMPONENT"):
        doris_component("clickhouse")


def test_doris_runtime_version_requires_exact_numeric_version():
    assert matches_doris_version("doris-4.0.6-rc02", "4.0.6")
    assert not matches_doris_version("doris-4.0.60", "4.0.6")
    assert not matches_doris_version("doris-3.0.6.2", "3.0.6")


def test_manifest_validation_fails_fast_for_missing_or_floating_values():
    values = deepcopy(IT_VERSIONS.values)
    del values["hive"]
    with pytest.raises(RuntimeError, match="Missing component 'hive'"):
        ITVersions(IT_VERSIONS.path, values).validate()

    values = deepcopy(IT_VERSIONS.values)
    values["mysql"]["version"] = "8"
    with pytest.raises(RuntimeError, match="non-exact version"):
        ITVersions(IT_VERSIONS.path, values).validate()


@pytest.mark.parametrize(
    ("component", "version"),
    [
        ("clickhouse_legacy", "23.3.22.3"),
        ("clickhouse_24_8", "24.8.14.39"),
        ("clickhouse_estimates", "25.3.2.39"),
        ("clickhouse", "23.3.22.3"),
        ("clickhouse_26_8", "26.8.1.2041"),
    ],
)
def test_clickhouse_image_matches_pinned_version(component, version):
    assert IT_VERSIONS.version(component) == version
    assert IT_VERSIONS.image(component) == f"clickhouse/clickhouse-server:{version}"
