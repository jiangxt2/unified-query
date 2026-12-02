import os
from pathlib import Path
import re
import subprocess
import tomllib
import xml.etree.ElementTree as ET

project = "Unified Query"
extensions = ["myst_parser"]
myst_enable_extensions = ["substitution"]
myst_heading_anchors = 3
nitpicky = True

repo_root = Path(__file__).resolve().parents[1]
source_ref = os.environ.get("READTHEDOCS_GIT_IDENTIFIER")
if not source_ref:
    source_ref = subprocess.run(
        ["git", "branch", "--show-current"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()

with (repo_root / "python/pyproject.toml").open("rb") as metadata:
    sdk_version = tomllib.load(metadata)["project"]["version"]
if source_ref.startswith("releases/"):
    branch_version = source_ref.removeprefix("releases/")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", branch_version):
        raise ValueError(f"Expected a releases/X.Y.Z branch, got {source_ref}")
    maven_version = ET.parse(repo_root / "pom.xml").getroot().findtext("{*}version")
    if branch_version != sdk_version or branch_version != maven_version:
        raise ValueError(
            f"{source_ref} does not match SDK versions "
            f"(Python {sdk_version}, Maven {maven_version})"
        )
    release = branch_version
    tags.add("sdk_release")
else:
    release = "Preview"
    tags.add("sdk_preview")

myst_substitutions = {"sdk_version": sdk_version}
html_theme = "pydata_sphinx_theme"
html_title = f"{project} {release}"
html_baseurl = os.environ.get("READTHEDOCS_CANONICAL_URL", "")
html_theme_options = {
    "logo": {"text": html_title},
    "github_url": "https://github.com/jiangxt2/unified-query",
    "header_links_before_dropdown": 3,
    "navbar_persistent": ["search-button"],
}
