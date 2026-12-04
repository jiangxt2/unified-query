import os
from pathlib import Path
import posixpath
import re
import subprocess
import tomllib
import xml.etree.ElementTree as ET

from bs4 import BeautifulSoup

project = "Unified Query"
language = "en"
locale_dirs = ["locale/"]
gettext_compact = False
extensions = ["myst_parser"]
myst_enable_extensions = ["colon_fence", "substitution"]
myst_heading_anchors = 3
nitpicky = True
exclude_patterns = ["concepts.md", "scala-user-guide.md", "guides/gravitino.md",
                    "guides/connection-pool.md", "python-tests-guide.md",
                    "guides/release.md", "guides/roaringbitmap.md"]

repo_root = Path(__file__).resolve().parents[1]
source_ref = os.environ.get("READTHEDOCS_GIT_IDENTIFIER")
if source_ref is None:
    source_ref = subprocess.run(
        ["git", "branch", "--show-current"], cwd=repo_root,
        capture_output=True, text=True, check=False,
    ).stdout.strip()

with (repo_root / "python/pyproject.toml").open("rb") as metadata:
    sdk_version = tomllib.load(metadata)["project"]["version"]
is_release = source_ref.startswith("releases/")
release = "Development"
if is_release:
    release = source_ref.removeprefix("releases/")
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", release):
        raise ValueError(f"Expected a releases/X.Y.Z branch, got {source_ref}")
    maven_version = ET.parse(repo_root / "pom.xml").getroot().findtext("{*}version")
    if release != sdk_version or release != maven_version:
        raise ValueError(
            f"{source_ref} does not match SDK versions "
            f"(Python {sdk_version}, Maven {maven_version})"
        )

myst_substitutions = {"sdk_version": sdk_version}
html_theme = "pydata_sphinx_theme"
html_title = f"{project} {release}"
html_logo = "_static/unified-query-icon.png"
html_favicon = "_static/unified-query-favicon.png"
html_baseurl = os.environ.get("READTHEDOCS_CANONICAL_URL", "")
html_static_path = ["_static"]
html_css_files = ["unified-query.css"]
html_js_files = [("unified-query.js", {"defer": "defer"})]
templates_path = ["_templates"]
html_sidebars = {"**": ["sidebar-toggle.html", "site-navigation.html"]}
html_show_sourcelink = False
html_theme_options = {
    "logo": {"text": html_title},
    "github_url": "https://github.com/jiangxt2/unified-query",
    "navbar_center": [],
    "navbar_persistent": ["version-switch", "language-switch", "search-button"],
    "secondary_sidebar_items": [],
}


def configure_locale(app, config):
    if config.language == "zh_CN":
        if not is_release:
            config.html_title = f"{project} 开发版"
            config.html_theme_options["logo"]["text"] = config.html_title
        if config.html_baseurl:
            config.html_baseurl = f"{config.html_baseurl.rstrip('/')}/zh/"


def add_page_context(app, pagename, templatename, context, doctree):
    page_path = app.builder.get_target_uri(pagename)
    chinese_page_path = f"zh/{page_path}"
    is_chinese = app.config.language == "zh_CN"
    current_path = chinese_page_path if is_chinese else page_path
    target_path = page_path if is_chinese else chinese_page_path
    context["language_switch_href"] = posixpath.relpath(
        target_path, posixpath.dirname(current_path) or "."
    )
    context["language_switch_lang"] = "en" if is_chinese else "zh-CN"
    context["language_switch_label"] = "English" if is_chinese else "简体中文"
    navigation = BeautifulSoup(
        context["toctree"](collapse=False, includehidden=True, titles_only=False),
        "html.parser",
    )
    for root_list in navigation.find_all("ul", recursive=False):
        root_list["class"] = [*root_list.get("class", []), "nav", "bd-sidenav"]
    for item in navigation.select("li.current"):
        item["class"].append("active")
    context["site_navigation"] = navigation


def setup(app):
    app.connect("config-inited", configure_locale)
    app.connect("html-page-context", add_page_context, priority=600)
