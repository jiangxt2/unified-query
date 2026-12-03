import os
from pathlib import Path
import posixpath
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
exclude_patterns = ["python-tests-guide.md", "guides/release.md", "guides/roaringbitmap.md"]

repo_root = Path(__file__).resolve().parents[1]
with (repo_root / "python/pyproject.toml").open("rb") as metadata:
    sdk_version = tomllib.load(metadata)["project"]["version"]
release = "2.1.0"
maven_version = ET.parse(repo_root / "pom.xml").getroot().findtext("{*}version")
if sdk_version != release or maven_version != release:
    raise ValueError(
        f"Documentation {release} requires matching SDK versions "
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
    "navbar_persistent": ["language-switch", "search-button"],
    "secondary_sidebar_items": [],
}


def configure_locale(app, config):
    if config.language == "zh_CN":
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
    navigation = BeautifulSoup(str(context["generate_toctree_html"](
        "sidebar", startdepth=0, show_nav_level=1,
        maxdepth=app.config.html_theme_options.get("navigation_depth", 4),
        collapse=True, includehidden=True, titles_only=True,
    )), "html.parser")
    current = navigation.select_one("li.toctree-l1.current")
    sections = BeautifulSoup(context.get("toc", ""), "html.parser").select_one("ul > li > ul")
    if current is not None and sections is not None:
        sections["class"] = ["nav", "uq-page-sections"]
        current.append(sections)
    context["site_navigation"] = navigation


def setup(app):
    app.connect("config-inited", configure_locale)
    app.connect("html-page-context", add_page_context, priority=600)
