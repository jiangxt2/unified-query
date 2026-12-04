(() => {
  const versionSwitches = document.querySelectorAll(".uq-version-switch");

  if (versionSwitches.length) {
    const { currentVersion } = versionSwitches[0].dataset;
    const currentLabel = versionSwitches[0].options[0].textContent;
    const chinese = document.documentElement.lang.toLowerCase().startsWith("zh");
    const compareVersions = new Intl.Collator(undefined, { numeric: true }).compare;

    function updateVersions(data) {
      const versions = data?.versions?.active;
      if (!Array.isArray(versions)) return;

      const entries = [];
      for (const version of versions) {
        if (!version.built || version.slug === currentVersion) continue;
        if (version.slug !== "latest" && !/^releases-\d+\.\d+\.\d+$/.test(version.slug)) continue;
        if (!version.urls?.documentation) continue;

        const url = new URL(version.urls.documentation, location.href);
        if (!["http:", "https:"].includes(url.protocol)) continue;
        if (chinese) url.pathname = `${url.pathname.replace(/\/$/, "")}/zh/`;
        entries.push({ label: version.slug.replace(/^releases-/, ""), url: url.href });
      }
      if (!entries.length) return;
      entries.sort((a, b) => compareVersions(b.label, a.label));

      for (const selector of versionSwitches) {
        const options = entries.map(({ label, url }) => new Option(label, url));
        selector.replaceChildren(new Option(currentLabel, ""), ...options);
      }
    }

    for (const selector of versionSwitches) {
      selector.addEventListener("change", () => {
        if (selector.value) location.assign(selector.value);
      });
    }
    document.addEventListener("readthedocs-addons-data-ready", (event) => {
      updateVersions(event.detail.data());
    });
    if (window.ReadTheDocsEventData) updateVersions(window.ReadTheDocsEventData.data());
  }

  const button = document.getElementById("pst-collapse-sidebar-button");

  if (button) {
    button.closest(".sidebar-primary-item").classList.add("pst-sidebar-collapse");
    const collapseLabel = button.querySelector(".pst-collapse-sidebar-label").textContent.trim();
    const expandLabel = button.querySelector(".pst-expand-sidebar-label").textContent.trim();

    function updateLabel() {
      const expanded = button.getAttribute("aria-expanded") === "true";
      button.setAttribute("aria-label", expanded ? collapseLabel : expandLabel);
      if (expanded) button.title = collapseLabel;
      else button.removeAttribute("title");
    }

    new MutationObserver(updateLabel).observe(button, {
      attributes: true,
      attributeFilter: ["aria-expanded"],
    });
    updateLabel();
    requestAnimationFrame(updateLabel);
  }

  function updateLanguageLinks() {
    for (const link of document.querySelectorAll(".uq-language-switch")) {
      link.hash = location.hash;
      link.search = location.search;
    }
  }

  updateLanguageLinks();
  window.addEventListener("hashchange", updateLanguageLinks);
})();
