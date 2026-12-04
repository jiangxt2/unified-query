(() => {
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
