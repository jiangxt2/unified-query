(() => {
  const pages = new Map();
  let activeUrl = new URL(location.href);
  let requestId = 0;
  let switching = false;

  const status = document.createElement("div");
  status.className = "uq-language-status visually-hidden";
  status.setAttribute("role", "status");
  status.setAttribute("aria-live", "polite");
  document.body.append(status);

  function updateSidebarButton() {
    const button = document.getElementById("pst-collapse-sidebar-button");
    if (!button) return;
    const chinese = document.documentElement.lang.startsWith("zh");
    const collapse = chinese ? "收起目录" : "Collapse navigation";
    const expand = chinese ? "展开目录" : "Expand navigation";
    button.setAttribute("aria-label", button.getAttribute("aria-expanded") === "true" ? collapse : expand);
    button.querySelector(".pst-collapse-sidebar-label").textContent = collapse;
    button.querySelector(".pst-expand-sidebar-label").textContent = expand;
    const tooltip = window.bootstrap?.Tooltip.getInstance(button);
    if (tooltip) tooltip.setContent({ ".tooltip-inner": expand });
    if (button.getAttribute("aria-expanded") === "true") button.title = collapse;
    else button.removeAttribute("title");
  }

  async function fetchText(url) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 10000);
    try {
      const response = await fetch(url, { signal: controller.signal });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      return await response.text();
    } finally {
      clearTimeout(timer);
    }
  }

  function wrappedJson(text, prefix) {
    if (!text.startsWith(prefix)) throw new Error("Invalid language data");
    return JSON.parse(text.slice(prefix.length, text.lastIndexOf(")")));
  }

  function loadPage(url) {
    const key = url.origin + url.pathname;
    if (!pages.has(key)) {
      const pending = fetchText(url).then(async (html) => {
        const doc = new DOMParser().parseFromString(html, "text/html");
        if (!doc.querySelector(".bd-article-container") || !doc.querySelector(".bd-docs-nav")) {
          throw new Error("Incomplete translated page");
        }
        const root = new URL(doc.documentElement.dataset.content_root, url);
        const translationScript = doc.querySelector('script[src*="/translations.js"], script[src^="_static/translations.js"]');
        const [index, translations] = await Promise.all([
          fetchText(new URL("searchindex.js", root)).then(text => wrappedJson(text, "Search.setIndex(")),
          translationScript
            ? fetchText(new URL(translationScript.getAttribute("src"), url)).then(text => wrappedJson(text, "Documentation.addTranslations("))
            : null,
        ]);
        return { html, index, translations };
      }).catch(error => {
        pages.delete(key);
        throw error;
      });
      pages.set(key, pending);
    }
    return pages.get(key);
  }

  function readingPosition() {
    const headings = [...document.querySelectorAll("article :is(h1, h2, h3, h4, h5, h6)")];
    const heading = headings.filter(node => node.getBoundingClientRect().top <= 110).at(-1);
    return {
      id: heading?.parentElement.id,
      offset: heading?.getBoundingClientRect().top,
      scrollY,
    };
  }

  function replaceRegion(doc, selector) {
    const current = document.querySelector(selector);
    const translated = doc.querySelector(selector);
    if (current && translated) current.replaceChildren(...translated.childNodes);
  }

  function updateElements(doc, selector, attributes) {
    const translated = [...doc.querySelectorAll(selector)];
    document.querySelectorAll(selector).forEach((current, index) => {
      const target = translated[index];
      if (!target) return;
      for (const name of attributes) {
        if (target.hasAttribute(name)) current.setAttribute(name, target.getAttribute(name));
      }
    });
  }

  async function switchLanguage(url, pushHistory, savedPosition) {
    const operation = ++requestId;
    switching = true;
    status.classList.add("visually-hidden");
    status.textContent = document.documentElement.lang.startsWith("zh") ? "正在切换语言" : "Switching language";
    document.querySelectorAll(".uq-language-switch").forEach(link => link.setAttribute("aria-busy", "true"));
    try {
      const data = await loadPage(url);
      if (operation !== requestId) return;
      const doc = new DOMParser().parseFromString(data.html, "text/html");
      const position = savedPosition || readingPosition();
      const sidebar = document.querySelector("dialog[open].bd-sidebar-primary") || document.getElementById("pst-primary-sidebar");
      const sidebarScroll = sidebar.scrollTop;
      if (pushHistory) {
        history.replaceState({ ...history.state, uqLocale: true, uqPosition: position }, "", location.href);
        history.pushState({ uqLocale: true, uqPosition: position }, "", url);
      }
      document.title = doc.title;
      document.documentElement.lang = doc.documentElement.lang;
      document.documentElement.dataset.content_root = doc.documentElement.dataset.content_root;
      const codeBlocks = [...document.querySelectorAll(".bd-article div.highlight")];
      doc.querySelectorAll(".bd-article div.highlight").forEach((block, index) => {
        if (codeBlocks[index]?.textContent === block.textContent) block.replaceWith(codeBlocks[index]);
      });
      replaceRegion(doc, ".bd-article-container");
      replaceRegion(doc, ".bd-docs-nav");
      updateElements(doc, ".bd-docs-nav", ["aria-label"]);
      replaceRegion(doc, ".bd-footer");
      const brand = document.querySelector(".navbar-brand .title");
      if (brand) brand.textContent = doc.querySelector(".navbar-brand .title").textContent;
      document.querySelectorAll(".uq-language-switch").forEach((link, index) => {
        const translated = doc.querySelectorAll(".uq-language-switch")[index];
        link.textContent = translated.textContent;
      });
      updateElements(doc, ".uq-language-switch", ["href", "lang", "hreflang"]);
      updateElements(doc, ".navbar-brand", ["href", "title"]);
      updateElements(doc, ".navbar-brand img", ["src", "alt"]);
      updateElements(doc, "form.bd-search", ["action"]);
      updateElements(doc, 'input[name="q"]', ["placeholder", "aria-label"]);
      updateElements(doc, 'link[rel="canonical"]', ["href"]);
      const languageMeta = document.querySelector('meta[name="docsearch:language"]');
      if (languageMeta) languageMeta.content = doc.documentElement.lang;
      DOCUMENTATION_OPTIONS.LANGUAGE = doc.documentElement.lang;
      Documentation.TRANSLATIONS = data.translations?.messages || {};
      Documentation.LOCALE = data.translations?.locale || "en";
      Documentation.PLURAL_EXPR = document.documentElement.lang.startsWith("zh")
        ? () => 0 : n => (n === 1 ? 0 : 1);
      Search.setIndex(data.index);
      updateSidebarButton();
      sidebar.scrollTop = sidebarScroll;
      const section = position.id ? document.getElementById(position.id) : null;
      const heading = section?.querySelector(":scope > :is(h1, h2, h3, h4, h5, h6)") || section;
      scrollTo({
        left: 0,
        top: heading ? heading.getBoundingClientRect().top + scrollY - position.offset : position.scrollY,
        behavior: "instant",
      });
      activeUrl = new URL(url);
      if (location.pathname.endsWith("/search.html")) {
        document.getElementById("search-results").replaceChildren();
        const query = new URL(location.href).searchParams.get("q");
        if (query) Search.performSearch(query);
      }
      status.textContent = document.documentElement.lang.startsWith("zh") ? "已切换为简体中文" : "Switched to English";
    } catch (error) {
      if (operation !== requestId) return;
      if (!pushHistory) history.replaceState({ uqLocale: true }, "", activeUrl);
      status.classList.remove("visually-hidden");
      status.textContent = document.documentElement.lang.startsWith("zh")
        ? "语言切换失败，请重试。" : "Language switching failed. Please try again.";
    } finally {
      if (operation === requestId) {
        switching = false;
        document.querySelectorAll(".uq-language-switch").forEach(link => link.removeAttribute("aria-busy"));
      }
    }
  }

  document.addEventListener("click", event => {
    const link = event.target.closest(".uq-language-switch");
    if (!link || event.button !== 0 || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
    event.preventDefault();
    if (switching) return;
    const url = new URL(link.href);
    url.search = location.search;
    url.hash = location.hash;
    switchLanguage(url, true);
  });

  window.addEventListener("popstate", event => {
    if (location.pathname !== activeUrl.pathname || switching) {
      switchLanguage(new URL(location.href), false, event.state?.uqPosition);
    }
  });

  function initialize() {
    history.replaceState({ ...history.state, uqLocale: true }, "", location.href);
    const button = document.getElementById("pst-collapse-sidebar-button");
    if (button) {
      button.closest(".sidebar-primary-item").classList.add("pst-sidebar-collapse");
      new MutationObserver(updateSidebarButton).observe(button, { attributes: true, attributeFilter: ["aria-expanded"] });
      updateSidebarButton();
      requestAnimationFrame(updateSidebarButton);
    }
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", initialize);
  else initialize();
})();
