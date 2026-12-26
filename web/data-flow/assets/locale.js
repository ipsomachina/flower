(() => {
  "use strict";
  const preference = "flower.atlas.language";
  const pending = "flower.atlas.languageSwitch";
  const params = new URL(location.href).searchParams;
  const supported = value => value === "en" || value === "fr";
  let saved;
  try { saved = localStorage.getItem(preference); } catch { /* Optional on local files. */ }
  const requested = params.get("lang");
  const language = supported(requested) ? requested : supported(saved) ? saved : "en";
  const english = language === "en";
  document.documentElement.lang = language;

  if (english) {
    for (const element of document.querySelectorAll("[data-en], [data-en-parts]")) {
      const strings = element.hasAttribute("data-en-parts") ? JSON.parse(element.dataset.enParts) : [element.dataset.en];
      const children = [...element.childNodes].filter(node => node.nodeType === Node.TEXT_NODE && node.data.trim());
      children.forEach((node, i) => { node.data = node.data.replace(/^(\s*)[\s\S]*?(\s*)$/, (_, before, after) => before + strings[i] + after); });
    }
    for (const name of ["aria-label", "title", "content"]) {
      for (const element of document.querySelectorAll("[data-en-" + name + "]")) {
        element.setAttribute(name, element.getAttribute("data-en-" + name));
      }
    }
  }

  const capture = new Map();
  let restored = {};
  try {
    const item = sessionStorage.getItem(pending);
    if (item) {
      sessionStorage.removeItem(pending);
      const state = JSON.parse(item);
      if (state.target === location.href && state.values) restored = state.values;
    }
  } catch { /* URL switching works without browser storage too. */ }

  window.FlowerLocale = {
    english,
    choose: (fr, en) => english ? en : fr,
    remember: (key, snapshot) => capture.set(key, snapshot),
    previous: key => restored[key]
  };
  document.querySelectorAll("[data-language]").forEach(button => {
    const target = button.dataset.language;
    button.setAttribute("aria-pressed", String(language === target));
    button.addEventListener("click", () => {
      if (language === target) return;
      const address = new URL(location.href);
      address.searchParams.set("lang", target);
      try { localStorage.setItem(preference, target); } catch { /* The URL carries the selection. */ }
      try {
        const values = Object.fromEntries([...capture].map(([key, snapshot]) => [key, snapshot()]));
        sessionStorage.setItem(pending, JSON.stringify({target: address.href, values}));
      } catch { /* The new page will use its initial simulation state. */ }
      location.assign(address.href);
    });
  });
})();
