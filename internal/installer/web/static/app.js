(() => {
  "use strict";

  const csrfMeta = document.querySelector('meta[name="csrf-token"]');
  const csrfToken = csrfMeta ? csrfMeta.getAttribute("content") || "" : "";

  function activateSection(id) {
    const buttons = document.querySelectorAll("[data-section-target]");
    const panels = document.querySelectorAll("[data-section]");
    buttons.forEach((btn) => {
      const active = btn.getAttribute("data-section-target") === id;
      btn.classList.toggle("is-active", active);
      btn.setAttribute("aria-current", active ? "step" : "false");
    });
    panels.forEach((panel) => {
      const active = panel.getAttribute("data-section") === id;
      panel.classList.toggle("is-active", active);
      panel.hidden = !active;
    });
  }

  document.querySelectorAll("[data-section-target]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const target = btn.getAttribute("data-section-target");
      if (target) {
        activateSection(target);
      }
    });
  });

  // Expose minimal local API helper with automatic CSRF token injection.
  window.mylcaInstaller = {
    activateSection,
    csrfToken: () => csrfToken,
    fetchJSON: async (url, options = {}) => {
      const headers = new Headers(options.headers || {});
      const method = (options.method || "GET").toUpperCase();
      if (method !== "GET" && method !== "HEAD") {
        headers.set("X-CSRF-Token", csrfToken);
      }
      const res = await fetch(url, { ...options, headers });
      if (!res.ok) {
        const text = await res.text();
        throw new Error(text || `HTTP ${res.status}`);
      }
      if (res.status === 204) {
        return null;
      }
      return res.json();
    },
  };
})();
