/**
 * Temporary bridge while the site moves to Next.js (website/site).
 *
 * The Next.js navbar search opens Docusaurus pages with a full page load and
 * leaves the searched words in sessionStorage ("qf-search-highlight").
 * @cmfcmf/docusaurus-search-local highlights words passed in the router state
 * (`cmfcmfhighlight`), so this module copies them there. It runs when the module
 * is imported, before Docusaurus creates its browser history.
 *
 * Remove together with Docusaurus.
 */
const KEY = 'qf-search-highlight';

if (typeof window !== 'undefined') {
  try {
    const raw = window.sessionStorage.getItem(KEY);
    if (raw) {
      const pending = JSON.parse(raw);
      if (pending && pending.path === window.location.pathname) {
        window.sessionStorage.removeItem(KEY);
        if (Array.isArray(pending.terms) && pending.terms.length > 0) {
          const current = window.history.state || {};
          window.history.replaceState(
            {
              ...current,
              key: current.key || Math.random().toString(36).slice(2, 8),
              state: {
                ...(current.state || {}),
                cmfcmfhighlight: {
                  terms: pending.terms,
                  isDocsOrBlog: Boolean(pending.isDocsOrBlog),
                },
              },
            },
            '',
          );
        }
      }
    }
  } catch {
    // Storage unavailable or malformed: no highlighting, as before.
  }
}
