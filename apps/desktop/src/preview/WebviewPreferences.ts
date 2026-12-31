/** The picker preload runs in its own JavaScript world; PageWorld.ts holds what must run in the page's. */
// Electron lacks the browser-owned FedCM account chooser; disable it so sites use the popup fallback.
export const PREVIEW_WEBVIEW_PREFERENCES =
  "contextIsolation=true,sandbox=true,nodeIntegration=false,disableBlinkFeatures=FedCm";
