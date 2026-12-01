## [0.3.071] - 2026-12-01

### Fixed

- Portable builds no longer include generated Playwright browser-cache `debug.log` files, so the ZIP and extracted app no longer carry a multi-megabyte diagnostic log that was never used at runtime.

### Notes

- This is a packaging-only change. The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. No feed, saved job, note, or synced row changes format.
