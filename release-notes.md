## [0.3.076] - 2026-12-06

> Desktop rollup: this section restates the desktop-facing changes from 0.3.072–0.3.074, which shipped to the container channel without a desktop release, together with the changes in 0.3.076.

### Fixed

- A source that asks for the browser is no longer fetched over plain HTTP. A browser-requested start page now renders in the bundled browser instead of being downloaded by the plain HTTP downloader with every browser counter at zero, and a crawl whose page never renders fails the packaged lane instead of passing.
- When the crawler cannot load its browser module, the source is recorded as `browser_unavailable` with no pages fetched and stays out of the browser fallback queue, instead of being downloaded as static HTML and reported as a site failure that re-queues it for the browser it never got.
- The crawler runs one Scrapy source tree. The packaged runtime-pins lane now runs the same active version tree the app runs instead of the `ship/app/runtime-bootstrap` copy, and startup repair no longer fills a version tree's crawler sources from that copy; the copy keeps only the files the runtime-bootstrap mirror owns, so a repair can no longer mix two builds' crawler code, and a version tree that loses its Scrapy runner now fails its health check and rolls back at startup instead of reporting healthy.
- Startup events no longer overwrite each other when the launcher, the app and the browser write at the same time. Appends to the startup journal are serialized across those processes, so the readiness row is written whole instead of occasionally containing a partial row.

### Changed

- Every desktop release file is now named from one checked-in list: the portable ZIP, the ship recovery ZIP, the Windows and Linux update manifests and the Linux AppImage. The Windows channel workflow writes the ship recovery ZIP itself, and the release workflow still uploads and verifies all five assets together, so a rename cannot leave one build step writing or uploading an older name.
- A release now waits for every kind of build before it appears. The Windows files, the Linux AppImage and the container image all have to finish before the release is published, so a release can no longer go public with only its Windows files when another build failed.
- The Umbrel app-store entry for an update now describes the update being installed instead of the previous release, so installing Baluffo through the private app store shows what changed in the version on offer.
- The container image no longer ships the repository's development tooling apart from the one import the running app reads, so only that import can still change it.

### Notes

- The same-origin Linux container, GHCR multi-arch image publishing, wildcard browser CORS allow headers, and desktop localhost bridge compatibility all stay as they are. A mismatched Scrapy or Playwright install is refused like any other missing browser, and no feed, saved job, note, or synced row changes format.
- The Linux container image builds again. The browser component used by the packaged browser checks needed a system library the image was not installing; that fix is container-only and does not change desktop behavior.
