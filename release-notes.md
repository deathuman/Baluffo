## [0.3.084] - 2026-12-13

### Changed

- This release carries the 0.3.083 changes under a new version string, with no application code change. The 0.3.083 arm64 image build failed, so the `:latest` image tag stayed on 0.3.082. The code and the behaviour you see are the same as 0.3.083; only the version string and the image are new.
- The container image now builds each platform on its own native runner and joins the two images into one multi-architecture index. This is the first release built that way. The image contents and the runtime behaviour are the same.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.083. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
