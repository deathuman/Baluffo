## [0.3.102] - 2026-12-20

### Non-job filtering

- NetEase career-blog links: editorial article links with `/top-content/` paths are rejected by URL in rendered cards, static lanes, detail links and finalize, while real hiring slugs are kept (including `/blog/we-are-hiring`, `/blog/jobs`, `/press/join-our-team` and `/careers/news/join-us`). The editorial-title guard rejects how-to, tips-for and how-leaders headlines without dropping role titles.
- Shared classifier: fetch and finalize now use the same non-job classifier, and finalize reports removals per group in `nonJobRowsRemovedByGroup` alongside `nonJobRowsRemoved`. Fixed `is_non_job_provider_row` so it catches live non-job rows instead of matching none.
- Adapter fixes: Wolf Haus Games no longer imports PC Gamer, Polygon and GamingTrend articles; Linktree keeps only real job links and repairs the company name and title prefix on the 17 real Linktree jobs; CyberAgent event and seminar pages are rejected unless they are real job openings.
- Static and social cleanup: shared static lanes remove site chrome, legal pages, language switchers, social links, photos, numeric and placeholder links across all sources. LinkedIn `/feed/update/` posts and share links are rejected.
- Job PDFs: real single-opening job PDFs stay and get clean titles and locations; guide PDFs and other non-job PDFs are rejected.
- Finalize cleanup: finalization removes already-published non-job rows for every group, including rows carried from the previous feed, reports the removals and stays idempotent: a second pass removes 0 rows and keeps real jobs. On a live-sized 39,573-row verification set, 656 non-job rows were removed and 38,917 rows stayed.
- Most Recent sorting: dated rows now come first, newest posted date first, and rows with a blank posted date come after them instead of being hidden. Fetched time no longer stands in for a missing posted date.

### Storage and integrity

- Cleanup time budget warning: the time budget now counts only cleanup's own run time, not time spent waiting behind a running pipeline, so the false Action Center warning is gone. The warning still fires when storage growth exceeds the budget or the cleanup run itself overruns.
- Incomplete integrity check: an integrity check that cannot finish within its 120-second budget is reported as `incomplete` instead of a failed check, and no longer looks like a storage failure.

### Notes

- No data format changed for feeds, saved jobs, notes or synced rows. Existing published rows are cleaned on the next finalize run. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
