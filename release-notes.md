## [0.3.098] - 2026-12-19

### Added

- Location lookup: added a shared tracked city-country lookup used by Google Sheets rows and by scraped provider and static rows. It covers common game-industry cities, regions, aliases and country codes, so a city-only row fills a country only when the lookup or the location text justifies it.

### Changed

- Location parsing: cleaned parsing across Google Sheets and provider, static, social and structured source adapters. The parser handles `City, Country`, `City, State, Country`, `City, ST`, hybrid and onsite and remote qualifiers, and rejects company names, careers-page text, site navigation and other non-location text.
- Location rules: US state and Canadian province codes now win over unrelated city-country guesses in a `City, ST` pair (for example Paris, TX; Dublin, OH; Athens, GA; Cambridge, MA; Troy, MI; and Richmond, BC), while explicit country matches such as Delft, NL and Vancouver, CA still resolve to the country.
- Remote rules: a pure Remote value no longer stores "Remote" as a city or country. It leaves city and country blank, sets work type Remote, and uses the summary "Remote". Country-qualified Remote values keep the justified country and show "Remote, US" or a similar summary. Hybrid and onsite values keep their real city.
- Unknown and placeholder cleanup: "Unknown" and "N/A" no longer appear as country values or in summaries, and "Remote" is no longer stored as a city or country. Pure Remote rows keep a "Remote" or country-qualified summary. A blank stays blank, and the cleanup no longer invents a country for an unresolved city.

### Fixed

- Published feed cleanup: finalization now re-cleans location fields for every published row on each run, including rows refreshed during the final commit. The cleanup is idempotent: a second run leaves the same rows unchanged. On a copy of the live snapshot of 39,280 rows, the first run corrected 5,547 rows and a second run corrected none. Unknown countries went from 29 to 0, Remote pseudo-countries from 262 to 0, empty summaries from 3,764 to 2,948, and "Remote, US" summaries rose from 0 to 1,436.
- Adapter location fixes: BambooHR summaries use the normalized country, Teamtailor JSON-LD keeps Delft in the Netherlands, Djinni remote rows stop using "Remote" as a country, static detail pages no longer invent Japan for Tokyo or "Unknown" for missing countries, and social, Google Sheets and static card parsers use the shared location rules.
- Location noise: page text, company and studio names, navigation words and platform words that leaked into cities are removed or blanked more consistently, while valid multi-city values, compound city names and regional names stay intact.
- Regression coverage: added lookup, parser, adapter and finalization tests for the shared lookup contract, state-code collisions, Remote country handling, blank and Unknown rules, and idempotent cleanup of a dirty published snapshot.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.097. Existing published rows are cleaned automatically on the next run, and later runs keep the cleaned result. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
