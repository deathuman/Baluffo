## [0.3.111] - 2026-12-22

### Jobs page

- Ten jobs per page: the Jobs list now shows 10 jobs on every page on every screen size. Before, tall filter controls could shrink the page to as few as four rows.
- Empty chips hidden: a job row no longer shows an empty "Unknown" contract chip or type chip. The row keeps its cells and stored values. A company labelled "Unknown" or "Unknown company" now shows a blank company instead of placeholder text.
- Remote jobs: a remote-only job with no city or country now shows "Remote" as its location. Remote jobs that have a city or country keep them.

### Locations and countries

- Workday locations: Workday location slugs now split into city and country, for example Singapore, Palo Alto and Tokyo. Country-and-city forms, multi-word slugs and slugs with several hyphens are parsed, and a listing that only gives a location count uses the location in its link.
- City names that match countries: a city whose name matches a country, such as Singapore, stays a city. A city with an explicit country keeps its city name.
- City and state countries: a city followed by a state code resolves to the right country. "Jackson, MS" resolves to United States, while a lone "MS" stays Montserrat and a lone "NA" stays NA. "British Columbia, CA" keeps Canada instead of resolving to the United States.
- Standard country codes: countries are stored as standard two-letter codes and shown as names; a blank country stays blank. Country names and aliases from the country list resolve to their codes. Saved Jobs keep their existing country labels.

### Job text cleanup

- Company names: company names drop the trailing "_Careers" suffix, so "Tencent_Careers" shows as "Tencent". Curated board names stay unchanged.
- Title slashes: one-sided spaces around a slash in a job title are balanced, so "Artist/ 3D" becomes "Artist / 3D". Compact titles such as "C++/C#" stay compact, and titles with even spacing stay unchanged.
- Location slug guard: location slug parsing now skips URL fragments and very long slugs. Slug parsing stops at 80 characters or 8 separators; at the limit the raw location text is kept unchanged. Two pipeline runs stalled in this path before the guard: 114 of 1,693 sources after 10 minutes, then 51 of 1,693 after 5 minutes.

### Notes

- No new screens, routes or user-facing fields were added. Public feed, saved-job, note and synced-row shapes are unchanged; some location, country, company and title values are cleaner as described above. Browser checks ran on a local 9,782-row feed, not the live host, and the Umbrel host and container were not touched. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
