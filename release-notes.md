## [0.3.093] - 2026-12-17

### Fixed

- Jobs: BambooHR boards that redirect to BambooHR's own marketing site no longer add non-job rows. The parser accepts only real job links on customer boards, rejects BambooHR's own site, and ignores navigation, signup, login and marketing pages. A malformed BambooHR API response now reports an error instead of an empty board.
- Jobs: BambooHR API rows now read the alternate location fields, turn the location type into Onsite, Remote or Hybrid, fill the work type, and use the board's site name instead of its hostname as the company.
- Jobs: the Game Jobs board now reads its full RSS feed instead of only the three homepage cards. It parses the title, company, location and contract type, recovers the company from the description when needed, keeps game art roles, and marks a failed feed read as an error so a short outage cannot remove existing rows.
- Jobs: company names that are only an applicant-tracking hostname, such as a studio's BambooHR address, are repaired to a readable studio name. Duplicate rows now prefer the readable company name.
- Jobs: a cleanup pass at the end of each refresh drops known non-job rows from BambooHR marketing pages and Game Jobs navigation or tagline cards, and repairs hostname company names. The availability pass marks existing non-job rows unavailable, so a normal refresh clears them without a host command.
- Jobs: the static noise filter now rejects these non-job provider rows before they reach the feed.

### Changed

- Tests: added regression tests for non-job row cleanup, hostname company repair, BambooHR link and API parsing, the Game Jobs RSS feed, and the finalize cleanup pass.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.092. Existing bad rows clear on the next normal refresh after the update; no host command is needed. The page count near 8,965 is the feed size divided by four rows per page, not a separate source of 8,965 jobs. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
