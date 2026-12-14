## [0.3.088] - 2026-12-14

### Changed

- Discovery: a source that read its board from the seed's own URL, from a directory feed, or from a GameDevMap recovery or rendered page now keeps that evidence label. Before, the merge dropped the label, so the row lost the recorded reason it was found.
- Discovery: the active and pending counts in a finished run's report now come from the same live view the app summary reads, taken when the run ends. If the split moves after the publish, the report no longer keeps a different tally.
- Release notes: the notes on the release and in the Umbrel app store now come from the changelog section of the version being shipped, and the check compares the text of the notes, not only the heading. An update can no longer offer an empty or older note.
- Release checks: two checks that failed at random now fail only for a real cause, so a red build means a real problem. One shared its fake clock with other threads in the same test process; the other read a list of active watchers that another test could leave set.

### Notes

- No data format changed: feeds, saved jobs, notes and synced rows read and write the same as in 0.3.087. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
