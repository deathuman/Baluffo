## [0.3.109] - 2026-12-22

### Admin runs and sweep status

- Active sweep in Admin: while an availability sweep runs, Admin shows it in Current Runs directly under its pipeline row. The sweep row shows planned, checked, closed and left counts, plus the current check rate and an estimated time left. The ETA is shown only while the sweep is active, and the sweep activity row now records its pipeline parent so it can be placed under the right pipeline.
- Status route returns the sweep: a status request for a sweep id now returns HTTP 200 with the sweep run id, state (`in_progress`, `completed` or the stopped state), active flag, planned, checked, closed and left counts, stop reason, pipeline run id, mode and timestamps. While the sweep runs it reports live check counts. Before this fix the same request returned 404.
- Sweep row in History: `/ops/history` now includes the active sweep row with `active: true`, its parent pipeline run id and its progress counts. The active row is merged with recent run history without duplicates, so the sweep appears once while it runs and once after it finishes.
- Wider Type column: the Admin Runs/History Type column is wide enough to show the full "Availability sweep" label without ellipsis, and the table's minimum width was raised to match. No other new screens, Runs/Operations rows or user-facing fields were added.
- One sweep child per pipeline: when task state and active history both describe the same sweep, pipeline child rows now dedupe by task type and run id. The pipeline lists the sweep child once instead of twice.
- Local live-shape rehearsal: on a 120-row isolated data folder with the real sweep, lifecycle, feed and history, a status request returned 200. During the run the status route and Admin row showed `state: in_progress`, `status: running`, `plannedCount: 120`, `checkedCount: 8`, `closedCount: 1`, `leftCount: 112`, and rendered progress `Checking job availability (7%) | planned 120 | checked 8 | closed 1 | left 112 | ETA ~10s left at 727/min`. The Pipeline row rendered directly above the Availability sweep row. After finish the state was `completed` / `succeeded` with 120 checked, 1 closed, 0 left, and History held one sweep row.

### Notes

- No data format changed for public feeds, saved jobs, notes or synced rows. The same-origin Linux container and desktop localhost bridge compatibility stay as they are, GHCR multi-arch image publishing is unchanged, and the app still sends no wildcard browser CORS allow headers to arbitrary external origins.
