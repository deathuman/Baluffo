# Automatic Reclaim: Open Experience Detail

> - **Class:** companion detail for the shipped reclaim operation
> - **Trigger:** implementing or reviewing the reclaim dialog's ETA, its focus and inert
>   handling, or its per-phase copy
> - **Verified against:** `928c70c9` (the follow-up reads checked in source)
> - **Status:** Parked until the next reclaim UX pass — the shipped dialog, its 3 s
>   follow-up cadence, and its five-failure stop are done; the items below are not
> - **Not canonical for:** the operation's rules, which live in
>   [`../storage-contract.md`](../storage-contract.md) §Automatic reclaim, or its routes,
>   which live in [`../admin-bridge-api.md`](../admin-bridge-api.md)

What is still missing, with the constraint that decided it. Everything else this file
once described — the modal's Stop/Hide exits, `aria-live` phase line, reload recovery,
restart settlement, and the desktop inline panel — is shipped and owned by the storage
contract.

## 1. Slow-copy ETA

The copy scales with the file, so on a slow disk it runs for tens of minutes. The dialog
currently shows the phase line, `tablesDone / tablesTotal`, and the staging size as it
grows, and deliberately no estimate: `storage-reclaim-dialog.js` says a number would lie
while the disk is stalled.

A real ETA is the last two reads (`Delta stagedBytes / Delta ms`) extrapolated to
`currentGenerationEstimatedBytes` plus non-feed allocation — both already verdict inputs,
so no extra scan. It may only appear with trustworthy inputs: verdict `live`,
`countsKnown: true`, at least 10 s elapsed, and staging at least 10 % of target. A sample
rate that collapses below 5 % of the previous sample suppresses it until it recovers, so
a stalled disk reads as slow rather than as a fixed "2 minutes remaining". `installing`
and `deleting-backup` never show one: they are bounded, uninterruptible steps.

## 2. Modal focus and background

The container modal is a `role="dialog"` element toggled with `hidden`, not a native
`<dialog>`, so it has no free `::backdrop`, inert background, or ESC handling. Remaining:
make the background inert so Tab and scroll cannot reach the app behind it, move focus to
the primary action on open and return it to the storage panel on close, and block ESC, a
scrim click, and `cancel` while the run is live — the modal is the only view of a running
copy, so **Hide** and **Stop** stay the exits.

## 3. Per-phase "cannot be interrupted" copy

The phases that cannot be interrupted — `installing`, `verifying`, `deleting-backup` —
say so in the storage contract but not in the dialog body. State it once per phase beside
the phase line.

## Test cases still owed

- The ETA is suppressed when `countsKnown` is false, the verdict is cached or stalled, or
  the sample rate collapses, and shown when both samples are clean.
- `installing` and `deleting-backup` show no ETA.
- Focus lands on the primary action on open and returns to the panel on close; ESC, a
  scrim click, and `cancel` do not close a live run.

Everything else in the original case list — dialog open/close, Stop visibility by phase,
single-flight, reload recovery, restart settlement, `backup-exists`, and the desktop
inline scope — is shipped and pinned by `tests/frontend/unit/admin-storage-reclaim-dialog.test.mjs`
and `admin-storage-reclaim-follow-up.test.mjs`.
