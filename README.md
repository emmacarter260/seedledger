# Seedledger

Allotment garden records: sowing dates, bed plans and harvest notes for one gardening group. Public read-only view, with a live sync channel for
the group's devices.

## What it serves

- `/` — the ledger: sections, lists and notes, with a
  client-side search box.
- `/api/routes`, `/api/entries` — JSON views for the widgets.
- `/api/status` — service status plus route-mirror latency samples
  per carrier network, so the widgets can show which mirror is
  quickest.
- `/healthz` — plain liveness check.
- `/api/seed-sync` — the sync channel. Group devices hold
  one long-lived connection open, authenticate with the group key,
  and receive edits and ticks as they happen.
- `/api/seed-stream` — the same feed as plain HTTP streams
  for devices on networks that will not hold the sync connection
  open: one long download response, with uploads sent either as
  one streaming request or as numbered packets.

## Running it

No dependencies; any Node.js 18+ will do.

```sh
cp config.example.json config.json   # set the port and the group key
node app.js
```

Configuration can also come from the environment (`PORT`,
`SEEDLEDGER_KEY`, `SEEDLEDGER_SYNC_PATH`, `SEEDLEDGER_STREAM_PATH`),
which is handy when the hosting panel assigns the port.

## Layout

- `app.js` — HTTP server, status endpoints, mirror sampling.
- `lib/entries.js` — sections, lists, page rendering.
- `lib/seed-sync.js` — the sync channel.
- `lib/seed-stream.js` — the HTTP stream channel.
- `lib/lookup.js` — outbound destination checks for enrichment
  lookups (notices, timetables, cover art).
