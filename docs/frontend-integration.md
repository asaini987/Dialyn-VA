# Frontend Integration

How the `Dialyn-frontend` (Next.js dashboard) talks to this backend today. The
two repos are deployed/run separately; the frontend reaches the backend over
plain HTTP.

## Configuration

- Frontend env: `NEXT_PUBLIC_API_BASE_URL` (in `Dialyn-frontend/.env.local`),
  currently `http://localhost:80`.
- Backend default dev port is `80` when run via `python app/main.py`, or `8000`
  when run via the documented `uvicorn ... --port 8000` command. **Make sure the
  frontend's base URL matches the port the backend is actually listening on.**
- CORS on the backend is currently `*` (dev only).

## API contract (what the frontend uses)

### `GET /api/calling/appointments` — live appointments feed
Returns the full appointments list from `appointments.json`:

```json
[
  { "patient_name": "Jane Smith", "doctor_name": "Dr. Sarah Jenkins", "date": "2026-02-25", "time": "14:30" }
]
```

- The dashboard polls this every **1.5s** (`fetchLatestAppointments` in
  `src/lib/appointmentsApi.ts`) and renders the results in the calendar +
  appointments list.
- The client probes a list of candidate paths and caches the first that returns
  JSON; `/api/calling/appointments` is the one this backend serves.
- Connection status ("Live" / "Backend disconnected") is derived from whether
  these polls succeed.

### `POST /api/calling/make-call` — trigger an outbound call
Body: `{ "to_number": "+15551234567" }`. Used by `makeCall()` in
`src/lib/api.ts`. The frontend only checks for a 2xx response.

## What's live vs. mocked on the dashboard

| Dashboard area | Source | Status |
|----------------|--------|--------|
| Appointments list + calendar | `GET /api/calling/appointments` (polled) | **Live** — real bookings appear here. |
| Outbound call trigger | `POST /api/calling/make-call` | **Live**. |
| Call log table | `src/data/mockCalls.ts` (`MOCK_CALLS`) | **Mocked** — backend has no call-records endpoint yet. |
| KPI/stats cards | derived from `MOCK_CALLS` + live appointments | **Partly mocked**. |
| Booking status (Confirmed/Rescheduled/Cancelled), calendar sync, eventId | synthesized client-side | **Mocked** — backend only stores name/doctor/date/time; everything is shown as "Confirmed" / "Synced". |
| Transcripts, intent, outcome, duration | `MOCK_CALLS` | **Mocked**. |

## End-to-end demo flow (what actually works today)

1. Start the backend (with ngrok + Twilio configured) and the frontend.
2. Place a call (outbound via the dashboard button / `make-call`, or inbound to
   the Twilio number).
3. The caller books an appointment in conversation; the agent calls
   `book_appointment` live.
4. Within ~1.5s the new appointment appears in the dashboard's appointments list
   and calendar via the polling feed.

This demonstrates the intelligent agent booking into a backend that the UI reads
in near real time. Note the booking is written to a local JSON file purely to
prove the capability — a real customer deployment would point the
`book_appointment` tool at their scheduling system (the agent/tool schema is
unchanged; only `db_book_appointment` is swapped).

## To fully de-mock the dashboard (Phase 2)

The call log, KPIs, transcripts, and non-"Confirmed" booking statuses need the
backend to **persist call records** and expose them. That work is tracked in
[roadmap.md](./roadmap.md) under Phase 2 (Supabase/Postgres + call records). Once
a `call_records` endpoint exists, `MOCK_CALLS` can be replaced with a live feed
the same way appointments already are.
