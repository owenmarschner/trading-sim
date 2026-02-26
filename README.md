# Trading Sim

Remote multiplayer trading simulator with 3 correlated products (`A`, `B`, `C`), FastAPI backend, React/TypeScript frontend, and server-authoritative WebSocket state.

## Monorepo Layout

- `backend/` FastAPI + WebSocket engine + scheduler
- `frontend/` React + TypeScript (Vite)

## Core Features

- Session-based multiplayer with URL params (`session`, `role`)
- Roles:
  - `mover`: can move A manually (when auto is OFF), toggle auto mode, set betas, reset sim
  - `trader`: can click book liquidity to trade
  - additional users become `spectator`
- Three products with fixed depth ladder and 2-tick spread
- User trades deplete clicked liquidity and do not refill on their own; levels only change again through additional trades or price movement
- Position + average cost + realized/unrealized/total PnL per product
- Trade ticker (last 100 user trades)
- Timed trading sessions (any positive integer minutes) started by trader with zeroed positions/PnL at session start
- Session history ranked by PnL per minute including timestamp, trades, volume, and beta values used
- Frontend tabs for live trading, history, and how-to guide
- Random starting mid prices for A/B/C (uniform integer ticks in `[50, 300]`) per new simulator session

## Automatic Mode + Timing Cycle

When automatic mode is ON:

- A move is scheduled at each server minute boundary.
- 2-minute alternating cycle:
  - `NEWS_MINUTE`: a news item is published 20s before the minute boundary, and the move at the boundary matches hint direction/range.
  - `SILENT_MINUTE`: no news, move at boundary is random.
- Move distribution (independent each minute):
  - direction: 50/50 up/down
  - magnitude: uniform integer ticks in `[5, 15]`
- A moves via natural tick-walk animation (not instant jump).
- B and C follow with delays using betas:
  - `dB = round(betaBA * dA)` after ~12s
  - `dC = round(betaCA * dA)` after ~25s

Manual mover-initiated A moves (auto OFF) use the same natural walk + delayed B/C follow pipeline.

## Shared Server Clock

Snapshots include server clock fields used by clients:

- `clock.serverTimeMs`
- `clock.nextEventType` (`NEWS` or `MOVE`)
- `clock.nextEventTimeMs`
- `clock.nextMoveTimeMs`
- `clock.cycleMinuteType` (`NEWS_MINUTE` or `SILENT_MINUTE`)

Frontend computes a clock offset from snapshots so all users see aligned countdowns.

## Local Run

### Backend

```bash
cd backend
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn main:app --reload --host 0.0.0.0 --port 8000
```

### Frontend

```bash
cd frontend
npm install
npm run dev
```

Set frontend websocket URL:

```bash
# frontend/.env
VITE_WS_URL=ws://127.0.0.1:8000/ws
```

## Join URLs

- `http://localhost:5173/?session=ABC123&role=mover`
- `http://localhost:5173/?session=ABC123&role=trader`
- `http://localhost:5173/?session=ABC123&role=auto`

If role is omitted/auto, first join becomes mover, second trader, others spectators.

## API

- `GET /health`
- `POST /session/create` returns `sessionId` and role links
- `WS /ws`

Client messages:

- `join`
- `set_click_qty`
- `move_driver`
- `trade`
- `toggle_auto`
- `set_betas`
- `reset`
- `start_trading_session` with any positive integer `durationMinutes`

## Backend Config

- `PORT` (default `8000`)
- `CORS_ORIGINS` (default `*`)
- `PUBLIC_FRONTEND_URL` (default `http://localhost:5173`)
- `DEPTH` (default `10`)
- `TICK_SIZE` (default `1`)
- `ORDER_ACTION_SEC` (default `0.5`)
- `B_FOLLOW_DELAY_SEC` (default `12`)
- `C_FOLLOW_DELAY_SEC` (default `25`)
- `BETA_BA` (default `0.8`)
- `BETA_CA` (default `-0.4`)
- `POSITION_LIMIT` (default `200`)

## Deploy Notes (Remote Multiplayer)

- Backend must run on a public host with WebSocket support.
- Use HTTPS/WSS in production.
- Frontend must be built with `VITE_WS_URL=wss://<backend>/ws`.
- Sessions are in-memory: use single backend instance (or sticky routing) for MVP.
