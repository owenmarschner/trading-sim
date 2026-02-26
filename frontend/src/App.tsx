import { useEffect, useMemo, useRef, useState } from "react";

type AssignedRole = "mover" | "trader" | "spectator";
type RequestedRole = "mover" | "trader" | "auto";

type BookLevel = {
  levelIndex: number;
  price: number;
  size: number;
};

type BookRange = {
  minTick: number;
  maxTick: number;
};

type ProductSnapshot = {
  symbol: "A" | "B" | "C";
  tickSize: number;
  depth: number;
  midTick: number;
  betaToDriver: number | null;
  bids: BookLevel[];
  asks: BookLevel[];
  bestBid: number;
  bestAsk: number;
  mid: number;
};

type PositionSnapshot = {
  pos: number;
  avgPrice: number;
  mid: number;
  unrealized: number;
  realized: number;
  total: number;
  limit: number;
};

type NewsSnapshot = {
  text: string;
  directionHint: "UP" | "DOWN";
  magnitudeMin: number;
  magnitudeMax: number;
  publishTime: number;
  moveTime: number;
};

type ClockSnapshot = {
  serverTimeMs: number;
  nextEventType: "NEWS" | "MOVE" | null;
  nextEventTimeMs: number | null;
  nextMoveTimeMs: number | null;
  cycleMinuteType: "NEWS_MINUTE" | "SILENT_MINUTE" | null;
};

type ActiveTradingSessionSnapshot = {
  runId: number;
  durationMinutes: number;
  startTimeMs: number;
  endTimeMs: number;
  startTimeIso: string;
  endTimeIso: string;
  betaBA: number;
  betaCA: number;
  tradesExecuted: number;
  volumeTraded: number;
};

type TradingSessionHistorySnapshot = {
  runId: number;
  durationMinutes: number;
  startTimeMs: number;
  endTimeMs: number;
  startTimeIso: string;
  endTimeIso: string;
  totalPnl: number;
  pnlPerMinute: number;
  tradesExecuted: number;
  volumeTraded: number;
  betaBA: number;
  betaCA: number;
};

type SnapshotState = {
  sessionId: string;
  roles: Record<string, AssignedRole>;
  connectedUsers: { userId: string; name: string; role: AssignedRole }[];
  products: Record<"A" | "B" | "C", ProductSnapshot>;
  traderState: {
    clickQty: number;
    positions: Record<"A" | "B" | "C", PositionSnapshot>;
  };
  trades: {
    timestamp: string;
    product: "A" | "B" | "C";
    side: "BUY" | "SELL";
    price: number;
    qty: number;
  }[];
  autoModeEnabled: boolean;
  betas: {
    betaBA: number;
    betaCA: number;
  };
  news: NewsSnapshot | null;
  clock: ClockSnapshot;
  scheduled?: {
    minuteScheduler: boolean;
    aWalk: boolean;
    bFollow: boolean;
    cFollow: boolean;
    newsTimer: boolean;
    tradingSessionTimer: boolean;
  };
  activeTradingSession: ActiveTradingSessionSnapshot | null;
  tradingSessionHistory: TradingSessionHistorySnapshot[];
};

type ServerMessage =
  | { type: "snapshot"; state: SnapshotState }
  | { type: "joined"; userId: string; role: AssignedRole; sessionId: string }
  | { type: "error"; message: string };

const WS_URL = import.meta.env.VITE_WS_URL ?? "ws://127.0.0.1:8000/ws";
const RECONNECT_DELAY_MS = 1500;
const BOOK_PADDING_TICKS = 25;
type UiTab = "trading" | "history" | "howto";

function parseRequestedRole(roleParam: string | null): RequestedRole {
  if (roleParam === "mover" || roleParam === "trader") {
    return roleParam;
  }
  return "auto";
}

function fmt(value: number): string {
  return value.toFixed(2);
}

function toTick(price: number, tickSize: number): number {
  return Math.round(price / tickSize);
}

function formatCountdown(msRemaining: number): string {
  const totalSeconds = Math.max(0, Math.ceil(msRemaining / 1000));
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  return `${String(minutes).padStart(2, "0")}:${String(seconds).padStart(2, "0")}`;
}

function formatClockTime(epochMs: number): string {
  return new Date(epochMs).toLocaleTimeString();
}

function formatDateTime(epochMs: number): string {
  return new Date(epochMs).toLocaleString();
}

function App() {
  const params = useMemo(() => new URLSearchParams(window.location.search), []);
  const initialSessionId = params.get("session")?.toUpperCase() || "DEMO01";
  const requestedRole = parseRequestedRole(params.get("role"));

  const clientName = useMemo(() => {
    const existing = localStorage.getItem("trading_sim_name");
    if (existing) {
      return existing;
    }
    const generated = `trader-${Math.random().toString(36).slice(2, 8)}`;
    localStorage.setItem("trading_sim_name", generated);
    return generated;
  }, []);

  const wsRef = useRef<WebSocket | null>(null);
  const [status, setStatus] = useState<"connecting" | "connected" | "disconnected">("connecting");
  const [lastError, setLastError] = useState<string>("");
  const [snapshot, setSnapshot] = useState<SnapshotState | null>(null);
  const [clickQtyInput, setClickQtyInput] = useState<number>(10);
  const [assignedRole, setAssignedRole] = useState<AssignedRole | null>(null);
  const [clockOffsetMs, setClockOffsetMs] = useState<number>(0);
  const [renderNowMs, setRenderNowMs] = useState<number>(Date.now());
  const [betaBAInput, setBetaBAInput] = useState<string>("0.8");
  const [betaCAInput, setBetaCAInput] = useState<string>("-0.4");
  const [bookRanges, setBookRanges] = useState<Record<"A" | "B" | "C", BookRange> | null>(null);
  const [activeTab, setActiveTab] = useState<UiTab>("trading");
  const [sessionDurationMinutes, setSessionDurationMinutes] = useState<number>(10);

  useEffect(() => {
    let isActive = true;
    let reconnectTimer: number | null = null;

    const connect = () => {
      if (!isActive) {
        return;
      }

      setStatus("connecting");
      const ws = new WebSocket(WS_URL);
      wsRef.current = ws;

      ws.onopen = () => {
        setStatus("connected");
        setLastError("");
        ws.send(
          JSON.stringify({
            type: "join",
            sessionId: initialSessionId,
            role: requestedRole,
            name: clientName,
          })
        );
      };

      ws.onmessage = (event) => {
        try {
          const msg = JSON.parse(event.data) as ServerMessage;
          if (msg.type === "snapshot") {
            setSnapshot(msg.state);
            setClockOffsetMs(msg.state.clock.serverTimeMs - Date.now());
            return;
          }
          if (msg.type === "joined") {
            setAssignedRole(msg.role);
            return;
          }
          if (msg.type === "error") {
            setLastError(msg.message);
          }
        } catch {
          setLastError("Failed to parse server message");
        }
      };

      ws.onerror = () => {
        setLastError(`WebSocket error to ${WS_URL}`);
      };

      ws.onclose = () => {
        if (!isActive) {
          return;
        }
        setStatus("disconnected");
        reconnectTimer = window.setTimeout(connect, RECONNECT_DELAY_MS);
      };
    };

    connect();

    return () => {
      isActive = false;
      if (reconnectTimer !== null) {
        window.clearTimeout(reconnectTimer);
      }
      if (wsRef.current) {
        wsRef.current.close();
      }
      wsRef.current = null;
    };
  }, [clientName, initialSessionId, requestedRole]);

  useEffect(() => {
    if (snapshot) {
      setClickQtyInput(snapshot.traderState.clickQty);
    }
  }, [snapshot?.traderState.clickQty]);

  useEffect(() => {
    if (snapshot) {
      setBetaBAInput(snapshot.betas.betaBA.toFixed(2));
      setBetaCAInput(snapshot.betas.betaCA.toFixed(2));
    }
  }, [snapshot?.betas.betaBA, snapshot?.betas.betaCA]);

  useEffect(() => {
    if (!snapshot) {
      return;
    }

    setBookRanges((prev) => {
      let changed = prev === null;
      const next: Record<"A" | "B" | "C", BookRange> = prev
        ? { ...prev }
        : {
            A: { minTick: 0, maxTick: 0 },
            B: { minTick: 0, maxTick: 0 },
            C: { minTick: 0, maxTick: 0 },
          };

      for (const symbol of ["A", "B", "C"] as const) {
        const product = snapshot.products[symbol];
        const ticks = [...product.bids, ...product.asks].map((level) => toTick(level.price, product.tickSize));
        const productMinTick = Math.min(...ticks) - BOOK_PADDING_TICKS;
        const productMaxTick = Math.max(...ticks) + BOOK_PADDING_TICKS;
        const existing = prev?.[symbol];

        if (!existing) {
          next[symbol] = { minTick: productMinTick, maxTick: productMaxTick };
          changed = true;
          continue;
        }

        const minTick = Math.min(existing.minTick, productMinTick);
        const maxTick = Math.max(existing.maxTick, productMaxTick);
        if (minTick !== existing.minTick || maxTick !== existing.maxTick) {
          next[symbol] = { minTick, maxTick };
          changed = true;
        }
      }

      return changed ? next : prev;
    });
  }, [snapshot]);

  useEffect(() => {
    const timer = window.setInterval(() => {
      setRenderNowMs(Date.now());
    }, 1000);
    return () => window.clearInterval(timer);
  }, []);

  const myRole: AssignedRole = useMemo(() => {
    if (assignedRole) {
      return assignedRole;
    }
    if (!snapshot) {
      return requestedRole === "auto" ? "spectator" : requestedRole;
    }
    const me = snapshot.connectedUsers.find((u) => u.name === clientName);
    if (me) {
      return me.role;
    }
    return requestedRole === "auto" ? "spectator" : requestedRole;
  }, [assignedRole, clientName, requestedRole, snapshot]);

  const canMove = myRole === "mover";
  const canTrade = myRole === "trader";
  const autoModeEnabled = snapshot?.autoModeEnabled ?? false;
  const canMoveManually = canMove && !autoModeEnabled;

  const estimatedServerNowMs = renderNowMs + clockOffsetMs;
  const nextEventType = snapshot?.clock.nextEventType ?? null;
  const nextEventTimeMs = snapshot?.clock.nextEventTimeMs ?? null;
  const nextMoveTimeMs = snapshot?.clock.nextMoveTimeMs ?? null;
  const cycleMinuteType = snapshot?.clock.cycleMinuteType ?? null;

  const countdownLabel = useMemo(() => {
    if (!snapshot || !autoModeEnabled || !nextEventType || !nextEventTimeMs) {
      return "Automatic mode OFF";
    }
    const noun = nextEventType === "NEWS" ? "News" : "Move";
    return `Next: ${noun} in ${formatCountdown(nextEventTimeMs - estimatedServerNowMs)}`;
  }, [snapshot, autoModeEnabled, nextEventType, nextEventTimeMs, estimatedServerNowMs]);

  const activeTradingSession = snapshot?.activeTradingSession ?? null;
  const tradingSessionHistory = snapshot?.tradingSessionHistory ?? [];
  const activeSessionRemainingMs =
    activeTradingSession !== null ? activeTradingSession.endTimeMs - estimatedServerNowMs : null;
  const liveTotalPnl = useMemo(() => {
    if (!snapshot) {
      return 0;
    }
    return (["A", "B", "C"] as const).reduce(
      (acc, symbol) => acc + snapshot.traderState.positions[symbol].total,
      0
    );
  }, [snapshot]);

  const send = (payload: object) => {
    const ws = wsRef.current;
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      setLastError("Socket is not connected");
      return;
    }
    ws.send(JSON.stringify(payload));
  };

  const sendMove = (deltaTicks: number) => {
    if (!canMoveManually) {
      return;
    }
    send({ type: "move_driver", deltaTicks });
  };

  const updateClickQty = (nextQty: number) => {
    setClickQtyInput(nextQty);
    if (!canTrade || nextQty <= 0) {
      return;
    }
    send({ type: "set_click_qty", qty: nextQty });
  };

  const sendTrade = (product: "A" | "B" | "C", side: "BUY" | "SELL", levelIndex: number) => {
    if (!canTrade) {
      return;
    }
    const qty = snapshot?.traderState.clickQty ?? clickQtyInput;
    send({ type: "trade", product, side, levelIndex, qty });
  };

  const toggleAuto = () => {
    if (!canMove || !snapshot) {
      return;
    }
    send({ type: "toggle_auto", enabled: !snapshot.autoModeEnabled });
  };

  const applyBetas = () => {
    if (!canMove) {
      return;
    }

    const betaBA = Number(betaBAInput);
    const betaCA = Number(betaCAInput);
    if (!Number.isFinite(betaBA) || !Number.isFinite(betaCA)) {
      setLastError("Betas must be valid numbers");
      return;
    }
    send({ type: "set_betas", betaBA, betaCA });
  };

  const resetSimulation = () => {
    if (!canMove) {
      return;
    }
    send({ type: "reset" });
  };

  const startTradingSession = () => {
    if (!canTrade || activeTradingSession) {
      return;
    }
    const durationMinutes = Math.floor(sessionDurationMinutes);
    if (!Number.isFinite(durationMinutes) || durationMinutes <= 0) {
      setLastError("Session duration must be a positive number of minutes");
      return;
    }
    send({ type: "start_trading_session", durationMinutes });
  };

  return (
    <div className="page">
      <header className="status-bar">
        <div>
          <strong>Session:</strong> {snapshot?.sessionId ?? initialSessionId}
        </div>
        <div>
          <strong>Requested role:</strong> {requestedRole}
        </div>
        <div>
          <strong>Assigned role:</strong> {myRole}
        </div>
        <div>
          <strong>User:</strong> {clientName}
        </div>
        <div>
          <strong>Connection:</strong> <span className={`status ${status}`}>{status}</span>
        </div>
        <div>
          <strong>Auto mode:</strong> {autoModeEnabled ? "ON" : "OFF"}
        </div>
        <div>
          <strong>Cycle:</strong> {cycleMinuteType ?? "-"}
        </div>
        <div>
          <strong>{countdownLabel}</strong>
        </div>
        <div>
          <strong>Next move at:</strong> {nextMoveTimeMs ? formatClockTime(nextMoveTimeMs) : "-"}
        </div>
      </header>

      {snapshot?.news && (
        <section className="news-banner mono">
          <strong>NEWS:</strong> {snapshot.news.text} (
          {snapshot.news.directionHint}{" "}
          {snapshot.news.magnitudeMin === snapshot.news.magnitudeMax
            ? snapshot.news.magnitudeMin
            : `${snapshot.news.magnitudeMin}-${snapshot.news.magnitudeMax}`}
          )
        </section>
      )}

      {lastError && <div className="error-banner">{lastError}</div>}

      <nav className="tab-bar">
        <button className={activeTab === "trading" ? "tab-active" : ""} onClick={() => setActiveTab("trading")}>
          Trading
        </button>
        <button className={activeTab === "history" ? "tab-active" : ""} onClick={() => setActiveTab("history")}>
          History
        </button>
        <button className={activeTab === "howto" ? "tab-active" : ""} onClick={() => setActiveTab("howto")}>
          How To
        </button>
      </nav>

      {activeTab === "trading" && (
        <>
          <section className="controls">
            <div className="card">
              <h2>Mover Controls</h2>
              <div className="button-grid">
                <button disabled={!canMoveManually} onClick={() => sendMove(-5)}>
                  A -5
                </button>
                <button disabled={!canMoveManually} onClick={() => sendMove(-1)}>
                  A -1
                </button>
                <button disabled={!canMoveManually} onClick={() => sendMove(1)}>
                  A +1
                </button>
                <button disabled={!canMoveManually} onClick={() => sendMove(5)}>
                  A +5
                </button>
              </div>
              <p className="hint-text">Manual move is disabled whenever automatic mode is ON.</p>
            </div>

            <div className="card">
              <h2>Auto / Betas / Reset</h2>
              <div className="inline-row">
                <button disabled={!canMove} onClick={toggleAuto}>
                  {autoModeEnabled ? "Disable Auto" : "Enable Auto"}
                </button>
                <button disabled={!canMove} onClick={resetSimulation}>
                  Reset Simulation
                </button>
              </div>
              <div className="beta-grid mono">
                <label>
                  betaBA
                  <input
                    type="number"
                    step="0.1"
                    value={betaBAInput}
                    disabled={!canMove}
                    onChange={(e) => setBetaBAInput(e.target.value)}
                  />
                </label>
                <label>
                  betaCA
                  <input
                    type="number"
                    step="0.1"
                    value={betaCAInput}
                    disabled={!canMove}
                    onChange={(e) => setBetaCAInput(e.target.value)}
                  />
                </label>
                <button disabled={!canMove} onClick={applyBetas}>
                  Apply Betas
                </button>
              </div>
            </div>

            <div className="card">
              <h2>Trader Controls</h2>
              <label className="qty-input-row">
                Click Qty
                <input
                  type="number"
                  min={1}
                  step={1}
                  value={clickQtyInput}
                  disabled={!canTrade}
                  onChange={(e) => updateClickQty(Math.max(1, Number(e.target.value || 1)))}
                />
              </label>
              <div className="trading-session-controls">
                <label className="qty-input-row">
                  Session (minutes)
                  <input
                    type="number"
                    min={1}
                    step={1}
                    value={sessionDurationMinutes}
                    disabled={!canTrade || activeTradingSession !== null}
                    onChange={(e) => setSessionDurationMinutes(Math.max(1, Number(e.target.value || 1)))}
                  />
                </label>
                <button disabled={!canTrade || activeTradingSession !== null} onClick={startTradingSession}>
                  Start Trading Session
                </button>
                {activeTradingSession ? (
                  <div className="session-live mono">
                    <div>
                      <strong>Active:</strong> Run #{activeTradingSession.runId} ({activeTradingSession.durationMinutes}m)
                    </div>
                    <div>
                      <strong>Ends in:</strong>{" "}
                      {activeSessionRemainingMs !== null ? formatCountdown(activeSessionRemainingMs) : "--:--"}
                    </div>
                    <div>
                      <strong>Trades:</strong> {activeTradingSession.tradesExecuted} | <strong>Volume:</strong>{" "}
                      {activeTradingSession.volumeTraded}
                    </div>
                    <div>
                      <strong>Live Total PnL:</strong> {fmt(liveTotalPnl)}
                    </div>
                  </div>
                ) : (
                  <p className="hint-text">No active timed trading session.</p>
                )}
              </div>
            </div>

            <div className="card">
              <h2>Connected Users</h2>
              <ul className="users-list">
                {(snapshot?.connectedUsers ?? []).map((u) => (
                  <li key={u.userId}>
                    {u.name} ({u.role})
                  </li>
                ))}
              </ul>
            </div>
          </section>

          <section className="books-grid">
            {(["A", "B", "C"] as const).map((symbol) => {
              const product = snapshot?.products[symbol];
              const range = bookRanges?.[symbol];
              if (!product || !range) {
                return (
                  <article className="book card" key={symbol}>
                    <h3>{symbol}</h3>
                    <p>Waiting for snapshot...</p>
                  </article>
                );
              }

              const bidSizeByTick = new Map<number, number>();
              const bidLevelByTick = new Map<number, number>();
              const askSizeByTick = new Map<number, number>();
              const askLevelByTick = new Map<number, number>();

              for (const bid of product.bids) {
                const tick = toTick(bid.price, product.tickSize);
                bidSizeByTick.set(tick, bid.size);
                bidLevelByTick.set(tick, bid.levelIndex);
              }
              for (const ask of product.asks) {
                const tick = toTick(ask.price, product.tickSize);
                askSizeByTick.set(tick, ask.size);
                askLevelByTick.set(tick, ask.levelIndex);
              }

              return (
                <article className="book card" key={symbol}>
                  <h3>
                    {symbol} mid={fmt(product.mid)} (bb={fmt(product.bestBid)} ba={fmt(product.bestAsk)})
                  </h3>
                  <div className="ladder-scroll">
                    <table className="ladder">
                      <thead>
                        <tr>
                          <th>Bid Size (SELL)</th>
                          <th>Price</th>
                          <th>Ask Size (BUY)</th>
                        </tr>
                      </thead>
                      <tbody>
                        {Array.from({ length: range.maxTick - range.minTick + 1 }, (_, idx) => range.maxTick - idx).map(
                          (tick) => {
                            const bidSize = bidSizeByTick.get(tick);
                            const askSize = askSizeByTick.get(tick);
                            const bidLevelIndex = bidLevelByTick.get(tick);
                            const askLevelIndex = askLevelByTick.get(tick);
                            const price = tick * product.tickSize;

                            return (
                              <tr key={`${symbol}-tick-${tick}`}>
                                <td>
                                  {bidSize !== undefined && bidLevelIndex !== undefined ? (
                                    <button
                                      className="book-btn bid"
                                      disabled={!canTrade || bidSize <= 0}
                                      onClick={() => sendTrade(symbol, "SELL", bidLevelIndex)}
                                    >
                                      {bidSize}
                                    </button>
                                  ) : (
                                    <span className="empty-cell" />
                                  )}
                                </td>
                                <td className="price-col mono">{fmt(price)}</td>
                                <td>
                                  {askSize !== undefined && askLevelIndex !== undefined ? (
                                    <button
                                      className="book-btn ask"
                                      disabled={!canTrade || askSize <= 0}
                                      onClick={() => sendTrade(symbol, "BUY", askLevelIndex)}
                                    >
                                      {askSize}
                                    </button>
                                  ) : (
                                    <span className="empty-cell" />
                                  )}
                                </td>
                              </tr>
                            );
                          }
                        )}
                      </tbody>
                    </table>
                  </div>
                </article>
              );
            })}
          </section>

          <section className="lower-grid">
            <article className="card">
              <h2>Positions</h2>
              <table className="data-table mono">
                <thead>
                  <tr>
                    <th>Product</th>
                    <th>Pos</th>
                    <th>AvgPrice</th>
                    <th>Mid</th>
                    <th>Unrealized</th>
                    <th>Realized</th>
                    <th>Total</th>
                    <th>Limit</th>
                  </tr>
                </thead>
                <tbody>
                  {(["A", "B", "C"] as const).map((symbol) => {
                    const p = snapshot?.traderState.positions[symbol];
                    if (!p) {
                      return null;
                    }
                    const breach = Math.abs(p.pos) > p.limit;
                    return (
                      <tr key={`pos-${symbol}`} className={breach ? "limit-breach" : ""}>
                        <td>{symbol}</td>
                        <td>{p.pos}</td>
                        <td>{fmt(p.avgPrice)}</td>
                        <td>{fmt(p.mid)}</td>
                        <td>{fmt(p.unrealized)}</td>
                        <td>{fmt(p.realized)}</td>
                        <td>{fmt(p.total)}</td>
                        <td>{p.limit}</td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </article>

            <article className="card">
              <h2>Trade Ticker (last 100)</h2>
              <table className="data-table mono">
                <thead>
                  <tr>
                    <th>Time</th>
                    <th>Product</th>
                    <th>Side</th>
                    <th>Price</th>
                    <th>Qty</th>
                  </tr>
                </thead>
                <tbody>
                  {(snapshot?.trades ?? [])
                    .slice()
                    .reverse()
                    .map((t, idx) => (
                      <tr key={`${t.timestamp}-${idx}`}>
                        <td>{new Date(t.timestamp).toLocaleTimeString()}</td>
                        <td>{t.product}</td>
                        <td>{t.side}</td>
                        <td>{fmt(t.price)}</td>
                        <td>{t.qty}</td>
                      </tr>
                    ))}
                </tbody>
              </table>
            </article>
          </section>
        </>
      )}

      {activeTab === "history" && (
        <section className="card">
          <h2>Trading Session History (sorted by PnL/min)</h2>
          <table className="data-table mono">
            <thead>
              <tr>
                <th>Run</th>
                <th>Start</th>
                <th>End</th>
                <th>Duration</th>
                <th>Total PnL</th>
                <th>PnL/min</th>
                <th>Trades</th>
                <th>Volume</th>
                <th>betaBA</th>
                <th>betaCA</th>
              </tr>
            </thead>
            <tbody>
              {tradingSessionHistory.length === 0 && (
                <tr>
                  <td colSpan={10}>No completed trading sessions yet.</td>
                </tr>
              )}
              {tradingSessionHistory.map((item) => (
                <tr key={`history-${item.runId}-${item.startTimeMs}`}>
                  <td>{item.runId}</td>
                  <td>{formatDateTime(item.startTimeMs)}</td>
                  <td>{formatDateTime(item.endTimeMs)}</td>
                  <td>{item.durationMinutes}m</td>
                  <td>{fmt(item.totalPnl)}</td>
                  <td>{fmt(item.pnlPerMinute)}</td>
                  <td>{item.tradesExecuted}</td>
                  <td>{item.volumeTraded}</td>
                  <td>{item.betaBA.toFixed(2)}</td>
                  <td>{item.betaCA.toFixed(2)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </section>
      )}

      {activeTab === "howto" && (
        <section className="card howto-card">
          <h2>How To Use</h2>
          <p>
            <strong>Roles:</strong> mover shifts driver product A and manages auto mode/betas/reset. Trader executes
            BUY/SELL clicks on the order books. Spectators are read-only.
          </p>
          <p>
            <strong>Order books:</strong> click bid sizes to SELL and ask sizes to BUY. Click quantity is configurable in
            Trader Controls.
          </p>
          <p>
            <strong>Automatic mode:</strong> when enabled, A moves on server minute boundaries with alternating news and
            silent cycles. Direction is sampled independently each cycle with 50/50 up/down probability. Magnitude is
            uniformly sampled between 5 and 15 ticks. Manual mover controls are disabled while auto mode is ON.
          </p>
          <p>
            <strong>Betas:</strong> mover can change betaBA and betaCA. These set delayed correlated follow moves for B
            and C from A moves.
          </p>
          <p>
            <strong>Timed trading sessions:</strong> trader chooses any positive number of minutes and starts a session.
            Positions/PnL reset at session start. On completion, summary stats are stored in History, ranked by PnL per
            minute.
          </p>
          <p>
            <strong>Reset Simulation:</strong> mover reset clears books/trades/positions/news and cancels scheduled
            movement/news tasks.
          </p>
        </section>
      )}
    </div>
  );
}

export default App;
