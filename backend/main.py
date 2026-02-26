from __future__ import annotations

import asyncio
import os
import random
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, Literal, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware


DEPTH = int(os.getenv("DEPTH", "10"))
TICK_SIZE = float(os.getenv("TICK_SIZE", "1"))
ORDER_ACTION_SEC = float(os.getenv("ORDER_ACTION_SEC", "0.5"))
B_FOLLOW_DELAY_SEC = float(os.getenv("B_FOLLOW_DELAY_SEC", "12"))
C_FOLLOW_DELAY_SEC = float(os.getenv("C_FOLLOW_DELAY_SEC", "25"))
BETA_BA_DEFAULT = float(os.getenv("BETA_BA", "0.8"))
BETA_CA_DEFAULT = float(os.getenv("BETA_CA", "-0.4"))
DEFAULT_LIMIT = int(os.getenv("POSITION_LIMIT", "200"))

MIN_START_TICK = 50
MAX_START_TICK = 300
MIN_DRIVER_MOVE_TICKS = 5
MAX_DRIVER_MOVE_TICKS = 15

NEWS_HEADLINE_ROTATION = [
    "Company A missed earnings.",
    "Positive guidance surprise.",
    "Large customer win rumored.",
    "Regulatory headline increases uncertainty.",
    "Management commentary was stronger than expected.",
    "Analyst downgrade pressures sentiment.",
]


@dataclass
class ProductBook:
    symbol: str
    tick_size: float
    depth: int
    mid_tick: int
    beta_to_driver: Optional[float]
    bid_sizes: list[int]
    ask_sizes: list[int]
    baseline_bid_sizes: list[int]
    baseline_ask_sizes: list[int]


@dataclass
class PositionState:
    pos: int = 0
    avg_price: float = 0.0
    realized: float = 0.0
    limit: int = DEFAULT_LIMIT


@dataclass
class TraderState:
    click_qty: int = 10
    positions: Dict[str, PositionState] = field(default_factory=dict)


@dataclass
class UserConnection:
    user_id: str
    name: str
    role: Literal["mover", "trader", "spectator"]
    websocket: WebSocket


@dataclass
class NewsState:
    text: str
    directionHint: Literal["UP", "DOWN"]
    magnitudeMin: int
    magnitudeMax: int
    publishTime: int
    moveTime: int


@dataclass
class ClockState:
    next_event_type: Optional[Literal["NEWS", "MOVE"]] = None
    next_event_time_ms: Optional[int] = None
    next_move_time_ms: Optional[int] = None
    cycle_minute_type: Optional[Literal["NEWS_MINUTE", "SILENT_MINUTE"]] = None


@dataclass
class TaskRegistry:
    periodic_snapshot: Optional[asyncio.Task] = None
    minute_scheduler: Optional[asyncio.Task] = None
    current_a_walk: Optional[asyncio.Task] = None
    delayed_b_follow: Optional[asyncio.Task] = None
    delayed_c_follow: Optional[asyncio.Task] = None
    news_publish_timer: Optional[asyncio.Task] = None
    trading_session_timer: Optional[asyncio.Task] = None


@dataclass
class ActiveTradingSession:
    runId: int
    durationMinutes: int
    startTimeMs: int
    endTimeMs: int
    startTimeIso: str
    endTimeIso: str
    betaBA: float
    betaCA: float
    tradesExecuted: int = 0
    volumeTraded: int = 0


@dataclass
class TradingSessionSummary:
    runId: int
    durationMinutes: int
    startTimeMs: int
    endTimeMs: int
    startTimeIso: str
    endTimeIso: str
    totalPnl: float
    pnlPerMinute: float
    tradesExecuted: int
    volumeTraded: int
    betaBA: float
    betaCA: float


@dataclass
class SessionState:
    session_id: str
    lock: asyncio.Lock
    users: Dict[str, UserConnection]
    products: Dict[str, ProductBook]
    trader_state: TraderState
    trades: list[dict[str, Any]]
    betas: dict[str, float]
    auto_mode_enabled: bool
    news: Optional[NewsState]
    pending_news: Optional[NewsState]
    pending_auto_delta_ticks: Optional[int]
    next_cycle_is_news: bool
    news_rotation_index: int
    initial_mid_ticks: dict[str, int]
    clock: ClockState
    tasks: TaskRegistry
    active_trading_session: Optional[ActiveTradingSession]
    trading_session_history: list[TradingSessionSummary]
    trading_session_run_counter: int


SESSIONS: Dict[str, SessionState] = {}


def _now_ms() -> int:
    return int(datetime.now(timezone.utc).timestamp() * 1000)


def _next_minute_boundary_ms(now_ms: int) -> int:
    return ((now_ms // 60000) + 1) * 60000


def _gen_session_id() -> str:
    return uuid.uuid4().hex[:6].upper()


def _baseline_sizes(depth: int) -> list[int]:
    return [max(6, 40 - (i * 3)) for i in range(depth)]


def _random_initial_mid_ticks() -> dict[str, int]:
    return {
        "A": random.randint(MIN_START_TICK, MAX_START_TICK),
        "B": random.randint(MIN_START_TICK, MAX_START_TICK),
        "C": random.randint(MIN_START_TICK, MAX_START_TICK),
    }


def _new_product(symbol: str, mid_tick: int, beta_to_driver: Optional[float]) -> ProductBook:
    baseline = _baseline_sizes(DEPTH)
    return ProductBook(
        symbol=symbol,
        tick_size=TICK_SIZE,
        depth=DEPTH,
        mid_tick=mid_tick,
        beta_to_driver=beta_to_driver,
        bid_sizes=baseline.copy(),
        ask_sizes=baseline.copy(),
        baseline_bid_sizes=baseline.copy(),
        baseline_ask_sizes=baseline.copy(),
    )


def _new_trader_state() -> TraderState:
    return TraderState(
        click_qty=10,
        positions={
            "A": PositionState(),
            "B": PositionState(),
            "C": PositionState(),
        },
    )


def _reset_product_liquidity(product: ProductBook) -> None:
    product.bid_sizes = product.baseline_bid_sizes.copy()
    product.ask_sizes = product.baseline_ask_sizes.copy()


def _reset_session_core(session: SessionState) -> None:
    for symbol, mid_tick in session.initial_mid_ticks.items():
        product = session.products[symbol]
        product.mid_tick = mid_tick
        _reset_product_liquidity(product)

    session.trader_state = _new_trader_state()
    session.trades.clear()
    session.news = None
    session.pending_news = None
    session.pending_auto_delta_ticks = None
    session.next_cycle_is_news = True
    session.news_rotation_index = 0


def _new_session(session_id: str) -> SessionState:
    initial_mid_ticks = _random_initial_mid_ticks()
    session = SessionState(
        session_id=session_id,
        lock=asyncio.Lock(),
        users={},
        products={
            "A": _new_product("A", initial_mid_ticks["A"], None),
            "B": _new_product("B", initial_mid_ticks["B"], BETA_BA_DEFAULT),
            "C": _new_product("C", initial_mid_ticks["C"], BETA_CA_DEFAULT),
        },
        trader_state=_new_trader_state(),
        trades=[],
        betas={"betaBA": BETA_BA_DEFAULT, "betaCA": BETA_CA_DEFAULT},
        auto_mode_enabled=False,
        news=None,
        pending_news=None,
        pending_auto_delta_ticks=None,
        next_cycle_is_news=True,
        news_rotation_index=0,
        initial_mid_ticks=initial_mid_ticks,
        clock=ClockState(),
        tasks=TaskRegistry(),
        active_trading_session=None,
        trading_session_history=[],
        trading_session_run_counter=0,
    )
    session.tasks.periodic_snapshot = asyncio.create_task(_periodic_snapshot(session_id))
    return session


def _get_or_create_session(session_id: str) -> SessionState:
    existing = SESSIONS.get(session_id)
    if existing is not None:
        return existing
    created = _new_session(session_id)
    SESSIONS[session_id] = created
    return created


def _assign_role(session: SessionState, requested_role: str) -> Literal["mover", "trader", "spectator"]:
    used_roles = {u.role for u in session.users.values()}

    if requested_role == "mover":
        return "mover" if "mover" not in used_roles else "spectator"
    if requested_role == "trader":
        return "trader" if "trader" not in used_roles else "spectator"

    if "mover" not in used_roles:
        return "mover"
    if "trader" not in used_roles:
        return "trader"
    return "spectator"


def _level_price(product: ProductBook, side: Literal["bids", "asks"], level_index: int) -> float:
    if side == "bids":
        tick = product.mid_tick - 1 - level_index
    else:
        tick = product.mid_tick + 1 + level_index
    return round(tick * product.tick_size, 6)


def _product_snapshot(product: ProductBook) -> dict[str, Any]:
    bids = [
        {
            "levelIndex": i,
            "price": _level_price(product, "bids", i),
            "size": product.bid_sizes[i],
        }
        for i in range(product.depth)
    ]
    asks = [
        {
            "levelIndex": i,
            "price": _level_price(product, "asks", i),
            "size": product.ask_sizes[i],
        }
        for i in range(product.depth)
    ]

    best_bid = _level_price(product, "bids", 0)
    best_ask = _level_price(product, "asks", 0)

    return {
        "symbol": product.symbol,
        "tickSize": product.tick_size,
        "depth": product.depth,
        "midTick": product.mid_tick,
        "betaToDriver": product.beta_to_driver,
        "bids": bids,
        "asks": asks,
        "bestBid": best_bid,
        "bestAsk": best_ask,
        "mid": round((best_bid + best_ask) / 2.0, 6),
    }


def _set_clock(
    session: SessionState,
    *,
    next_event_type: Optional[Literal["NEWS", "MOVE"]],
    next_event_time_ms: Optional[int],
    next_move_time_ms: Optional[int],
    cycle_minute_type: Optional[Literal["NEWS_MINUTE", "SILENT_MINUTE"]],
) -> None:
    session.clock.next_event_type = next_event_type
    session.clock.next_event_time_ms = next_event_time_ms
    session.clock.next_move_time_ms = next_move_time_ms
    session.clock.cycle_minute_type = cycle_minute_type


def _iso_from_ms(epoch_ms: int) -> str:
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc).isoformat()


def _product_mid(product: ProductBook) -> float:
    best_bid = _level_price(product, "bids", 0)
    best_ask = _level_price(product, "asks", 0)
    return (best_bid + best_ask) / 2.0


def _total_pnl(session: SessionState) -> float:
    total = 0.0
    for symbol, pos_state in session.trader_state.positions.items():
        mid = _product_mid(session.products[symbol])
        unrealized = (mid - pos_state.avg_price) * pos_state.pos
        total += pos_state.realized + unrealized
    return round(total, 6)


def _state_snapshot(session: SessionState) -> dict[str, Any]:
    product_snaps: Dict[str, dict[str, Any]] = {
        symbol: _product_snapshot(product) for symbol, product in session.products.items()
    }

    positions_payload: Dict[str, dict[str, Any]] = {}
    for symbol, pos_state in session.trader_state.positions.items():
        mid = product_snaps[symbol]["mid"]
        unrealized = (mid - pos_state.avg_price) * pos_state.pos
        total = pos_state.realized + unrealized
        positions_payload[symbol] = {
            "pos": pos_state.pos,
            "avgPrice": round(pos_state.avg_price, 6),
            "mid": mid,
            "realized": round(pos_state.realized, 6),
            "unrealized": round(unrealized, 6),
            "total": round(total, 6),
            "limit": pos_state.limit,
        }

    return {
        "sessionId": session.session_id,
        "roles": {user.user_id: user.role for user in session.users.values()},
        "connectedUsers": [
            {
                "userId": user.user_id,
                "name": user.name,
                "role": user.role,
            }
            for user in session.users.values()
        ],
        "products": product_snaps,
        "traderState": {
            "clickQty": session.trader_state.click_qty,
            "positions": positions_payload,
        },
        "trades": session.trades[-100:],
        "autoModeEnabled": session.auto_mode_enabled,
        "betas": {
            "betaBA": session.betas["betaBA"],
            "betaCA": session.betas["betaCA"],
        },
        "news": asdict(session.news) if session.news else None,
        "clock": {
            "serverTimeMs": _now_ms(),
            "nextEventType": session.clock.next_event_type,
            "nextEventTimeMs": session.clock.next_event_time_ms,
            "nextMoveTimeMs": session.clock.next_move_time_ms,
            "cycleMinuteType": session.clock.cycle_minute_type,
        },
        "scheduled": {
            "minuteScheduler": bool(session.tasks.minute_scheduler and not session.tasks.minute_scheduler.done()),
            "aWalk": bool(session.tasks.current_a_walk and not session.tasks.current_a_walk.done()),
            "bFollow": bool(session.tasks.delayed_b_follow and not session.tasks.delayed_b_follow.done()),
            "cFollow": bool(session.tasks.delayed_c_follow and not session.tasks.delayed_c_follow.done()),
            "newsTimer": bool(session.tasks.news_publish_timer and not session.tasks.news_publish_timer.done()),
            "tradingSessionTimer": bool(
                session.tasks.trading_session_timer and not session.tasks.trading_session_timer.done()
            ),
        },
        "activeTradingSession": asdict(session.active_trading_session) if session.active_trading_session else None,
        "tradingSessionHistory": [asdict(item) for item in session.trading_session_history],
    }


def _register_task_field(session_id: str, field_name: str, task: asyncio.Task) -> None:
    session = SESSIONS.get(session_id)
    if session is None:
        task.cancel()
        return

    setattr(session.tasks, field_name, task)

    def _clear_task(_: asyncio.Task) -> None:
        current = SESSIONS.get(session_id)
        if current is None:
            return
        if getattr(current.tasks, field_name) is task:
            setattr(current.tasks, field_name, None)

    task.add_done_callback(_clear_task)


async def _cancel_task(task: Optional[asyncio.Task]) -> None:
    if task is None or task.done():
        return
    if task is asyncio.current_task():
        task.cancel()
        return
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    except Exception:
        pass


async def _cancel_session_tasks(session: SessionState, include_periodic: bool) -> None:
    tasks_to_cancel: list[asyncio.Task] = []

    if include_periodic and session.tasks.periodic_snapshot:
        tasks_to_cancel.append(session.tasks.periodic_snapshot)

    for task in [
        session.tasks.minute_scheduler,
        session.tasks.current_a_walk,
        session.tasks.delayed_b_follow,
        session.tasks.delayed_c_follow,
        session.tasks.news_publish_timer,
        session.tasks.trading_session_timer,
    ]:
        if task is not None:
            tasks_to_cancel.append(task)

    session.tasks.minute_scheduler = None
    session.tasks.current_a_walk = None
    session.tasks.delayed_b_follow = None
    session.tasks.delayed_c_follow = None
    session.tasks.news_publish_timer = None
    session.tasks.trading_session_timer = None

    if include_periodic:
        session.tasks.periodic_snapshot = None

    for task in tasks_to_cancel:
        await _cancel_task(task)


async def _broadcast_snapshot(session_id: str) -> None:
    session = SESSIONS.get(session_id)
    if session is None:
        return

    async with session.lock:
        payload = {"type": "snapshot", "state": _state_snapshot(session)}
        users = list(session.users.values())

    dead_ids: list[str] = []
    for user in users:
        try:
            await user.websocket.send_json(payload)
        except Exception:
            dead_ids.append(user.user_id)

    remove_session = False
    if dead_ids:
        async with session.lock:
            for user_id in dead_ids:
                session.users.pop(user_id, None)
            remove_session = len(session.users) == 0

    if remove_session:
        removed = SESSIONS.pop(session_id, None)
        if removed is not None:
            await _cancel_session_tasks(removed, include_periodic=True)


async def _send_error(websocket: WebSocket, message: str) -> None:
    try:
        await websocket.send_json({"type": "error", "message": message})
    except Exception:
        pass


def _sample_driver_delta_ticks() -> int:
    magnitude = random.randint(MIN_DRIVER_MOVE_TICKS, MAX_DRIVER_MOVE_TICKS)
    direction = 1 if random.random() < 0.5 else -1
    return direction * magnitude


def _build_news_item(session: SessionState, move_time_ms: int, delta_ticks: int) -> NewsState:
    direction_hint: Literal["UP", "DOWN"] = "UP" if delta_ticks > 0 else "DOWN"
    magnitude = abs(delta_ticks)
    magnitude_min = magnitude
    magnitude_max = magnitude
    base_headline = NEWS_HEADLINE_ROTATION[session.news_rotation_index]
    session.news_rotation_index = (session.news_rotation_index + 1) % len(NEWS_HEADLINE_ROTATION)

    direction_word = "up" if direction_hint == "UP" else "down"
    if magnitude_min == magnitude_max:
        text = f"{base_headline} Expect A {direction_word} {magnitude_min} ticks."
    else:
        text = f"{base_headline} Expect A {direction_word} {magnitude_min}-{magnitude_max} ticks."

    return NewsState(
        text=text,
        directionHint=direction_hint,
        magnitudeMin=magnitude_min,
        magnitudeMax=magnitude_max,
        publishTime=move_time_ms - 20_000,
        moveTime=move_time_ms,
    )


async def _sleep_until_ms(target_ms: int) -> None:
    delay = max(0.0, (target_ms - _now_ms()) / 1000.0)
    await asyncio.sleep(delay)


def _shift_levels_up_toward_higher_prices(sizes: list[int], baseline: list[int]) -> list[int]:
    shifted = [min(baseline[i], sizes[i + 1]) for i in range(len(sizes) - 1)]
    shifted.append(baseline[-1])
    return shifted


def _retreat_move_side(product: ProductBook, direction: int) -> None:
    if direction > 0:
        product.ask_sizes = _shift_levels_up_toward_higher_prices(
            product.ask_sizes,
            product.baseline_ask_sizes,
        )
    else:
        product.bid_sizes = _shift_levels_up_toward_higher_prices(
            product.bid_sizes,
            product.baseline_bid_sizes,
        )


def _climb_behind_side(product: ProductBook, direction: int) -> None:
    if direction > 0:
        product.bid_sizes = _shift_levels_up_toward_higher_prices(
            product.bid_sizes,
            product.baseline_bid_sizes,
        )
    else:
        product.ask_sizes = _shift_levels_up_toward_higher_prices(
            product.ask_sizes,
            product.baseline_ask_sizes,
        )


def _advance_mid_one_tick(product: ProductBook, direction: int) -> None:
    product.mid_tick += direction


async def _natural_walk(session_id: str, symbol: str, delta_ticks: int) -> None:
    if delta_ticks == 0:
        return

    direction = 1 if delta_ticks > 0 else -1
    total_steps = abs(delta_ticks)

    for _ in range(total_steps):
        session = SESSIONS.get(session_id)
        if session is None:
            return

        async with session.lock:
            product = session.products[symbol]
            _retreat_move_side(product, direction)

        await _broadcast_snapshot(session_id)
        await asyncio.sleep(ORDER_ACTION_SEC)

        session = SESSIONS.get(session_id)
        if session is None:
            return

        async with session.lock:
            product = session.products[symbol]
            _climb_behind_side(product, direction)

        await _broadcast_snapshot(session_id)
        await asyncio.sleep(ORDER_ACTION_SEC)

        session = SESSIONS.get(session_id)
        if session is None:
            return

        async with session.lock:
            product = session.products[symbol]
            _advance_mid_one_tick(product, direction)

        await _broadcast_snapshot(session_id)


async def _delayed_follow(session_id: str, symbol: str, delta_ticks: int, delay_sec: float) -> None:
    try:
        await asyncio.sleep(delay_sec)
        await _natural_walk(session_id, symbol, delta_ticks)
    except asyncio.CancelledError:
        return


async def _run_driver_move_pipeline(
    session_id: str,
    delta_a_ticks: int,
    *,
    beta_ba: float,
    beta_ca: float,
    apply_delays: bool,
) -> None:
    try:
        await _natural_walk(session_id, "A", delta_a_ticks)

        if not apply_delays:
            return

        session = SESSIONS.get(session_id)
        if session is None:
            return

        delta_b = round(beta_ba * delta_a_ticks)
        delta_c = round(beta_ca * delta_a_ticks)

        if delta_b != 0:
            follow_b = asyncio.create_task(_delayed_follow(session_id, "B", delta_b, B_FOLLOW_DELAY_SEC))
            _register_task_field(session_id, "delayed_b_follow", follow_b)

        if delta_c != 0:
            follow_c = asyncio.create_task(_delayed_follow(session_id, "C", delta_c, C_FOLLOW_DELAY_SEC))
            _register_task_field(session_id, "delayed_c_follow", follow_c)

        await _broadcast_snapshot(session_id)
    except asyncio.CancelledError:
        return


async def _start_driver_move(
    session_id: str,
    delta_a_ticks: int,
    *,
    apply_delays: bool,
) -> Optional[str]:
    if delta_a_ticks == 0:
        return "deltaTicks must be non-zero"

    session = SESSIONS.get(session_id)
    if session is None:
        return "Unknown session"

    async with session.lock:
        if session.tasks.current_a_walk and not session.tasks.current_a_walk.done():
            return "Driver move already in progress"

        beta_ba = session.betas["betaBA"]
        beta_ca = session.betas["betaCA"]

    task = asyncio.create_task(
        _run_driver_move_pipeline(
            session_id,
            delta_a_ticks,
            beta_ba=beta_ba,
            beta_ca=beta_ca,
            apply_delays=apply_delays,
        )
    )
    _register_task_field(session_id, "current_a_walk", task)
    return None


async def _publish_news_at(session_id: str, news_item: NewsState) -> None:
    try:
        await _sleep_until_ms(news_item.publishTime)
        session = SESSIONS.get(session_id)
        if session is None:
            return

        async with session.lock:
            if session.pending_news is None:
                return
            if session.pending_news.moveTime != news_item.moveTime:
                return
            session.news = news_item
            _set_clock(
                session,
                next_event_type="MOVE",
                next_event_time_ms=news_item.moveTime,
                next_move_time_ms=news_item.moveTime,
                cycle_minute_type="NEWS_MINUTE",
            )

        await _broadcast_snapshot(session_id)
    except asyncio.CancelledError:
        return


async def _minute_scheduler(session_id: str) -> None:
    try:
        while True:
            session = SESSIONS.get(session_id)
            if session is None:
                return

            move_time_ms = _next_minute_boundary_ms(_now_ms())

            news_item: Optional[NewsState] = None
            old_news_task: Optional[asyncio.Task] = None
            async with session.lock:
                is_news_minute = session.next_cycle_is_news
                cycle_type: Literal["NEWS_MINUTE", "SILENT_MINUTE"] = (
                    "NEWS_MINUTE" if is_news_minute else "SILENT_MINUTE"
                )
                session.pending_auto_delta_ticks = _sample_driver_delta_ticks()

                old_news_task = session.tasks.news_publish_timer
                session.tasks.news_publish_timer = None

                if is_news_minute:
                    news_item = _build_news_item(session, move_time_ms, session.pending_auto_delta_ticks)
                    session.pending_news = news_item
                    session.news = None
                    next_event_time = max(_now_ms(), news_item.publishTime)
                    _set_clock(
                        session,
                        next_event_type="NEWS",
                        next_event_time_ms=next_event_time,
                        next_move_time_ms=move_time_ms,
                        cycle_minute_type=cycle_type,
                    )
                else:
                    session.pending_news = None
                    session.news = None
                    _set_clock(
                        session,
                        next_event_type="MOVE",
                        next_event_time_ms=move_time_ms,
                        next_move_time_ms=move_time_ms,
                        cycle_minute_type=cycle_type,
                    )

            if old_news_task:
                await _cancel_task(old_news_task)

            if news_item is not None:
                news_task = asyncio.create_task(_publish_news_at(session_id, news_item))
                _register_task_field(session_id, "news_publish_timer", news_task)

            await _broadcast_snapshot(session_id)
            await _sleep_until_ms(move_time_ms)

            session = SESSIONS.get(session_id)
            if session is None:
                return

            async with session.lock:
                if not session.auto_mode_enabled:
                    session.pending_news = None
                    session.pending_auto_delta_ticks = None
                    session.news = None
                    _set_clock(
                        session,
                        next_event_type=None,
                        next_event_time_ms=None,
                        next_move_time_ms=None,
                        cycle_minute_type=None,
                    )
                    return

                delta_a = session.pending_auto_delta_ticks
                if delta_a is None:
                    delta_a = _sample_driver_delta_ticks()

                session.pending_news = None
                session.pending_auto_delta_ticks = None
                session.news = None
                session.next_cycle_is_news = not session.next_cycle_is_news

            await _start_driver_move(session_id, delta_a, apply_delays=True)
    except asyncio.CancelledError:
        return


async def _restart_minute_scheduler(session_id: str) -> None:
    session = SESSIONS.get(session_id)
    if session is None:
        return

    old_minute_task: Optional[asyncio.Task] = None
    old_news_task: Optional[asyncio.Task] = None
    async with session.lock:
        old_minute_task = session.tasks.minute_scheduler
        old_news_task = session.tasks.news_publish_timer
        session.tasks.minute_scheduler = None
        session.tasks.news_publish_timer = None

    if old_minute_task:
        await _cancel_task(old_minute_task)
    if old_news_task:
        await _cancel_task(old_news_task)

    new_task = asyncio.create_task(_minute_scheduler(session_id))
    _register_task_field(session_id, "minute_scheduler", new_task)


def _reset_positions_and_pnl(session: SessionState) -> None:
    click_qty = session.trader_state.click_qty
    session.trader_state = _new_trader_state()
    session.trader_state.click_qty = click_qty


def _finalize_active_trading_session_locked(session: SessionState, end_time_ms: int) -> None:
    active = session.active_trading_session
    if active is None:
        return

    total_pnl = _total_pnl(session)
    summary = TradingSessionSummary(
        runId=active.runId,
        durationMinutes=active.durationMinutes,
        startTimeMs=active.startTimeMs,
        endTimeMs=end_time_ms,
        startTimeIso=active.startTimeIso,
        endTimeIso=_iso_from_ms(end_time_ms),
        totalPnl=total_pnl,
        pnlPerMinute=round(total_pnl / active.durationMinutes, 6),
        tradesExecuted=active.tradesExecuted,
        volumeTraded=active.volumeTraded,
        betaBA=active.betaBA,
        betaCA=active.betaCA,
    )
    session.trading_session_history.append(summary)
    session.trading_session_history.sort(key=lambda item: item.pnlPerMinute, reverse=True)
    session.active_trading_session = None
    session.tasks.trading_session_timer = None


async def _trading_session_timer(session_id: str, run_id: int, end_time_ms: int) -> None:
    try:
        await _sleep_until_ms(end_time_ms)
        session = SESSIONS.get(session_id)
        if session is None:
            return

        should_broadcast = False
        async with session.lock:
            active = session.active_trading_session
            if active is None or active.runId != run_id:
                return
            _finalize_active_trading_session_locked(session, _now_ms())
            should_broadcast = True

        if should_broadcast:
            await _broadcast_snapshot(session_id)
    except asyncio.CancelledError:
        return


async def _reset_session_state(session_id: str) -> None:
    session = SESSIONS.get(session_id)
    if session is None:
        return

    tasks_to_cancel: list[asyncio.Task] = []
    auto_enabled = False
    async with session.lock:
        tasks_to_cancel.extend(
            t
            for t in [
                session.tasks.minute_scheduler,
                session.tasks.current_a_walk,
                session.tasks.delayed_b_follow,
                session.tasks.delayed_c_follow,
                session.tasks.news_publish_timer,
                session.tasks.trading_session_timer,
            ]
            if t is not None
        )

        session.tasks.minute_scheduler = None
        session.tasks.current_a_walk = None
        session.tasks.delayed_b_follow = None
        session.tasks.delayed_c_follow = None
        session.tasks.news_publish_timer = None
        session.tasks.trading_session_timer = None

        _reset_session_core(session)
        session.active_trading_session = None
        auto_enabled = session.auto_mode_enabled

        if not auto_enabled:
            _set_clock(
                session,
                next_event_type=None,
                next_event_time_ms=None,
                next_move_time_ms=None,
                cycle_minute_type=None,
            )

    for task in tasks_to_cancel:
        await _cancel_task(task)

    if auto_enabled:
        await _restart_minute_scheduler(session_id)

    await _broadcast_snapshot(session_id)


async def _periodic_snapshot(session_id: str) -> None:
    try:
        while True:
            await asyncio.sleep(1.0)
            if session_id not in SESSIONS:
                return
            await _broadcast_snapshot(session_id)
    except asyncio.CancelledError:
        return


def _apply_fill(pos_state: PositionState, side: Literal["BUY", "SELL"], qty: int, price: float) -> None:
    if qty <= 0:
        return

    signed = qty if side == "BUY" else -qty
    pos = pos_state.pos

    if pos == 0:
        pos_state.pos = signed
        pos_state.avg_price = price
        return

    same_direction = (pos > 0 and signed > 0) or (pos < 0 and signed < 0)
    if same_direction:
        new_pos = pos + signed
        weighted = (abs(pos) * pos_state.avg_price) + (abs(signed) * price)
        pos_state.pos = new_pos
        pos_state.avg_price = weighted / abs(new_pos)
        return

    close_qty = min(abs(pos), abs(signed))
    if pos > 0 and signed < 0:
        pos_state.realized += close_qty * (price - pos_state.avg_price)
    elif pos < 0 and signed > 0:
        pos_state.realized += close_qty * (pos_state.avg_price - price)

    new_pos = pos + signed
    if new_pos == 0:
        pos_state.pos = 0
        pos_state.avg_price = 0.0
        return

    if (new_pos > 0 and pos > 0) or (new_pos < 0 and pos < 0):
        pos_state.pos = new_pos
        return

    pos_state.pos = new_pos
    pos_state.avg_price = price


app = FastAPI(title="Trading Simulator Backend")

cors_origins = [x.strip() for x in os.getenv("CORS_ORIGINS", "*").split(",") if x.strip()]
app.add_middleware(
    CORSMiddleware,
    allow_origins=cors_origins or ["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/session/create")
async def create_session() -> dict[str, Any]:
    session_id = _gen_session_id()
    while session_id in SESSIONS:
        session_id = _gen_session_id()

    _get_or_create_session(session_id)
    frontend_url = os.getenv("PUBLIC_FRONTEND_URL", "http://localhost:5173")

    return {
        "sessionId": session_id,
        "links": {
            "mover": f"{frontend_url}/?session={session_id}&role=mover",
            "trader": f"{frontend_url}/?session={session_id}&role=trader",
            "auto": f"{frontend_url}/?session={session_id}&role=auto",
        },
    }


async def _handle_message(session: SessionState, user_id: str, message: dict[str, Any]) -> Optional[str]:
    user = session.users.get(user_id)
    if user is None:
        return "Unknown user"

    msg_type = message.get("type")

    if msg_type == "set_click_qty":
        if user.role != "trader":
            return "Only trader can set click quantity"
        qty = int(message.get("qty", 0))
        if qty <= 0:
            return "Quantity must be positive"
        async with session.lock:
            session.trader_state.click_qty = qty
        await _broadcast_snapshot(session.session_id)
        return None

    if msg_type == "start_trading_session":
        if user.role != "trader":
            return "Only trader can start a trading session"

        try:
            duration_minutes = int(message.get("durationMinutes", 0))
        except Exception:
            return "durationMinutes must be a positive integer"
        if duration_minutes <= 0:
            return "durationMinutes must be a positive integer"

        existing_timer: Optional[asyncio.Task] = None
        run_id = 0
        end_time_ms = 0
        async with session.lock:
            if session.active_trading_session is not None:
                return "A trading session is already active"

            existing_timer = session.tasks.trading_session_timer
            session.tasks.trading_session_timer = None

            now_ms = _now_ms()
            end_time_ms = now_ms + (duration_minutes * 60 * 1000)
            session.trading_session_run_counter += 1
            run_id = session.trading_session_run_counter
            session.active_trading_session = ActiveTradingSession(
                runId=run_id,
                durationMinutes=duration_minutes,
                startTimeMs=now_ms,
                endTimeMs=end_time_ms,
                startTimeIso=_iso_from_ms(now_ms),
                endTimeIso=_iso_from_ms(end_time_ms),
                betaBA=session.betas["betaBA"],
                betaCA=session.betas["betaCA"],
            )
            _reset_positions_and_pnl(session)
            session.trades.clear()

        if existing_timer:
            await _cancel_task(existing_timer)

        timer_task = asyncio.create_task(_trading_session_timer(session.session_id, run_id, end_time_ms))
        _register_task_field(session.session_id, "trading_session_timer", timer_task)

        await _broadcast_snapshot(session.session_id)
        return None

    if msg_type == "toggle_auto":
        if user.role != "mover":
            return "Only mover can toggle automatic mode"

        enabled = bool(message.get("enabled", False))

        should_restart = False
        old_minute_task: Optional[asyncio.Task] = None
        old_news_task: Optional[asyncio.Task] = None

        async with session.lock:
            if session.auto_mode_enabled == enabled:
                return None

            session.auto_mode_enabled = enabled
            if enabled:
                should_restart = True
            else:
                old_minute_task = session.tasks.minute_scheduler
                old_news_task = session.tasks.news_publish_timer
                session.tasks.minute_scheduler = None
                session.tasks.news_publish_timer = None
                session.pending_news = None
                session.pending_auto_delta_ticks = None
                session.news = None
                _set_clock(
                    session,
                    next_event_type=None,
                    next_event_time_ms=None,
                    next_move_time_ms=None,
                    cycle_minute_type=None,
                )

        if old_minute_task:
            await _cancel_task(old_minute_task)
        if old_news_task:
            await _cancel_task(old_news_task)

        if should_restart:
            await _restart_minute_scheduler(session.session_id)

        await _broadcast_snapshot(session.session_id)
        return None

    if msg_type == "set_betas":
        if user.role != "mover":
            return "Only mover can set betas"

        try:
            beta_ba = float(message.get("betaBA"))
            beta_ca = float(message.get("betaCA"))
        except Exception:
            return "Invalid beta values"

        if not (-5.0 <= beta_ba <= 5.0 and -5.0 <= beta_ca <= 5.0):
            return "Betas must be between -5.0 and 5.0"

        async with session.lock:
            session.betas["betaBA"] = beta_ba
            session.betas["betaCA"] = beta_ca
            session.products["B"].beta_to_driver = beta_ba
            session.products["C"].beta_to_driver = beta_ca

        await _broadcast_snapshot(session.session_id)
        return None

    if msg_type == "reset":
        if user.role != "mover":
            return "Only mover can reset the simulation"

        await _reset_session_state(session.session_id)
        return None

    if msg_type == "move_driver":
        if user.role != "mover":
            return "Only mover can move the driver product"

        async with session.lock:
            auto_enabled = session.auto_mode_enabled

        if auto_enabled:
            return "Manual move disabled while automatic mode is enabled"

        delta = int(message.get("deltaTicks", 0))
        error = await _start_driver_move(session.session_id, delta, apply_delays=True)
        if error:
            return error
        await _broadcast_snapshot(session.session_id)
        return None

    if msg_type == "trade":
        if user.role != "trader":
            return "Only trader can trade"

        symbol = message.get("product")
        if symbol not in {"A", "B", "C"}:
            return "Invalid product"

        side = message.get("side")
        if side not in {"BUY", "SELL"}:
            return "Invalid side"

        level_index = int(message.get("levelIndex", -1))
        qty = int(message.get("qty", 0))
        if qty <= 0:
            return "Quantity must be positive"

        async with session.lock:
            product = session.products[symbol]
            if not (0 <= level_index < product.depth):
                return "Invalid level index"

            if side == "SELL":
                available = product.bid_sizes[level_index]
                fill_qty = min(qty, available)
                if fill_qty <= 0:
                    return "No liquidity at this level"
                product.bid_sizes[level_index] = max(0, available - fill_qty)
                price = _level_price(product, "bids", level_index)
            else:
                available = product.ask_sizes[level_index]
                fill_qty = min(qty, available)
                if fill_qty <= 0:
                    return "No liquidity at this level"
                product.ask_sizes[level_index] = max(0, available - fill_qty)
                price = _level_price(product, "asks", level_index)

            _apply_fill(session.trader_state.positions[symbol], side, fill_qty, price)

            session.trades.append(
                {
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "product": symbol,
                    "side": side,
                    "price": round(price, 6),
                    "qty": fill_qty,
                }
            )
            if len(session.trades) > 100:
                session.trades = session.trades[-100:]

            if session.active_trading_session is not None:
                session.active_trading_session.tradesExecuted += 1
                session.active_trading_session.volumeTraded += fill_qty

        await _broadcast_snapshot(session.session_id)
        return None

    return f"Unknown message type: {msg_type}"


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await websocket.accept()
    user_id = uuid.uuid4().hex[:8]
    joined_session_id: Optional[str] = None

    try:
        first_message = await websocket.receive_json()
        if first_message.get("type") != "join":
            await _send_error(websocket, "First message must be type=join")
            await websocket.close(code=1008)
            return

        session_id = str(first_message.get("sessionId", "")).strip().upper()
        if not session_id:
            await _send_error(websocket, "sessionId is required")
            await websocket.close(code=1008)
            return

        requested_role = str(first_message.get("role", "auto")).lower()
        if requested_role not in {"mover", "trader", "auto"}:
            requested_role = "auto"

        name = str(first_message.get("name", "")).strip() or f"user-{user_id[:4]}"

        session = _get_or_create_session(session_id)
        joined_session_id = session_id

        async with session.lock:
            assigned_role = _assign_role(session, requested_role)
            session.users[user_id] = UserConnection(
                user_id=user_id,
                name=name,
                role=assigned_role,
                websocket=websocket,
            )

        await websocket.send_json(
            {
                "type": "joined",
                "sessionId": session_id,
                "userId": user_id,
                "role": assigned_role,
            }
        )
        await _broadcast_snapshot(session_id)

        while True:
            incoming = await websocket.receive_json()
            error = await _handle_message(session, user_id, incoming)
            if error:
                await _send_error(websocket, error)

    except WebSocketDisconnect:
        pass
    except Exception as exc:
        await _send_error(websocket, f"Server error: {exc}")
    finally:
        if joined_session_id is None:
            return

        session = SESSIONS.get(joined_session_id)
        if session is None:
            return

        delete_session = False
        async with session.lock:
            session.users.pop(user_id, None)
            delete_session = len(session.users) == 0

        if delete_session:
            removed = SESSIONS.pop(joined_session_id, None)
            if removed is not None:
                await _cancel_session_tasks(removed, include_periodic=True)
        else:
            await _broadcast_snapshot(joined_session_id)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8000")), reload=True)
