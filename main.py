import asyncio
import json
import os
import threading
import time
import gc
import math
from datetime import datetime, timezone
from pathlib import Path
from http.server import BaseHTTPRequestHandler, HTTPServer
from importlib.metadata import version

import httpx
from TikTokLive import TikTokLiveClient
from TikTokLive.events import ConnectEvent, DisconnectEvent, EnvelopeEvent, RoomUserSeqEvent, CommentEvent, GiftEvent

BOT = os.environ["TELEGRAM_BOT_TOKEN"]
CHAT = os.environ["TELEGRAM_CHAT_ID"].strip()
if not CHAT:
    raise RuntimeError("TELEGRAM_CHAT_ID must be configured")

connected = set()
boxes = 0
qualified = 0
skipped = 0
alerted_envelopes = {}
started = time.time()
# Seven ranked slots and three discovery slots. Each connection is time-limited
# so one long livestream cannot monopolize all available slots.
WORKERS = 10
EXPLORE_WORKERS = 3
LEASE_SECONDS = 45 * 60
OFFLINE_COOLDOWN = 30 * 60
LIVE_COOLDOWN = 10 * 60
ROOM_BUDGET = 85
SIGN_ATTEMPT_BUDGET = 300
STATE_PATH = Path(os.getenv("COIN_FINDER_STATS_PATH", "/tmp/coin_finder_learning.json"))
stats = {}
seed_order = {}
seed_bonus = {}
busy = set()
next_check = {}
learned_envelopes = {}
budget = {"day": "", "rooms": [], "attempts": 0}
sign_pause_until = 0.0


def fresh_stats():
    return dict(checks=0, sessions=0, live_seconds=0.0, boxes=0, big=0,
                worth=0, total=0, largest=0, last_box=0.0, last_checked=0.0)


def day_key():
    return datetime.now(timezone.utc).date().isoformat()


def save_state():
    try:
        STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        temp = STATE_PATH.with_suffix(".tmp")
        temp.write_text(json.dumps({"stats": stats, "budget": budget}), encoding="utf-8")
        temp.replace(STATE_PATH)
    except (OSError, ValueError) as exc:
        print("LEARNING_SAVE_ERROR", type(exc).__name__, flush=True)


def load_state(pairs):
    global stats, budget
    try:
        state = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        saved = state.get("stats", {})
        stats = {}
        for name, group in pairs:
            row = fresh_stats()
            for key, default in row.items():
                val = saved.get(name, {}).get(key)
                if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and val >= 0:
                    row[key] = val
            stats[name] = row
        b = state.get("budget", {})
        if b.get("day") == day_key() and isinstance(b.get("rooms"), list) and isinstance(b.get("attempts"), int):
            budget = {"day": b["day"], "rooms": [str(v) for v in b["rooms"]], "attempts": max(0, b["attempts"])}
    except (OSError, ValueError, TypeError, AttributeError):
        stats = {name: fresh_stats() for name, group in pairs}
        print("LEARNING_NEW_SESSION", flush=True)
    for i, (name, group) in enumerate(pairs):
        seed_order[name] = i
        seed_bonus[name] = 12 if group.startswith("Confirmed") else 6 if group.startswith("Recent") else 3 if group.startswith("Observed") else 0


def reserve_room(room_id):
    # Local guardrails, not a substitute for Euler's authoritative limits.
    if budget["day"] != day_key():
        budget.update(day=day_key(), rooms=[], attempts=0)
    room = str(room_id)
    if budget["attempts"] >= SIGN_ATTEMPT_BUDGET:
        return False
    if room not in budget["rooms"]:
        if len(budget["rooms"]) >= ROOM_BUDGET:
            return False
        budget["rooms"].append(room)
    budget["attempts"] += 1
    save_state()
    return True


def score(username, now=None):
    row = stats[username]
    now = time.time() if now is None else now
    # More weight for actual qualifying boxes than small envelopes or popularity.
    # Rates use a one-hour prior to avoid over-rewarding very short sessions.
    hours = 1 + row["live_seconds"] / 3600
    recent = 2 ** (-max(0, now - row["last_box"]) / (3 * 86400)) if row["last_box"] else 0
    avg = row["total"] / max(1, row["boxes"])
    quality = (100 * row["worth"] / hours + 25 * row["big"] / hours
               + 2 * row["boxes"] / hours + min(row["largest"] / 200, 10) * 2
               + min(avg / 200, 5))
    availability = 4 * row["sessions"] / max(1, row["checks"])
    return quality * recent + availability + seed_bonus[username] / (1 + row["checks"])


def choose_next(pairs, explore, now=None):
    now = time.time() if now is None else now
    eligible = [(name, group) for name, group in pairs
                if name not in busy and next_check.get(name, 0) <= now]
    if not eligible:
        return None
    if explore:
        # Oldest/untried first; allow every region a chance, not just top scorers.
        pair = min(eligible, key=lambda p: (stats[p[0]]["last_checked"], seed_order[p[0]]))
    else:
        pair = max(eligible, key=lambda p: (score(p[0], now), -stats[p[0]]["last_checked"], -seed_order[p[0]]))
    busy.add(pair[0])
    stats[pair[0]]["checks"] += 1
    stats[pair[0]]["last_checked"] = now
    return pair


def learn_box(username, key, amount, unpack_at, passed, now):
    if not amount or not unpack_at or unpack_at <= now:
        return False
    for old, expiry in list(learned_envelopes.items()):
        if expiry <= now:
            del learned_envelopes[old]
    if key in learned_envelopes:
        return False
    learned_envelopes[key] = unpack_at
    row = stats[username]
    row["boxes"] += 1
    row["total"] += amount
    row["largest"] = max(row["largest"], amount)
    row["big"] += int(amount >= 200)
    row["worth"] += int(passed)
    row["last_box"] = now
    save_state()
    return True


def ranking():
    ranked = sorted((name for name in stats if stats[name]["boxes"]),
                    key=lambda name: score(name), reverse=True)
    return ranked[:5]


def ranking_report():
    lines = []
    for name in ranking():
        r = stats[name]
        lines.append(f"@{name}: {r['worth']} worth / {r['big']} big / "
                     f"{r['boxes']} boxes, max {r['largest']}, avg {r['total'] / r['boxes']:.0f}")
    return "\n".join(lines) or "No box history in this run yet."



class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(f"connected={len(connected)} boxes={boxes}".encode())

    def log_message(self, *a):
        pass


def start_health_server():
    threading.Thread(
        target=lambda: HTTPServer(("0.0.0.0", int(os.getenv("PORT", "10000"))), H).serve_forever(),
        daemon=True,
    ).start()


async def send(text):
    try:
        async with httpx.AsyncClient(timeout=15) as c:
            r = await c.post(
                f"https://api.telegram.org/bot{BOT}/sendMessage",
                json={"chat_id": CHAT, "text": text, "disable_web_page_preview": True},
            )
            print("TELEGRAM", r.status_code, flush=True)
            return r.status_code == 200
    except Exception as exc:
        print("TELEGRAM_ERROR", type(exc).__name__, flush=True)
        return False


def positive_int(obj, *fields):
    for field in fields:
        value = getattr(obj, field, None)
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            return value
    return None


def envelope_details(event):
    # v7 uses envelope_info; older releases may use treasure_box_data.
    data = getattr(event, "envelope_info", None) or getattr(event, "treasure_box_data", None)
    if data is None:
        return None, None, None
    return (
        positive_int(data, "diamond_count", "coin_count", "coins", "total_coins"),
        positive_int(data, "people_count", "recipient_count"),
        positive_int(data, "unpack_at"),
    )


def worth_it(amount, people, viewers, unpack_at, display, now):
    # Fail closed if a required field is missing or the viewer count is stale.
    if display != "NEW":
        return False, "not_new", None
    if not all(isinstance(x, int) and x > 0 for x in (amount, people, viewers, unpack_at)):
        return False, "missing_required_field", None
    # The observed unpack_at is a Unix timestamp in seconds.
    remaining = int(unpack_at - now)
    if remaining < 45:
        return False, "countdown_below_45", remaining
    if amount < 200:
        return False, "amount_below_200", remaining
    if amount * 2 < viewers:
        return False, "amount_per_viewer_below_0.5", remaining
    if viewers > people * 15:
        return False, "too_many_viewers_per_slot", remaining
    return True, "passed", remaining


async def watch(username, country):
    global boxes, qualified, skipped, sign_pause_until
    live_started = None
    retry = OFFLINE_COOLDOWN
    client = TikTokLiveClient(unique_id=username)
    viewers = None
    viewer_time = 0.0
    activity_seen = False

    @client.on(ConnectEvent)
    async def on_connect(event):
        nonlocal live_started, retry
        if live_started is None:
            live_started = time.monotonic()
            stats[username]["sessions"] += 1
        retry = LIVE_COOLDOWN
        connected.add(username)
        print("CONNECTED", username, "room", getattr(event, "room_id", None), flush=True)

    @client.on(DisconnectEvent)
    async def on_disconnect(event):
        connected.discard(username)
        print("DISCONNECTED", username, flush=True)

    async def activity(event):
        nonlocal activity_seen
        if not activity_seen:
            activity_seen = True
            print("LIVE_ACTIVITY", username, type(event).__name__, flush=True)

    client.add_listener(CommentEvent, activity)
    client.add_listener(GiftEvent, activity)

    @client.on(RoomUserSeqEvent)
    async def on_viewers(event):
        nonlocal viewers, viewer_time
        count = getattr(event, "total", None)
        if not isinstance(count, int):
            count = getattr(event, "viewer_count", None)
        if isinstance(count, int) and count >= 0:
            if viewers is None:
                print("VIEWERS", username, count, flush=True)
            viewers, viewer_time = count, time.monotonic()
        await activity(event)

    @client.on(EnvelopeEvent)
    async def on_box(event):
        global boxes, qualified, skipped
        boxes += 1
        amount, people, unpack_at = envelope_details(event)
        current_viewers = viewers if time.monotonic() - viewer_time <= 120 else None
        display_value = getattr(event, "display", None)
        display = getattr(display_value, "name", None) or str(display_value)
        print("BOX", username, country, "amount", amount, "people", people,
              "unpack_at", unpack_at, "viewers", current_viewers,
              "display", display, flush=True)
        data = getattr(event, "envelope_info", None) or getattr(event, "treasure_box_data", None)
        # Super-fan boxes have different eligibility; do not recommend them as public coin boxes.
        if getattr(data, "business_type", None) == 19 or positive_int(data, "super_fan_count"):
            skipped += 1
            print("BOX_SKIPPED", username, "super_fan_box", flush=True)
            return
        now = time.time()
        passed, reason, remaining = worth_it(amount, people, current_viewers, unpack_at, display, now)
        envelope_id = getattr(data, "envelope_id", None)
        key = (username, str(envelope_id)) if envelope_id else (username, amount, people, unpack_at)
        if display == "NEW":
            if learn_box(username, key, amount, unpack_at, passed, now):
                print("LEARNED", username, "score", round(score(username), 2), flush=True)
        if not passed:
            skipped += 1
            print("BOX_SKIPPED", username, reason, flush=True)
            return

        # Keep only still-active alert keys; use envelope ID when available.
        for key, expiry in list(alerted_envelopes.items()):
            if expiry <= now:
                del alerted_envelopes[key]
        if key in alerted_envelopes:
            skipped += 1
            print("BOX_SKIPPED", username, "duplicate", flush=True)
            return
        alerted_envelopes[key] = unpack_at
        qualified += 1
        print("WORTH_IT", username, "seconds", remaining, flush=True)
        sent = await send(
            f"WORTH IT — Treasure Box\n@{username}\n"
            f"Reported box amount: {amount}\n"
            f"Viewers: {current_viewers}\n"
            f"Reported winner slots: {people}\n"
            f"Amount per viewer: {amount / current_viewers:.2f}\n"
            f"Time remaining at detection: {remaining}s\n"
            f"Open LIVE to confirm reward and eligibility.\n"
            f"https://www.tiktok.com/@{username}/live"
        )
        if not sent:
            alerted_envelopes.pop(key, None)

    try:
        if time.time() < sign_pause_until:
            return retry
        # Resolve the public room using the library's documented routes.
        # Keep the actual room ID so local distinct-room budgeting is possible.
        try:
            room_id = await client.web.fetch_room_id_from_html(client.unique_id)
        except Exception as exc:
            if type(exc).__name__ in ("UserOfflineError", "UserNotFoundError"):
                raise
            room_id = await client.web.fetch_room_id_from_api(client.unique_id)
        if not room_id or not await client.web.fetch_is_live(room_id=int(room_id)):
            print("OFFLINE", username, flush=True)
            return retry
        if time.time() < sign_pause_until or not reserve_room(room_id):
            print("BUDGET_PAUSED", username, flush=True)
            return retry
        # The library still performs its normal live check when connecting.
        await asyncio.wait_for(client.connect(room_id=int(room_id)), timeout=LEASE_SECONDS)
    except asyncio.TimeoutError:
        print("ROTATE", username, flush=True)
    except Exception as exc:
        print("WATCH_ERROR", username, type(exc).__name__, flush=True)
        if "RateLimit" in type(exc).__name__:
            delay = getattr(exc, "retry_after", 3600)
            if not isinstance(delay, (int, float)) or not math.isfinite(delay):
                delay = 3600
            sign_pause_until = max(sign_pause_until, time.time() + max(3600, delay))
            print("SIGNING_PAUSED", flush=True)
    finally:
        connected.discard(username)
        if live_started is not None:
            stats[username]["live_seconds"] += max(0, time.monotonic() - live_started)
        try:
            await client.disconnect()
        except Exception as exc:
            print("DISCONNECT_ERROR", username, type(exc).__name__, flush=True)
        try:
            await client.web.close()
        except Exception as exc:
            print("CLEANUP_ERROR", username, type(exc).__name__, flush=True)
        del client
        gc.collect()
        save_state()
    return retry


async def worker(pairs, slot):
    await asyncio.sleep(slot * 10)
    explore = slot >= WORKERS - EXPLORE_WORKERS
    while True:
        pair = choose_next(pairs, explore)
        if pair is None:
            await asyncio.sleep(10)
            continue
        username, group = pair
        retry = OFFLINE_COOLDOWN
        print("WATCH_PICK", "explore" if explore else "ranked", username,
              "score", round(score(username), 2), flush=True)
        try:
            retry = await watch(username, group)
        except Exception as exc:
            print("WORKER_ERROR", username, type(exc).__name__, flush=True)
        finally:
            busy.discard(username)
            next_check[username] = time.time() + retry
        await asyncio.sleep(10)


async def heartbeat():
    while True:
        await asyncio.sleep(1800)
        save_state()
        print("RANKING", ranking_report().replace("\n", " | "), flush=True)
        await send(
            f"Coin Finder alive\nConnected lives: {len(connected)}\n"
            f"Envelope events: {boxes}\nQualified: {qualified}\nSkipped: {skipped}\nUptime: {int((time.time() - started) // 60)} min\n\nTop learning ranks:\n{ranking_report()}"
        )


async def main():
    start_health_server()
    print("TikTokLive version", version("TikTokLive"), flush=True)
    with open("usernames.json") as f:
        data = json.load(f)
    priority = [(u, c) for c, us in data.items() if c.startswith(("Confirmed", "Recent", "Observed")) for u in us]
    groups = [(c, list(us)) for c, us in data.items() if not c.startswith(("Confirmed", "Recent", "Observed"))]
    pairs = list(priority)
    while any(users for _, users in groups):
        for group, users in groups:
            if users:
                pairs.append((users.pop(0), group))
    load_state(pairs)
    await send(f"Coin Finder V4 started\nMonitoring {len(pairs)} streamers\nSMART LEARNING MODE: 7 ranked + 3 exploration slots\nWORTH IT filtering active")

    await asyncio.gather(heartbeat(), *[worker(pairs, slot) for slot in range(WORKERS)])


if __name__ == "__main__":
    asyncio.run(main())
