import asyncio
import json
import os
import threading
import time
import gc
import math
import signal
import uuid
import re
from datetime import datetime, timezone
from pathlib import Path
from http.server import BaseHTTPRequestHandler, HTTPServer
from importlib.metadata import version

import httpx
from TikTokLive import TikTokLiveClient
from TikTokLive.events import ConnectEvent, DisconnectEvent, EnvelopeEvent, RoomUserSeqEvent, CommentEvent, GiftEvent, LinkMicMethodEvent

BOT = os.environ["TELEGRAM_BOT_TOKEN"]
CHAT = os.environ["TELEGRAM_CHAT_ID"].strip()
if not CHAT:
    raise RuntimeError("TELEGRAM_CHAT_ID must be configured")

connected = set()
boxes = 0
qualified = 0
fast_qualified = 0
skipped = 0
alerted_envelopes = {}
started = time.time()
# Six ranked slots and four discovery slots. Each connection is time-limited
# so one long livestream cannot monopolize all available slots.
WORKERS = 10
EXPLORE_WORKERS = 4
DISCOVERY_CAP = 20
DISCOVERY_DAILY_CAP = 12
DISCOVERY_TTL = 48 * 3600
DISCOVERY_GROUP = "Discovered cohost - box unverified"
OFFLINE_COOLDOWN = 30 * 60
LIVE_COOLDOWN = 10 * 60
PRIORITY_ROTATION_COOLDOWN = 120
LEASE_RECHECK_SECONDS = 15
MIN_PREEMPT_SECONDS = 120
ROOM_BUDGET = 85
SIGN_ATTEMPT_BUDGET = 300
STATE_PATH = Path(os.getenv("COIN_FINDER_STATS_PATH", "/tmp/coin_finder_learning.json"))
REDIS_URL = os.getenv("UPSTASH_REDIS_REST_URL", "").strip().rstrip("/")
REDIS_TOKEN = os.getenv("UPSTASH_REDIS_REST_TOKEN", "").strip()
STATE_KEY = "coin-finder:learning:v1"
WRITER_KEY = "coin-finder:writer:v1"
WRITER_ID = uuid.uuid4().hex
WRITER_TTL = 120
CHECKPOINT_SECONDS = 30
storage_client = None
storage_ready = False
has_lease = False
storage_lock = asyncio.Lock()
stop_event = asyncio.Event()
last_storage_log = 0.0
stats = {}
archived_stats = {}
active_live_started = {}
seed_order = {}
seed_bonus = {}
busy = set()
ranked_active = set()
next_check = {}
learned_envelopes = {}
budget = {"day": "", "rooms": [], "attempts": 0}
sign_pause_until = 0.0
discovered = {}
discovery_day = {"day": "", "names": []}


def fresh_stats():
    return dict(checks=0, sessions=0, live_seconds=0.0, boxes=0, big=0,
                worth=0, total=0, largest=0, last_box=0.0, last_checked=0.0)


def day_key():
    return datetime.now(timezone.utc).date().isoformat()


# Protect the persistent snapshot from overlapping Render deployments.
# Only the current lease holder can write or release the lease.
ACQUIRE_SCRIPT = """
local owner = redis.call('GET', KEYS[1])
if owner and owner ~= ARGV[1] then return {0, ''} end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return {1, redis.call('GET', KEYS[2]) or ''}
"""
SAVE_SCRIPT = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[3])
redis.call('EXPIRE', KEYS[1], ARGV[2])
return 1
"""
RELEASE_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


async def redis_call(command):
    response = await storage_client.post(
        REDIS_URL, headers={"Authorization": "Bearer " + REDIS_TOKEN},
        json=command,
    )
    response.raise_for_status()
    body = response.json()
    if not isinstance(body, dict) or body.get("error") or "result" not in body:
        raise RuntimeError("Redis command failed")
    return body["result"]


def storage_error_label(exc):
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    return type(exc).__name__


def clean_row(saved):
    row = fresh_stats()
    for key in row:
        val = saved.get(key)
        if isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and val >= 0:
            row[key] = val
    return row


def restore_keys(entries):
    now = time.time()
    return {tuple(key): expiry for key, expiry in entries
            if isinstance(key, list) and len(key) in (2, 4)
            and all(isinstance(v, (str, int)) or v is None for v in key)
            and isinstance(expiry, (int, float)) and not isinstance(expiry, bool)
            and math.isfinite(expiry) and expiry > now}


def public_username(value):
    if not isinstance(value, str):
        return None
    name = value.strip().lstrip("@").lower()
    return name if re.fullmatch(r"[a-z0-9_.]{2,24}", name) and not name.isdigit() else None


def add_discovered(pairs, name, seen):
    discovered[name] = seen
    stats[name] = archived_stats.pop(name, fresh_stats())
    seed_order[name] = len(seed_order)
    seed_bonus[name] = 4
    pairs.append((name, DISCOVERY_GROUP))


def prune_discovered(pairs, now):
    for name, seen in list(discovered.items()):
        if now - seen <= DISCOVERY_TTL or name in busy:
            continue
        discovered.pop(name)
        archived_stats[name] = stats.pop(name)
        seed_order.pop(name, None)
        seed_bonus.pop(name, None)
        next_check.pop(name, None)
        pairs[:] = [(u, g) for u, g in pairs if u != name]


def learn_cohosts(pairs, host, event, now=None):
    # Candidate discovery only from public linked participants, never chat users
    # or ordinary gifters. A candidate is independently live-checked before signing.
    now = time.time() if now is None else now
    if discovery_day["day"] != day_key():
        discovery_day.update(day=day_key(), names=[])
    prune_discovered(pairs, now)
    added = []
    for user in getattr(event, "linked_users", None) or []:
        name = public_username(getattr(user, "unique_id", None))
        if not name or name == host:
            continue
        if name in discovered:
            discovered[name] = now
            continue
        if name in stats or name in discovery_day["names"]:
            continue
        if len(discovered) >= DISCOVERY_CAP or len(discovery_day["names"]) >= DISCOVERY_DAILY_CAP:
            break
        add_discovered(pairs, name, now)
        discovery_day["names"].append(name)
        added.append(name)
        print("SCOUT_DISCOVERED", name, "cohost_of", host, flush=True)
    return added


def load_state(pairs, state):
    global stats, archived_stats, budget, learned_envelopes, alerted_envelopes
    if not isinstance(state, dict) or not isinstance(state.get("stats"), dict):
        raise ValueError("Invalid learning snapshot")
    if state.get("version", 1) != 1 or not isinstance(state.get("budget", {}), dict):
        raise ValueError("Invalid learning snapshot version or budget")
    saved = state["stats"]
    if any(not isinstance(row, dict) for row in saved.values()):
        raise ValueError("Invalid streamer row")
    stats = {name: clean_row(saved.get(name, {})) for name, _ in pairs}
    archived_stats = {name: clean_row(row) for name, row in saved.items() if name not in stats}
    b = state.get("budget", {})
    budget = {"day": day_key(), "rooms": [], "attempts": 0}
    if b.get("day") == day_key():
        if not isinstance(b.get("rooms"), list) or not isinstance(b.get("attempts"), int):
            raise ValueError("Invalid daily budget")
        budget = {"day": b["day"], "rooms": list(dict.fromkeys(str(v) for v in b["rooms"])),
                  "attempts": max(0, b["attempts"])}
    learned_envelopes = restore_keys(state.get("learned_envelopes", []))
    alerted_envelopes = restore_keys(state.get("alerted_envelopes", []))
    discovered.clear()
    discovery_day.update(day=day_key(), names=[])
    old_discovery = state.get("discovery_day", {})
    if isinstance(old_discovery, dict) and old_discovery.get("day") == day_key():
        old_names = old_discovery.get("names", [])
        if isinstance(old_names, list):
            discovery_day["names"] = list(dict.fromkeys(n for n in old_names if isinstance(n, str) and public_username(n) == n))[:DISCOVERY_DAILY_CAP]
    next_check.clear()
    now = time.time()
    old_checks = state.get("next_check", {})
    if isinstance(old_checks, dict):
        next_check.update({name: when for name, when in old_checks.items()
                           if isinstance(when, (int, float)) and math.isfinite(when) and now < when <= now + 86400})
    seed_order.clear()
    seed_bonus.clear()
    for i, (name, group) in enumerate(pairs):
        seed_order[name] = i
        seed_bonus[name] = 5 if group.startswith("Confirmed") else 3 if group.startswith("Recent") else 4 if group.startswith("Scout") else 1 if group.startswith("Observed") else 0
    old_candidates = state.get("discovered", {})
    if isinstance(old_candidates, dict):
        for name, seen in old_candidates.items():
            if len(discovered) >= DISCOVERY_CAP:
                break
            if (public_username(name) == name and name not in stats and
                    isinstance(seen, (int, float)) and math.isfinite(seen) and 0 <= now - seen <= DISCOVERY_TTL):
                add_discovered(pairs, name, seen)


def snapshot():
    now = time.time()
    for entries in (learned_envelopes, alerted_envelopes):
        for key, expiry in list(entries.items()):
            if expiry <= now:
                del entries[key]
    # Include elapsed time from currently open sessions in each snapshot.
    # Do not mutate the running stats here; watch() records final time once.
    rows = {name: dict(row) for name, row in {**archived_stats, **stats}.items()}
    tick = time.monotonic()
    for name, begin in active_live_started.items():
        if name in rows:
            rows[name]["live_seconds"] += max(0, tick - begin)
    return json.dumps({
        "version": 1, "saved_at": now,
        "stats": rows, "budget": budget,
        "discovered": discovered, "discovery_day": discovery_day,
        "next_check": {name: when for name, when in next_check.items() if when > now},
        "learned_envelopes": list(learned_envelopes.items()),
        "alerted_envelopes": list(alerted_envelopes.items()),
    }, separators=(",", ":"), allow_nan=False)


async def save_state(reason="checkpoint"):
    global storage_ready, has_lease, last_storage_log
    async with storage_lock:
        if not has_lease:
            return False
        try:
            result = await redis_call(["EVAL", SAVE_SCRIPT, 2, WRITER_KEY, STATE_KEY,
                                       WRITER_ID, WRITER_TTL, snapshot()])
            if result == 0:
                has_lease = False
                storage_ready = False
                print("STORAGE_LEASE_LOST; stopping this instance", flush=True)
                stop_event.set()
                return False
            if result != 1:
                raise RuntimeError("Unexpected Redis save result")
            storage_ready = True
            now = time.monotonic()
            if reason in ("startup", "box", "shutdown", "discovery") or now - last_storage_log >= 300:
                print("STORAGE_SAVED", reason, "streamers", len(stats) + len(archived_stats),
                      "learned_boxes", sum(row["boxes"] for row in (*stats.values(), *archived_stats.values())),
                      flush=True)
                last_storage_log = now
            return True
        except Exception as exc:
            storage_ready = False
            # Never log URLs, request headers, or exception details containing secrets.
            print("STORAGE_ERROR", storage_error_label(exc), "new connections paused", flush=True)
            return False


async def release_storage():
    global has_lease, storage_ready
    async with storage_lock:
        if has_lease:
            try:
                await redis_call(["EVAL", RELEASE_SCRIPT, 1, WRITER_KEY, WRITER_ID])
            except Exception as exc:
                print("STORAGE_RELEASE_ERROR", type(exc).__name__, flush=True)
        has_lease = storage_ready = False


async def start_storage(pairs):
    global has_lease
    if not REDIS_URL.startswith("https://") or not REDIS_TOKEN:
        print("STORAGE_CONFIG_MISSING: configure UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN", flush=True)
        return False
    while not stop_event.is_set():
        try:
            result = await redis_call(["EVAL", ACQUIRE_SCRIPT, 2, WRITER_KEY, STATE_KEY,
                                       WRITER_ID, WRITER_TTL])
            if not isinstance(result, list) or len(result) != 2:
                raise RuntimeError("Unexpected Redis acquire result")
            if result[0] == 0:
                print("STORAGE_WAITING_FOR_WRITER", flush=True)
            elif result[0] == 1:
                has_lease = True
                raw = result[1]
                if raw != "":
                    try:
                        load_state(pairs, json.loads(raw))
                    except (ValueError, TypeError, AttributeError, OverflowError):
                        print("STORAGE_INVALID_SNAPSHOT; refusing to overwrite", flush=True)
                        await release_storage()
                        return False
                    print("LEARNING_REMOTE_RESTORED", "streamers", len(stats) + len(archived_stats),
                          "learned_boxes", sum(row["boxes"] for row in (*stats.values(), *archived_stats.values())),
                          flush=True)
                else:
                    # Migrate a readable legacy local file only when the remote key is empty.
                    try:
                        load_state(pairs, json.loads(STATE_PATH.read_text(encoding="utf-8")))
                        print("LEARNING_LOCAL_MIGRATED", flush=True)
                    except (OSError, ValueError, TypeError, AttributeError, OverflowError):
                        load_state(pairs, {"stats": {}, "budget": {}})
                        print("LEARNING_REMOTE_EMPTY", flush=True)
                while not stop_event.is_set():
                    if await save_state("startup"):
                        print("STORAGE_CONNECTED", flush=True)
                        return True
                    await asyncio.sleep(10)
                return False
            else:
                raise RuntimeError("Unexpected Redis acquire status")
        except Exception as exc:
            print("STORAGE_ERROR", storage_error_label(exc), "waiting to restore", flush=True)
        await asyncio.sleep(10)
    return False


async def storage_checkpoint():
    while not stop_event.is_set():
        await asyncio.sleep(CHECKPOINT_SECONDS)
        await save_state()


async def reserve_room(room_id):
    # Persist local guardrails before using the signing API.
    if not storage_ready or stop_event.is_set():
        return False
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
    return await save_state("budget")


def score(username, now=None):
    row = stats[username]
    now = time.time() if now is None else now
    # More weight for actual qualifying boxes than small envelopes or popularity.
    # Rates use a one-hour prior to avoid over-rewarding very short sessions.
    hours = 1 + row["live_seconds"] / 3600
    recent = 2 ** (-max(0, now - row["last_box"]) / (3 * 86400)) if row["last_box"] else 0
    avg = row["total"] / max(1, row["boxes"])
    quality = (120 * row["worth"] / hours + 35 * row["big"] / hours
               + min(0.5 * row["boxes"] / hours, 3) + min(row["largest"] / 200, 10)
               + min(avg / 200, 3))
    availability = 2 * row["sessions"] / max(1, row["checks"])
    return quality * recent + availability + seed_bonus[username] / (1 + row["checks"])


def choose_next(pairs, explore, now=None):
    now = time.time() if now is None else now
    prune_discovered(pairs, now)
    eligible = [(name, group) for name, group in pairs
                if name not in busy and next_check.get(name, 0) <= now]
    if not eligible:
        return None
    if explore:
        # Oldest/untried first; allow every region a chance, not just top scorers.
        pair = min(eligible, key=lambda p: (stats[p[0]]["last_checked"], -seed_bonus[p[0]], seed_order[p[0]]))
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
    return "\n".join(lines) or "No saved box history yet."



class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(f"connected={len(connected)} boxes={boxes} storage={'ready' if storage_ready else 'waiting'}".encode())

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
    if not all(isinstance(x, int) and not isinstance(x, bool) and x > 0 for x in (amount, people, viewers, unpack_at)):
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


def classify_box(amount, people, viewers, unpack_at, display, now):
    """Return one alert tier, with the original rules taking priority.

    Short countdowns qualify only when the box meets the stricter fast rules.
    No notification is sent for missing fields, ended boxes or small boxes.
    """
    passed, reason, remaining = worth_it(amount, people, viewers, unpack_at, display, now)
    if passed:
        return "WORTH_IT", "passed", remaining
    if (reason == "countdown_below_45" and remaining is not None and remaining >= 25
            and amount >= 500 and amount * 4 >= viewers * 3 and viewers <= people * 5):
        return "FAST_WORTH_IT", "passed_fast", remaining
    return None, reason, remaining


def lease_for(username, explore):
    row = stats[username]
    minutes = 60 if row["worth"] or row["big"] else (20 if explore else 35)
    if budget["attempts"] >= 230 or len(budget["rooms"]) >= 75:
        minutes = max(minutes, 45)
    elif budget["attempts"] >= 150 or len(budget["rooms"]) >= 55:
        minutes = max(minutes, 30)
    return minutes * 60


def recent_big_box(username, now=None):
    row = stats[username]
    now = time.time() if now is None else now
    return bool((row["big"] or row["worth"]) and row["last_box"] and
                0 <= now - row["last_box"] <= 6 * 3600)


def signing_headroom():
    return budget["day"] != day_key() or (budget["attempts"] < 150 and len(budget["rooms"]) < 55)


def should_yield_ranked(username, pairs, explore, elapsed, now=None):
    # Only one low-value ranked connection may voluntarily rotate for a proven
    # high-value candidate. Exploration slots and good rooms are never preempted.
    if (explore or pairs is None or elapsed < MIN_PREEMPT_SECONDS or
            not storage_ready or time.time() < sign_pause_until or not signing_headroom() or
            len(ranked_active) < WORKERS - EXPLORE_WORKERS or
            username not in ranked_active or recent_big_box(username, now)):
        return False
    now = time.time() if now is None else now
    lowest = min(ranked_active, key=lambda name: (score(name, now), seed_order[name], name))
    if lowest != username:
        return False
    current_score = score(username, now)
    return any(name not in busy and next_check.get(name, 0) <= now
               and recent_big_box(name, now) and score(name, now) >= current_score + 20
               for name, _ in pairs)


async def wait_live_lease(socket_task, username, pairs, explore):
    # Recompute the lease while connected: a discovery room can prove its
    # value after its websocket has already been open for several minutes.
    begin = time.monotonic()
    previous_lease = lease_for(username, explore)
    while True:
        if socket_task.done():
            socket_task.result()
            return "ended"
        elapsed = time.monotonic() - begin
        lease = lease_for(username, explore)
        if lease > previous_lease:
            print("LEASE_EXTENDED", username, "minutes", lease // 60, flush=True)
        previous_lease = lease
        if elapsed >= lease:
            print("ROTATE", username, flush=True)
            return "rotated"
        if should_yield_ranked(username, pairs, explore, elapsed):
            print("PRIORITY_YIELD", username, flush=True)
            return "yielded"
        await asyncio.wait({socket_task}, timeout=min(LEASE_RECHECK_SECONDS, lease - elapsed))


async def watch(username, country, pairs=None, explore=False):
    global boxes, qualified, fast_qualified, skipped, sign_pause_until
    live_started = None
    retry = OFFLINE_COOLDOWN
    client = TikTokLiveClient(unique_id=username)
    viewers = None
    viewer_time = 0.0
    activity_seen = False
    socket_task = None

    @client.on(ConnectEvent)
    async def on_connect(event):
        nonlocal live_started, retry
        if live_started is None:
            live_started = time.monotonic()
            active_live_started[username] = live_started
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

    @client.on(LinkMicMethodEvent)
    async def on_cohost(event):
        if pairs is not None and not stop_event.is_set() and learn_cohosts(pairs, username, event):
            await save_state("discovery")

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
        global boxes, qualified, fast_qualified, skipped
        if stop_event.is_set():
            return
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
        tier, reason, remaining = classify_box(amount, people, current_viewers, unpack_at, display, now)
        envelope_id = getattr(data, "envelope_id", None)
        key = (username, str(envelope_id)) if envelope_id else (username, amount, people, unpack_at)
        learned = display == "NEW" and learn_box(username, key, amount, unpack_at, bool(tier), now)
        if learned:
            print("LEARNED", username, "score", round(score(username), 2), flush=True)
        if tier is None:
            skipped += 1
            print("BOX_SKIPPED", username, reason, flush=True)
            if learned:
                await save_state("box")
            return

        # Do not shadow the current box key when removing expired alerts.
        for old_key, expiry in list(alerted_envelopes.items()):
            if expiry <= now:
                del alerted_envelopes[old_key]
        if key in alerted_envelopes:
            skipped += 1
            print("BOX_SKIPPED", username, "duplicate", flush=True)
            if learned:
                await save_state("box")
            return
        alerted_envelopes[key] = unpack_at
        # Persist deduplication before sending, including across a redeploy.
        if not await save_state("box") or stop_event.is_set():
            alerted_envelopes.pop(key, None)
            skipped += 1
            print("BOX_SKIPPED", username, "storage_unavailable", flush=True)
            return
        # Recheck after persistence: a fast box can expire while Redis is saving.
        # A regular box may switch to fast only if it meets every fast criterion.
        fresh_viewers = current_viewers if time.monotonic() - viewer_time <= 120 else None
        tier, reason, remaining = classify_box(amount, people, fresh_viewers, unpack_at, display, time.time())
        if tier is None:
            skipped += 1
            print("BOX_SKIPPED", username, reason + "_after_save", flush=True)
            return
        print(tier, username, "seconds", remaining, flush=True)
        heading = "⚡ FAST WORTH IT" if tier == "FAST_WORTH_IT" else "WORTH IT"
        sent = await send(
            f"{heading} — Treasure Box\n@{username}\n"
            f"Reported box amount: {amount}\n"
            f"Viewers: {current_viewers}\n"
            f"Reported winner slots: {people}\n"
            f"Amount per viewer: {amount / current_viewers:.2f}\n"
            f"Time remaining before alert: {remaining}s\n"
            f"Open LIVE to confirm reward and eligibility.\n"
            f"https://www.tiktok.com/@{username}/live"
        )
        if sent:
            qualified += 1
            fast_qualified += int(tier == "FAST_WORTH_IT")
            print("ALERT_SENT", tier, username, "amount", amount, "seconds_at_send", remaining, flush=True)
        else:
            alerted_envelopes.pop(key, None)
            await save_state("box")

    try:
        if time.time() < sign_pause_until:
            return retry
        # Resolve the public room using the library's documented routes.
        # Keep the actual room ID so local distinct-room budgeting is possible.
        try:
            room_id = await client.web.fetch_room_id_from_html(client.unique_id)
        except Exception as exc:
            if type(exc).__name__ in ("UserOfflineError", "UserNotFoundError", "WebcastBlockedError"):
                raise
            room_id = await client.web.fetch_room_id_from_api(client.unique_id)
        if not room_id or not await client.web.fetch_is_live(room_id=int(room_id)):
            print("OFFLINE", username, flush=True)
            return retry
        if time.time() < sign_pause_until or not await reserve_room(room_id):
            print("BUDGET_PAUSED", username, flush=True)
            return retry
        # The library still performs its normal live check when connecting.
        socket_task = await asyncio.wait_for(client.start(room_id=int(room_id)), timeout=45)
        outcome = await wait_live_lease(socket_task, username, pairs, explore)
        if outcome == "rotated" and live_started is not None and recent_big_box(username) and signing_headroom():
            retry = PRIORITY_ROTATION_COOLDOWN
    except asyncio.TimeoutError:
        print("CONNECT_TIMEOUT", username, flush=True)
        retry = max(retry, 45 * 60)
    except Exception as exc:
        print("WATCH_ERROR", username, type(exc).__name__, flush=True)
        label = type(exc).__name__
        if label == "UserNotFoundError":
            retry = 24 * 3600
        elif label == "WebcastBlockedError":
            retry = 6 * 3600
        elif label == "JSONDecodeError":
            retry = 45 * 60
        if "RateLimit" in label:
            delay = getattr(exc, "retry_after", 3600)
            if not isinstance(delay, (int, float)) or not math.isfinite(delay):
                delay = 3600
            sign_pause_until = max(sign_pause_until, time.time() + max(3600, delay))
            print("SIGNING_PAUSED", flush=True)
    finally:
        connected.discard(username)
        active_live_started.pop(username, None)
        if live_started is not None:
            stats[username]["live_seconds"] += max(0, time.monotonic() - live_started)
        try:
            await asyncio.wait_for(client.disconnect(), timeout=8)
        except Exception as exc:
            print("DISCONNECT_ERROR", username, type(exc).__name__, flush=True)
        if socket_task is not None:
            if not socket_task.done():
                socket_task.cancel()
            await asyncio.gather(socket_task, return_exceptions=True)
        try:
            await asyncio.wait_for(client.web.close(), timeout=5)
        except Exception as exc:
            print("CLEANUP_ERROR", username, type(exc).__name__, flush=True)
        del client
        gc.collect()
    return retry


async def worker(pairs, slot):
    await asyncio.sleep(slot * 10)
    explore = slot >= WORKERS - EXPLORE_WORKERS
    while not stop_event.is_set():
        if not storage_ready:
            await asyncio.sleep(10)
            continue
        pair = choose_next(pairs, explore)
        if pair is None:
            await asyncio.sleep(10)
            continue
        username, group = pair
        if not explore:
            ranked_active.add(username)
        retry = OFFLINE_COOLDOWN
        print("WATCH_PICK", "explore" if explore else "ranked", username,
              "score", round(score(username), 2), flush=True)
        try:
            retry = await watch(username, group, pairs, explore)
        except Exception as exc:
            print("WORKER_ERROR", username, type(exc).__name__, flush=True)
        finally:
            busy.discard(username)
            ranked_active.discard(username)
            if not stop_event.is_set():
                next_check[username] = time.time() + retry
        await asyncio.sleep(10)


async def heartbeat():
    while True:
        await asyncio.sleep(1800)
        print("RANKING", ranking_report().replace("\n", " | "), flush=True)
        await send(
            f"Coin Finder alive\nConnected lives: {len(connected)}\n"
            f"Envelope events: {boxes}\nAlerts sent: {qualified} (fast: {fast_qualified})\nSkipped: {skipped}\nDiscovered candidates: {len(discovered)}\nStorage: {'connected' if storage_ready else 'waiting'}\nUptime: {int((time.time() - started) // 60)} min\n\nTop learning ranks:\n{ranking_report()}"
        )


async def main():
    start_health_server()
    print("TikTokLive version", version("TikTokLive"), flush=True)
    with open("usernames.json") as f:
        data = json.load(f)
    priority = [(u, c) for c, us in data.items() if c.startswith(("Confirmed", "Recent", "Observed", "Scout")) for u in us]
    groups = [(c, list(us)) for c, us in data.items() if not c.startswith(("Confirmed", "Recent", "Observed", "Scout"))]
    pairs = list(priority)
    while any(users for _, users in groups):
        for group, users in groups:
            if users:
                pairs.append((users.pop(0), group))
    global storage_client
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass
    async with httpx.AsyncClient(timeout=8) as storage_client:
        tasks = []
        initialized = False
        try:
            initialized = await start_storage(pairs)
            if not initialized:
                # Stay visible in Render without signing rooms or overwriting history.
                await stop_event.wait()
                return
            await send(f"Coin Finder V8 started\nMonitoring {len(pairs)} streamers\nSMART LEARNING MODE: 6 ranked + 4 exploration slots\nPublic cohost discovery active\nAdaptive live leases active\nWORTH IT + FAST WORTH IT filtering active\nPersistent storage: connected")
            tasks = [asyncio.create_task(storage_checkpoint()), asyncio.create_task(heartbeat()),
                     *[asyncio.create_task(worker(pairs, slot)) for slot in range(WORKERS)]]
            await stop_event.wait()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if initialized and has_lease:
                await save_state("shutdown")
            await release_storage()



if __name__ == "__main__":
    asyncio.run(main())
