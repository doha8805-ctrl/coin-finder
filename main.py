import asyncio
import json
import os
import threading
import time
import gc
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
SEM = asyncio.Semaphore(10)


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
    global boxes, qualified, skipped
    while True:
        async with SEM:
            client = TikTokLiveClient(unique_id=username)
            viewers = None
            viewer_time = 0.0
            activity_seen = False

            @client.on(ConnectEvent)
            async def on_connect(event):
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
                if not passed:
                    skipped += 1
                    print("BOX_SKIPPED", username, reason, flush=True)
                    return

                # Keep only still-active alert keys; use envelope ID when available.
                for key, expiry in list(alerted_envelopes.items()):
                    if expiry <= now:
                        del alerted_envelopes[key]
                envelope_id = getattr(data, "envelope_id", None)
                key = (username, str(envelope_id)) if envelope_id else (username, amount, people, unpack_at)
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
                # connect awaits the connection task until the stream ends.
                await client.connect()
            except Exception as exc:
                print("WATCH_ERROR", username, type(exc).__name__, flush=True)
            finally:
                connected.discard(username)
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
        await asyncio.sleep(1800)


async def heartbeat():
    while True:
        await asyncio.sleep(1800)
        await send(
            f"Coin Finder alive\nConnected lives: {len(connected)}\n"
            f"Envelope events: {boxes}\nQualified: {qualified}\nSkipped: {skipped}\nUptime: {int((time.time() - started) // 60)} min"
        )


async def main():
    start_health_server()
    print("TikTokLive version", version("TikTokLive"), flush=True)
    with open("usernames.json") as f:
        data = json.load(f)
    pairs = [(u, c) for c, us in data.items() for u in us]
    await send(f"Coin Finder V3 started\nMonitoring {len(pairs)} streamers\nWORTH IT MODE: filtered envelope alerts")

    async def delayed(i, u, c):
        await asyncio.sleep(i * 10)
        await watch(u, c)

    await asyncio.gather(heartbeat(), *[delayed(i, u, c) for i, (u, c) in enumerate(pairs)])


if __name__ == "__main__":
    asyncio.run(main())
