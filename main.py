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
    except Exception as exc:
        print("TELEGRAM_ERROR", type(exc).__name__, flush=True)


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


async def watch(username, country):
    global boxes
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
                global boxes
                boxes += 1
                amount, people, unpack_at = envelope_details(event)
                current_viewers = viewers if time.monotonic() - viewer_time <= 120 else None
                print("BOX", username, country, "amount", amount, "people", people,
                      "unpack_at", unpack_at, "viewers", current_viewers,
                      "display", getattr(event, "display", None), flush=True)
                # Test mode: report only actual received envelope events; no eligibility labels.
                await send(
                    f"TREASURE BOX (test)\n@{username} ({country})\n"
                    f"Reported amount (unverified): {amount if amount is not None else '?'}\n"
                    f"Viewers: {current_viewers if current_viewers is not None else '?'}\n"
                    f"Reported people count: {people if people is not None else '?'}\n"
                    f"https://www.tiktok.com/@{username}/live"
                )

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
            f"Envelope events: {boxes}\nUptime: {int((time.time() - started) // 60)} min"
        )


async def main():
    start_health_server()
    print("TikTokLive version", version("TikTokLive"), flush=True)
    with open("usernames.json") as f:
        data = json.load(f)
    pairs = [(u, c) for c, us in data.items() for u in us]
    await send(f"Coin Finder V2 started\nMonitoring {len(pairs)} streamers\nTEST MODE: real envelope events")

    async def delayed(i, u, c):
        await asyncio.sleep(i * 10)
        await watch(u, c)

    await asyncio.gather(heartbeat(), *[delayed(i, u, c) for i, (u, c) in enumerate(pairs)])


if __name__ == "__main__":
    asyncio.run(main())
