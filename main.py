
import asyncio, json, os, re, threading
from http.server import BaseHTTPRequestHandler, HTTPServer
import httpx
from TikTokLive import TikTokLiveClient
from TikTokLive.events import EnvelopeEvent

BOT=os.environ["TELEGRAM_BOT_TOKEN"]
CHAT=os.getenv("TELEGRAM_CHAT_ID","")
viewers={}
# health server so free host (Render) keeps service + UptimeRobot ping
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"Coin Finder running")
    def log_message(self,*a): pass
threading.Thread(target=lambda: HTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),H).serve_forever(),daemon=True).start()

async def get_chat():
    global CHAT
    if CHAT: return CHAT
    async with httpx.AsyncClient(timeout=15) as c:
        r=await c.get(f"https://api.telegram.org/bot{BOT}/getUpdates")
        for u in reversed(r.json().get("result",[])):
            m=u.get("message") or {}
            if m.get("chat",{}).get("id"):
                CHAT=str(m["chat"]["id"]); print("CHAT_ID",CHAT,flush=True); return CHAT
    return ""
async def send(text):
    chat=await get_chat()
    if not chat: print("No chat yet - send hi to bot",flush=True); return
    async with httpx.AsyncClient(timeout=15) as c:
        await c.post(f"https://api.telegram.org/bot{BOT}/sendMessage",json={"chat_id":chat,"text":text,"disable_web_page_preview":True})

def find_num(obj, keys):
    s=str(obj)
    for k in keys:
        m=re.search(rf"{k}\D{{0,20}}?(\d+)",s,re.I)
        if m: return int(m.group(1))
    return None

async def watch(username,country,sem):
    while True:
        client=TikTokLiveClient(unique_id=username)
        @client.on(EnvelopeEvent)
        async def on_box(event):
            data=getattr(event,"treasure_box_data",None) or getattr(event,"treasureBoxData",event)
            coins=find_num(data,["coins","coin_count","total_coins","amount"])
            winners=find_num(data,["recipient_count","recipientCount","count","people_count","winner"])
            v=getattr(client,"viewer_count",None) or viewers.get(username,0)
            print("BOX",username,country,coins,winners,v,str(data)[:400],flush=True)
            # WORTH IT filter (only skip when we are sure)
            if coins and v and coins/max(v,1) < 0.20: return
            if coins and coins < 100: return
            badge="🔥 WORTH IT" if coins and v and coins>=200 and coins/max(v,1)>=0.5 else "🎁 TREASURE BOX"
            share=f"\n💰 Share ~{coins//winners} coins" if coins and winners else ""
            await send(f"{badge}\n@{username} ({country})\n🪙 Coins: {coins or '?'}\n👥 Viewers: {v or '?'}\n🏆 Winners: {winners or '?'}{share}\n🔗 https://www.tiktok.com/@{username}/live")
        try:
            async with sem:
                await client.start()
        except Exception as e:
            print(username,"offline",type(e).__name__,flush=True)
        await asyncio.sleep(120)

async def main():
    data=json.load(open("usernames.json")); total=sum(len(v) for v in data.values())
    await send(f"✅ Coin Finder started\nMonitoring {total} streamers\nAlerts: WORTH IT boxes only")
    sem=asyncio.Semaphore(60)
    await asyncio.gather(*[watch(u,c,sem) for c,us in data.items() for u in us])
if __name__=="__main__": asyncio.run(main())
