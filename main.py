
import asyncio, json, os, re, threading, time
from http.server import BaseHTTPRequestHandler, HTTPServer
import httpx
from TikTokLive import TikTokLiveClient
from TikTokLive.events import EnvelopeEvent
BOT=os.environ["TELEGRAM_BOT_TOKEN"]; CHAT=os.getenv("TELEGRAM_CHAT_ID","")
connected=set(); boxes=0; started=time.time(); SEM=asyncio.Semaphore(10)
class H(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200);self.end_headers();self.wfile.write(f"connected={len(connected)} boxes={boxes}".encode())
    def log_message(self,*a): pass
threading.Thread(target=lambda:HTTPServer(("0.0.0.0",int(os.getenv("PORT","10000"))),H).serve_forever(),daemon=True).start()
async def get_chat():
    global CHAT
    if CHAT: return CHAT
    async with httpx.AsyncClient(timeout=15) as c:
        r=await c.get(f"https://api.telegram.org/bot{BOT}/getUpdates")
        for u in reversed(r.json().get("result",[])):
            m=u.get("message") or {}
            if m.get("chat",{}).get("id"): CHAT=str(m["chat"]["id"]);print("CHAT_ID",CHAT,flush=True);return CHAT
    return ""
async def send(text):
    chat=await get_chat()
    if not chat: print("NO CHAT",flush=True);return
    async with httpx.AsyncClient(timeout=15) as c:
        r=await c.post(f"https://api.telegram.org/bot{BOT}/sendMessage",json={"chat_id":chat,"text":text,"disable_web_page_preview":True})
        print("TELEGRAM",r.status_code,flush=True)
def find_num(obj,keys):
    s=str(obj)
    for k in keys:
        m=re.search(rf"{k}\D{{0,20}}?(\d+)",s,re.I)
        if m:return int(m.group(1))
async def _watch_once(username,country):
    global boxes
    while True:
        kw={}
        if os.getenv("SIGN_API_KEY") or os.getenv("EULER_API_KEY"):kw["tiktok_sign_api_key"]=os.getenv("SIGN_API_KEY") or os.getenv("EULER_API_KEY")
        client=TikTokLiveClient(unique_id=username,**kw)
        @client.on(EnvelopeEvent)
        async def on_box(event):
            global boxes;boxes+=1
            data=getattr(event,"treasure_box_data",None) or getattr(event,"treasureBoxData",event)
            coins=find_num(data,["coins","coin_count","total_coins","amount"])
            winners=find_num(data,["recipient_count","recipientCount","people_count","winner","count"])
            v=getattr(client,"viewer_count",0)
            print("BOX",username,country,coins,winners,v,str(data)[:500],flush=True)
            worth = coins and v and coins>=200 and coins/max(v,1)>=0.5
            badge="🔥 WORTH IT" if worth else "🎁 TREASURE BOX (test)"
            await send(f"{badge}\n@{username} ({country})\n🪙 Coins: {coins or '?'}\n👥 Viewers: {v or '?'}\n🏆 Winners: {winners or '?'}\n🔗 https://www.tiktok.com/@{username}/live")
        try:
            async with SEM:
                await client.start();connected.add(username);print("CONNECTED",username,len(connected),flush=True)
                while getattr(client,"connected",True): await asyncio.sleep(30)
        except Exception as e: print(username,"offline",type(e).__name__,str(e)[:120],flush=True)
        connected.discard(username)
        try: await client.stop()
        except: pass
        del client
        import gc;gc.collect()
        await asyncio.sleep(1800)
async def heartbeat():
    while True:
        await asyncio.sleep(1800)
        await send(f"💓 Coin Finder alive\nConnected lives: {len(connected)}\nBoxes found: {boxes}\nUptime: {int((time.time()-started)//60)} min")
async def main():
    data=json.load(open("usernames.json"));total=sum(len(v) for v in data.values())
    await send(f"✅ Coin Finder started\nMonitoring {total} streamers\nTEST MODE: all boxes")
    pairs=[(u,c) for c,us in data.items() for u in us]
    async def delayed(i,u,c):
        await asyncio.sleep(i*10);await _watch_once(u,c)
    await asyncio.gather(heartbeat(),*[delayed(i,u,c) for i,(u,c) in enumerate(pairs)])
if __name__=="__main__":asyncio.run(main())
