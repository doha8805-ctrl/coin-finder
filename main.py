
import asyncio, json, os, httpx
from TikTokLive import TikTokLiveClient
from TikTokLive.events import EnvelopeEvent, RoomUserSeqEvent, ConnectEvent

BOT=os.environ["TELEGRAM_BOT_TOKEN"]; CHAT=os.getenv("TELEGRAM_CHAT_ID","")
MIN_COINS=int(os.getenv("MIN_COINS","100")); MAX_VIEWERS=int(os.getenv("MAX_VIEWERS","1000"))
viewers={}
async def send(text):
    async with httpx.AsyncClient(timeout=10) as c:
        await c.post(f"https://api.telegram.org/bot{BOT}/sendMessage", json={"chat_id":CHAT,"text":text,"disable_web_page_preview":True})
async def watch(username,country):
    while True:
        kw={}
        if os.getenv("EULER_API_KEY"): kw["sign_api_key"]=os.getenv("EULER_API_KEY")
        client=TikTokLiveClient(unique_id=username,**kw)
        @client.on(RoomUserSeqEvent)
        async def on_viewers(event):
            try: viewers[username]=event.total
            except: pass
        @client.on(EnvelopeEvent)
        async def on_box(event):
            v=viewers.get(username,0)
            raw=str(event)
            print(username,country,"BOX",raw[:500],flush=True)
            await send(f"🎁 TREASURE BOX\n@{username} ({country})\n👥 Viewers: {v or 'unknown'}\n🔗 https://www.tiktok.com/@{username}/live\n\nRaw event: {raw[:350]}")
        try:
            await client.start()
        except Exception as e:
            print(username,"offline/error",e,flush=True)
        await asyncio.sleep(600)  # check again in 2 min if offline
async def main():
    data=json.load(open("usernames.json"))
    await send("✅ Coin Finder started - monitoring 100 streamers")
    await asyncio.gather(*[watch(u,c) for c,us in data.items() for u in us])
if __name__=="__main__": asyncio.run(main())
