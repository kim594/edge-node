import asyncio, websockets
from urllib.parse import urlparse, parse_qs

SECRET = "MY_SECRET_KEY_2026"

async def pipe_r2w(reader, ws):
    try:
        while data := await reader.read(16384):
            await ws.send(data)
    except Exception: pass
    finally: await ws.close()

async def pipe_w2r(ws, writer):
    try:
        async for msg in ws:
            writer.write(msg.encode() if isinstance(msg, str) else msg)
            await writer.drain()
    except Exception: pass
    finally: writer.close()

async def handle(ws):
    qs = parse_qs(urlparse(ws.request.path).query)
    if qs.get("key", [""])[0] != SECRET:
        await ws.close(1008, "Unauthorized")
        return
    host, port = qs.get("host", [""])[0], int(qs.get("port", [443])[0])
    try:
        reader, writer = await asyncio.open_connection(host, port)
        await asyncio.gather(pipe_r2w(reader, ws), pipe_w2r(ws, writer))
    except Exception:
        await ws.close()

async def main():
    async with websockets.serve(handle, "127.0.0.1", 9000):
        print("Locked Exit Node running on 9000...")
        await asyncio.Future()

asyncio.run(main())
