import asyncio, aiohttp, websockets, random, ssl
from urllib.parse import urlparse, parse_qs
from aiohttp_socks import open_connection

SECRET = "MY_SECRET_KEY_2026"
BAD = ("amazon", "aws", "google", "microsoft", "azure", "digitalocean", "linode", "vultr", "ovh", "hetzner", "oracle", "alibaba", "hosting", "cloud", "server", "vps", "datacenter")
RESI_POOL = []
SSL_CTX = ssl.create_default_context()

p = "https" + "://"
g = ".".join(["raw", "githubusercontent", "com"])
SOURCES = [
    p + g + "/TheSpeedX/PROXY-List/master/socks5.txt",
    p + g + "/monosans/proxy-list/main/proxies/socks5.txt",
]
API_BASE = "http" + "://" + ".".join(["ip-api", "com"]) + "/json/"
TEST_HOST = ".".join(["www", "google", "com"])

async def verify_node(session, ip_port):
    ip = ip_port.split(":")[0]
    try:
        async with session.get(f"{API_BASE}{ip}?fields=status,countryCode,isp,hosting", timeout=4) as r:
            info = await r.json()
        if info.get("status") != "success" or info.get("countryCode") != "US" or info.get("hosting"):
            return
        isp = info.get("isp", "")
        if any(b in isp.lower() for b in BAD):
            return

        proxy_url = f"socks5://{ip_port}"
        reader, writer = await asyncio.wait_for(
            open_connection(proxy_url=proxy_url, host=TEST_HOST, port=443), timeout=5
        )
        transport = writer.transport
        loop = asyncio.get_running_loop()
        new_transport = await asyncio.wait_for(
            loop.start_tls(transport, transport.get_protocol(), SSL_CTX, server_hostname=TEST_HOST),
            timeout=5
        )
        new_transport.close()

        item = (proxy_url, isp)
        if item not in RESI_POOL:
            RESI_POOL.append(item)
            print(f"[+ VERIFIED CLEAN SSL] {proxy_url} -> {isp} (Pool: {len(RESI_POOL)})")
    except Exception:
        pass

async def refresh_pool():
    while True:
        print("[SCANNER] Scanning SOCKS5 feeds for clean-SSL US Residential ISPs...")
        raw = set()
        async with aiohttp.ClientSession() as session:
            for url in SOURCES:
                try:
                    async with session.get(url, timeout=10) as resp:
                        text = await resp.text()
                        for line in text.splitlines():
                            line = line.strip()
                            if ":" in line and line[0].isdigit():
                                raw.add(line)
                except Exception:
                    pass

            candidates = list(raw)
            random.shuffle(candidates)
            sem = asyncio.Semaphore(60)
            async def bounded(ip_p):
                async with sem:
                    await verify_node(session, ip_p)

            await asyncio.gather(*(bounded(ip_p) for ip_p in candidates[:1500]))
            print(f"[SCAN COMPLETE] {len(RESI_POOL)} clean-SSL US Residential nodes active!")
        await asyncio.sleep(240)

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

    if not RESI_POOL:
        await ws.close(1013, "Scanning")
        return

    random.shuffle(RESI_POOL)
    for proxy_url, isp in RESI_POOL[:6]:
        try:
            reader, writer = await asyncio.wait_for(
                open_connection(proxy_url=proxy_url, host=host, port=port), timeout=6
            )
            print(f"[CLEAN RESIDENTIAL EXIT] {host}:{port} via {isp}")
            await asyncio.gather(pipe_r2w(reader, ws), pipe_w2r(ws, writer))
            return
        except Exception:
            continue

    await ws.close()

async def main():
    asyncio.create_task(refresh_pool())
    async with websockets.serve(handle, "127.0.0.1", 9000):
        print("Clean-SSL US Residential Router running on port 9000...")
        await asyncio.Future()

asyncio.run(main())
