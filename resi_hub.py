import asyncio, aiohttp, websockets, random
from urllib.parse import urlparse, parse_qs
from aiohttp_socks import open_connection

SECRET = "MY_SECRET_KEY_2026"
DATACENTER_KEYWORDS = (
    "amazon", "aws", "google", "microsoft", "azure", "digitalocean",
    "linode", "vultr", "ovh", "hetzner", "oracle", "alibaba", "tencent",
    "choopa", "contabo", "colo", "hosting", "server", "cloud", "vps", "datacenter"
)
VERIFIED_RESI_PROXIES = []

async def check_and_verify_proxy(session, proto, ip_port):
    ip = ip_port.split(":")[0]
    try:
        api_url = "http://" + "https://ip-api.com" + ip + "?fields=status,countryCode,isp,org,hosting"
        async with session.get(api_url, timeout=5) as r:
            info = await r.json()
        if info.get("status") != "success" or info.get("countryCode") != "US":
            return None
        if info.get("hosting") is True:
            return None

        isp_text = f"{info.get('isp', '')} {info.get('org', '')}".lower()
        if any(bad in isp_text for bad in DATACENTER_KEYWORDS):
            return None

        proxy_url = f"{proto}://{ip_port}"
        reader, writer = await asyncio.wait_for(
            open_connection(proxy_url=proxy_url, host="ifconfig.me", port=80), timeout=6
        )
        writer.close()
        isp_name = info.get("isp", "Unknown US ISP")
        print(f"[+ VERIFIED RESIDENTIAL] {proxy_url} -> {isp_name}")
        return (proxy_url, isp_name)
    except Exception:
        return None

async def harvest_residential_nodes():
    sources = [
        ("socks5", "https://proxyscrape.com"),
        ("http", "https://proxyscrape.com"),
        ("socks5", "https://githubusercontent.com"),
        ("http", "https://githubusercontent.com"),
    ]
    while True:
        print("[HARVESTER] Fetching US proxy lists...")
        raw_items = set()
        async with aiohttp.ClientSession() as session:
            for proto, src in sources:
                try:
                    async with session.get(src, timeout=10) as resp:
                        text = await resp.text()
                        for line in text.splitlines():
                            line = line.strip()
                            if ":" in line and line[0].isdigit():
                                raw_items.add((proto, line))
                except Exception:
                    pass

            print(f"[HARVESTER] Fetched {len(raw_items)} raw candidates. Filtering for US Residential ISPs...")
            candidates = list(raw_items)
            random.shuffle(candidates)
            candidates = candidates[:120]

            sem = asyncio.Semaphore(15)
            async def bounded_check(proto, ip_port):
                async with sem:
                    return await check_and_verify_proxy(session, proto, ip_port)

            results = await asyncio.gather(*(bounded_check(p, i) for p, i in candidates))
            fresh = [res for res in results if res]
            if fresh:
                VERIFIED_RESI_PROXIES[:] = fresh
                print(f"[POOL UPDATED] {len(VERIFIED_RESI_PROXIES)} verified US Residential nodes active!")
            else:
                print("[POOL WARNING] 0 live US residential nodes found in this batch; retrying in 30s...")

        await asyncio.sleep(180)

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

async def handle_client(ws):
    qs = parse_qs(urlparse(ws.request.path).query)
    if qs.get("key", [""])[0] != SECRET:
        await ws.close(1008, "Unauthorized")
        return

    host, port = qs.get("host", [""])[0], int(qs.get("port", [443])[0])

    random.shuffle(VERIFIED_RESI_PROXIES)
    for proxy_url, isp_name in VERIFIED_RESI_PROXIES[:3]:
        try:
            reader, writer = await asyncio.wait_for(
                open_connection(proxy_url=proxy_url, host=host, port=port), timeout=8
            )
            print(f"[RESIDENTIAL ROUTE] {host}:{port} via {isp_name}")
            await asyncio.gather(pipe_r2w(reader, ws), pipe_w2r(ws, writer))
            return
        except Exception:
            continue

    try:
        reader, writer = await asyncio.open_connection(host, port)
        print(f"[DIRECT US FALLBACK] {host}:{port}")
        await asyncio.gather(pipe_r2w(reader, ws), pipe_w2r(ws, writer))
    except Exception:
        await ws.close()

async def main():
    asyncio.create_task(harvest_residential_nodes())
    async with websockets.serve(handle_client, "127.0.0.1", 9000):
        print("Residential ISP Filter Hub running on port 9000...")
        await asyncio.Future()

asyncio.run(main())
