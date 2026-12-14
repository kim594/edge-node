import asyncio, websockets, uuid
from urllib.parse import urlparse, parse_qs

SECRET = "MY_SECRET_KEY_2026"
PROVIDERS = {}   # node_id -> {"ws": ws, "label": label, "pending": {req_id: Future}}

async def pipe_client_to_provider(client_ws, provider_ws, req_id):
    try:
        async for msg in client_ws:
            payload = msg.encode() if isinstance(msg, str) else msg
            await provider_ws.send(b"D|" + req_id.encode() + b"|" + payload)
    except Exception:
        pass
    finally:
        try:
            await provider_ws.send(b"C|" + req_id.encode())
        except Exception:
            pass

async def handle_connection(ws):
    qs = parse_qs(urlparse(ws.request.path).query)
    if qs.get("key", [""])[0] != SECRET:
        await ws.close(1008, "Unauthorized")
        return

    role = qs.get("role", ["client"])[0]

    # ROLE 1: Residential Exit Node registering its home Wi-Fi / Mobile IP
    if role == "provider":
        node_id = str(uuid.uuid4())[:8]
        label = qs.get("label", ["Home-WiFi"])[0]
        PROVIDERS[node_id] = {"ws": ws, "label": label, "clients": {}}
        print(f"[+ NODE ONLINE] {label} (ID: {node_id}) | Total Nodes: {len(PROVIDERS)}")
        try:
            async for msg in ws:
                if isinstance(msg, bytes) and msg.startswith(b"D|"):
                    _, req_id, data = msg.split(b"|", 2)
                    c_ws = PROVIDERS[node_id]["clients"].get(req_id.decode())
                    if c_ws:
                        await c_ws.send(data)
                elif isinstance(msg, bytes) and msg.startswith(b"C|"):
                    _, req_id = msg.split(b"|", 1)
                    c_ws = PROVIDERS[node_id]["clients"].pop(req_id.decode(), None)
                    if c_ws:
                        await c_ws.close()
        except Exception:
            pass
        finally:
            PROVIDERS.pop(node_id, None)
            print(f"[- NODE OFFLINE] {label} (ID: {node_id})")

    # ROLE 2: Your Laptop requesting a Residential Exit Node
    else:
        if not PROVIDERS:
            print("[!] Client rejected: No Residential Exit Nodes online!")
            await ws.close(1013, "No residential nodes available")
            return

        node_id, node = next(iter(PROVIDERS.items()))
        req_id = str(uuid.uuid4())[:8]
        host = qs.get("host", [""])[0]
        port = qs.get("port", ["443"])[0]

        node["clients"][req_id] = ws
        await node["ws"].send(f"O|{req_id}|{host}|{port}".encode())
        await pipe_client_to_provider(ws, node["ws"], req_id)
        node["clients"].pop(req_id, None)

async def main():
    async with websockets.serve(handle_connection, "127.0.0.1", 9000):
        print("Residential Mesh Relay Hub running on port 9000...")
        await asyncio.Future()

asyncio.run(main())
