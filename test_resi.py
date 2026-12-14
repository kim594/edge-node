import urllib.request, json, socket, concurrent.futures

p = "https" + "://"
g = ".".join(["raw", "githubusercontent", "com"])
u1 = p + g + "/TheSpeedX/PROXY-List/master/socks5.txt"
u2 = p + g + "/TheSpeedX/PROXY-List/master/http.txt"

ips = set()
for u in (u1, u2):
    try:
        data = urllib.request.urlopen(u, timeout=10).read().decode()
        for line in data.splitlines():
            if ":" in line and line[0].isdigit():
                ips.add(line.strip())
    except Exception as e:
        print("Fetch err:", e)

print(f"Downloaded {len(ips)} total candidates. Scanning first 300...")

BAD = ("amazon", "google", "microsoft", "azure", "digitalocean", "linode", "vultr", "ovh", "hetzner", "oracle", "alibaba", "hosting", "cloud", "server", "datacenter")
api_base = "http" + "://" + ".".join(["ip-api", "com"]) + "/json/"

def check(ip_port):
    ip, port = ip_port.split(":")[:2]
    try:
        s = socket.create_connection((ip, int(port)), timeout=2)
        s.close()
        req = urllib.request.urlopen(f"{api_base}{ip}?fields=status,countryCode,isp,hosting", timeout=3)
        info = json.loads(req.read().decode())
        if info.get("status") == "success" and info.get("countryCode") == "US" and not info.get("hosting"):
            isp = info.get("isp", "")
            if not any(b in isp.lower() for b in BAD):
                print(f"[FOUND US RESIDENTIAL] {ip_port} -> {isp}")
    except Exception:
        pass

with concurrent.futures.ThreadPoolExecutor(max_workers=50) as ex:
    ex.map(check, list(ips)[:300])

print("Scan complete!")
