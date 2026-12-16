#!/usr/bin/env python3
"""Hyperliquid BTC 실제 청산 지도 수집기 (공개 데이터만, 비밀값 없음).

한 번 실행할 때:
  1) 주소 모으기 — 웹소켓 BTC 체결(users 칸)을 LISTEN_SEC초 듣고 + 리더보드 상위 계정(있으면)
  2) 포지션 조회 — clearinghouseState (무게 2, IP당 분당 1200 → 분당 MAX_PER_MIN개로 천천히)
  3) 청산 가격을 가격 칸(BIN 달러)에 롱·숏 금액(USD)으로 더함
  4) 커버율 = 본 BTC 포지션 합 ÷ Hyperliquid BTC 전체 OI
결과: data/latest.json, data/history.csv(한 줄 요약), data/addrs.json(주소 목록)
"""
import asyncio, csv, json, math, os, sys, time, urllib.request

API = "https://api.hyperliquid.xyz/info"
WS = "wss://api.hyperliquid.xyz/ws"
LB = "https://stats-data.hyperliquid.xyz/Mainnet/leaderboard"
COIN = "BTC"
BIN = 20.0                       # 가격 칸 (달러) — 차트 추정 히트맵과 같은 크기
RANGE = 0.30                     # 현재가 ±30%까지만 저장
LISTEN_SEC = int(os.environ.get("HL_LISTEN", "90"))
MAX_PER_MIN = int(os.environ.get("HL_RATE", "480"))      # 조회 속도 (한도 600/분의 80%)
SCAN_BUDGET = int(os.environ.get("HL_BUDGET", "3000"))   # 한 번에 조회할 최대 주소 수
LB_TOP = int(os.environ.get("HL_LB_TOP", "1500"))        # 리더보드에서 계정 크기 순 상위 몇 개
KEEP_DAYS = 14                   # 체결에 안 나온 지 며칠 지난 주소는 (포지션 없으면) 버림
DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")


def post(body, tries=4):
    data = json.dumps(body).encode()
    for i in range(tries):
        try:
            req = urllib.request.Request(API, data=data, headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(10 * (i + 1)); continue
            if i == tries - 1: raise
        except Exception:
            if i == tries - 1: raise
        time.sleep(2 * (i + 1))


def get_json(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "hl-liq"}), timeout=60) as r:
        return json.loads(r.read())


async def listen_trades(sec):
    """웹소켓 체결 스트림에서 주소 모으기 (웹소켓은 REST 무게를 안 씀)."""
    import websockets
    seen, n = set(), 0
    try:
        async with websockets.connect(WS, max_size=2 ** 23, ping_interval=20) as ws:
            await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "trades", "coin": COIN}}))
            end = time.time() + sec
            while time.time() < end:
                try:
                    msg = await asyncio.wait_for(ws.recv(), timeout=max(0.5, end - time.time()))
                except asyncio.TimeoutError:
                    break
                d = json.loads(msg)
                if d.get("channel") != "trades": continue
                for t in d.get("data") or []:
                    n += 1
                    for u in t.get("users") or []:
                        if isinstance(u, str) and u.startswith("0x"): seen.add(u.lower())
    except Exception as e:
        print("웹소켓 실패:", e, file=sys.stderr)
    return seen, n


def load(name, default):
    try:
        with open(os.path.join(DATA, name)) as f: return json.load(f)
    except Exception: return default


def main():
    t0 = time.time(); now = int(t0)
    os.makedirs(DATA, exist_ok=True)
    # 예약 실행 + Worker 깨우기가 겹치면 두 번째는 건너뜀 (20분 안에 만든 자료가 있으면)
    last = load("latest.json", {}).get("as_of", 0)
    if now - last < 1200 and not os.environ.get("HL_FORCE"):
        print(f"건너뜀: {now - last}초 전에 만든 자료가 있어요"); return
    book = load("addrs.json", {})          # addr -> {"seen": ts, "pos": 0/1}

    # 1) 주소 모으기
    ws_addrs, ntr = asyncio.run(listen_trades(LISTEN_SEC))
    for a in ws_addrs: book.setdefault(a, {"seen": now, "pos": 0})["seen"] = now
    try:   # 최근 체결 REST 한 번 (웹소켓 실패 대비)
        for t in post({"type": "recentTrades", "coin": COIN}) or []:
            for u in t.get("users") or []:
                if isinstance(u, str) and u.startswith("0x"): book.setdefault(u.lower(), {"seen": now, "pos": 0})["seen"] = now
    except Exception as e: print("recentTrades 실패:", e, file=sys.stderr)
    lb = []
    try:
        rows = get_json(LB).get("leaderboardRows") or []
        rows.sort(key=lambda r: -float(r.get("accountValue") or 0))
        lb = [str(r.get("ethAddress", "")).lower() for r in rows[:LB_TOP] if str(r.get("ethAddress", "")).startswith("0x")]
    except Exception as e: print("리더보드 실패:", e, file=sys.stderr)

    # 2) 조회 순서: 지난번 BTC 포지션 있던 주소 → 이번에 체결 본 주소 → 리더보드 상위 → 나머지(오래 안 본 순)
    order, seenset = [], set()
    def add(a):
        if a and a not in seenset: seenset.add(a); order.append(a)
    for a, v in book.items():
        if v.get("pos"): add(a)
    for a in ws_addrs: add(a)
    for a in lb: add(a)
    for a, v in sorted(book.items(), key=lambda kv: kv[1].get("chk", 0)): add(a)
    order = order[:SCAN_BUDGET]

    ctx = post({"type": "metaAndAssetCtxs"})
    names = [u["name"] for u in ctx[0]["universe"]]
    c = ctx[1][names.index(COIN)]
    mark, oi_coin = float(c["markPx"]), float(c["openInterest"])

    gap = 60.0 / MAX_PER_MIN
    pos, fails, nxt = [], 0, time.time()
    for a in order:
        w = nxt - time.time()
        if w > 0: time.sleep(w)
        nxt = time.time() + gap
        try: st = post({"type": "clearinghouseState", "user": a})
        except Exception: fails += 1; continue
        has = 0
        for ap in (st or {}).get("assetPositions") or []:
            p = ap.get("position") or {}
            if p.get("coin") != COIN: continue
            szi = float(p.get("szi") or 0)
            if szi == 0: continue
            has = 1
            lev = (p.get("leverage") or {})
            lq = p.get("liquidationPx")
            pos.append({"sz": szi, "e": float(p.get("entryPx") or 0), "lq": float(lq) if lq else None,
                        "lv": float(lev.get("value") or 0), "x": lev.get("type", "")})
        v = book.setdefault(a, {"seen": 0, "pos": 0}); v["pos"] = has; v["chk"] = now

    # 3) 가격 칸에 모으기
    lo, hi = mark * (1 - RANGE), mark * (1 + RANGE)
    bins = {}
    seen_coin = 0.0; noliq = 0.0; out_rng = 0.0
    for p in pos:
        sz = abs(p["sz"]); seen_coin += sz
        if not p["lq"]: noliq += sz; continue
        if not (lo <= p["lq"] <= hi): out_rng += sz; continue
        k = round(math.floor(p["lq"] / BIN) * BIN, 2)
        b = bins.setdefault(k, [0.0, 0.0])
        b[0 if p["sz"] > 0 else 1] += sz * p["lq"]          # 그 가격에서 청산될 금액(USD)
    rows = [[k, round(v[0]), round(v[1])] for k, v in sorted(bins.items())]
    longs = [p for p in pos if p["sz"] > 0]; shorts = [p for p in pos if p["sz"] < 0]
    top = sorted(pos, key=lambda p: -abs(p["sz"]))[:25]
    out = {
        "coin": COIN, "as_of": now, "mark": mark, "bin": BIN,
        "oi_btc": oi_coin, "seen_btc": round(seen_coin, 3),
        "coverage": round(seen_coin / (2 * oi_coin), 4) if oi_coin else None,   # OI는 한쪽 기준 → 롱+숏 합은 2배
        "no_liq_btc": round(noliq, 3), "out_range_btc": round(out_rng, 3),
        "n_pos": len(pos), "n_long": len(longs), "n_short": len(shorts),
        "long_btc": round(sum(p["sz"] for p in longs), 3), "short_btc": round(-sum(p["sz"] for p in shorts), 3),
        "n_scanned": len(order), "n_fail": fails, "n_addrs": len(book), "n_ws_trades": ntr, "n_ws_addrs": len(ws_addrs), "n_lb": len(lb),
        "secs": round(time.time() - t0),
        "bins": rows,   # [가격, 롱 청산 USD, 숏 청산 USD]
        "top": [{"side": "L" if p["sz"] > 0 else "S", "btc": round(abs(p["sz"]), 3), "entry": p["e"], "liq": p["lq"], "lev": p["lv"], "mode": p["x"]} for p in top],
    }

    # 오래된 주소 정리 (포지션 없고 KEEP_DAYS 동안 체결에 안 나옴)
    book = {a: v for a, v in book.items() if v.get("pos") or now - v.get("seen", 0) < KEEP_DAYS * 86400 or a in lb}
    with open(os.path.join(DATA, "latest.json"), "w") as f: json.dump(out, f, separators=(",", ":"))
    with open(os.path.join(DATA, "addrs.json"), "w") as f: json.dump(book, f, separators=(",", ":"), sort_keys=True)
    hp = os.path.join(DATA, "history.csv"); new = not os.path.exists(hp)
    with open(hp, "a", newline="") as f:
        w = csv.writer(f)
        if new: w.writerow(["as_of", "mark", "oi_btc", "seen_btc", "coverage", "n_pos", "long_btc", "short_btc", "n_scanned", "secs"])
        w.writerow([now, mark, oi_coin, out["seen_btc"], out["coverage"], len(pos), out["long_btc"], out["short_btc"], len(order), out["secs"]])
    print(json.dumps({k: v for k, v in out.items() if k not in ("bins", "top")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
