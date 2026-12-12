#!/usr/bin/env python3
"""Tick watcher for Aerodrome Slipstream (CL) pools on Base.

Watches several pools (wstETH/WETH and cbETH/WETH). Each launch (GitHub Actions,
started every ~5 minutes by cron-job.org):
  * answers Telegram buttons/commands,
  * reads every Swap event since the last check (so even a short jump out of
    the tick and back is caught) and the current tick (slot0) of every pool,
  * alerts when the price leaves the watched tick; the alert repeats until you
    take a new tick, set one with /tick or pause that pool.
For cbETH it also compares the Aerodrome price with Coinbase's wrap rate
(api.exchange.coinbase.com/wrapped-assets/CBETH, refreshed once a day).
Set the repo variable RUN_SECONDS=270 for "fast mode" (stays ~4.5 min, checks every 20 s).

Only the Python standard library is used. State lives in state.json.
"""

import json
import math
import os
import time
import urllib.request
from datetime import datetime, timedelta, timezone

try:
    from zoneinfo import ZoneInfo
    LOCAL_TZ = ZoneInfo("Europe/Warsaw")
except Exception:  # pragma: no cover
    LOCAL_TZ = timezone(timedelta(hours=1))

STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state.json")

POOLS = {
    "wst": {"name": "wstETH/WETH", "address": "0x7f5964d8130D4F0c2ed9e7A4d6516bDdC218ce95", "lst": "wstETH"},
    "cb": {"name": "cbETH/WETH", "address": "0x03bf20662F76312aEc31EF28d4a024E1ECa108Af",
           "coinbase": "CBETH", "lst": "cbETH"},
}
ALIASES = {"wst": "wst", "wsteth": "wst", "w": "wst", "lido": "wst",
           "cb": "cb", "cbeth": "cb", "c": "cb", "coinbase": "cb"}

BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
CHAT_ID = str(os.environ.get("TELEGRAM_CHAT_ID", "")).strip()
RPC_URLS = [u.strip() for u in (
    os.environ.get("BASE_RPC_URLS")
    or "https://mainnet.base.org,https://base-rpc.publicnode.com,https://base.llamarpc.com,https://1rpc.io/base"
).split(",") if u.strip()]

RUN_SECONDS = int(os.environ.get("RUN_SECONDS") or "0")    # 0 = one check per launch (light mode)
POLL_SECONDS = int(os.environ.get("POLL_SECONDS", "20"))  # Telegram long-poll = pause between checks
REPEAT_SECONDS = 240                                      # repeat alert on every launch (~5 min)
MAX_LOG_BLOCKS = 30000                                    # how far back to scan swaps after a long pause
LOG_CHUNK = 1000
SMALL_LOG_CHUNK = 50                                      # fallback for RPCs with a 50-block limit
SMALL_LOG_MAX = 3000                                      # fallback scans at most this many recent blocks
COINBASE_REFRESH_LOCAL = (17, 15)                         # Coinbase updates the rate once a day
LN_TICK = math.log(1.0001)

SEL_SLOT0 = "0x3850c7bd"
SEL_TOKEN0 = "0x0dfe1681"
SEL_TOKEN1 = "0xd21220a7"
SEL_SYMBOL = "0x95d89b41"
SEL_DECIMALS = "0x313ce567"
# keccak("Swap(address,address,int256,int256,uint160,uint128,int24)")
SWAP_TOPIC = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"

POOL_DEFAULT = {
    "watch_tick": None,      # tick we watch; None = take current tick on first run
    "paused": False,
    "alert_active": False,   # latched once the price left the tick
    "last_alert_ts": 0,
    "seen_min": None,        # lowest / highest tick seen since the alert started
    "seen_max": None,
    "out_swaps": 0,          # swaps outside the tick since the alert started
    "last_block": None,      # last block scanned for Swap events
    "last_tick": None,
    "pool_meta": None,
}
POOL_KEYS = list(POOL_DEFAULT)


# ------------------------------------------------------------------ RPC

def http_json(url, payload=None, timeout=20):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json",
                                                          "User-Agent": "tick-watcher/3.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def rpc(method, params):
    last_err = None
    for url in RPC_URLS:
        try:
            res = http_json(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
            if "result" in res and res["result"] is not None:
                return res["result"]
            last_err = res.get("error", "empty result")
        except Exception as e:  # try the next RPC
            last_err = e
    raise RuntimeError(f"{method}: all RPCs failed: {last_err}")


def eth_call(to, data):
    res = rpc("eth_call", [{"to": to, "data": data}, "latest"])
    if res in ("0x", ""):
        raise RuntimeError("empty eth_call result")
    return res


def words(hexstr):
    h = hexstr[2:] if hexstr.startswith("0x") else hexstr
    return [h[i:i + 64] for i in range(0, len(h), 64)]


def to_int24(word):
    v = int(word, 16) & 0xFFFFFF
    return v - (1 << 24) if v >= (1 << 23) else v


def decode_string(hexstr):
    w = words(hexstr)
    try:
        offset = int(w[0], 16) // 32
        length = int(w[offset], 16)
        return bytes.fromhex("".join(w[offset + 1:]))[:length].decode("utf-8", "ignore") or "?"
    except Exception:
        try:
            return bytes.fromhex(w[0]).rstrip(b"\x00").decode("utf-8", "ignore") or "?"
        except Exception:
            return "?"


def read_tick(addr):
    return to_int24(words(eth_call(addr, SEL_SLOT0))[1])


def latest_block():
    return int(rpc("eth_blockNumber", []), 16)


def _swap_ticks(addr, from_block, to_block, chunk):
    ticks = []
    start = from_block
    while start <= to_block:
        end = min(start + chunk - 1, to_block)
        logs = rpc("eth_getLogs", [{"address": addr, "topics": [SWAP_TOPIC],
                                    "fromBlock": hex(start), "toBlock": hex(end)}])
        for log in logs:
            w = words(log["data"])
            if len(w) >= 5:
                ticks.append(to_int24(w[4]))
        start = end + 1
    return ticks


def swap_ticks(addr, from_block, to_block):
    """Ticks of every Swap event in [from_block, to_block]."""
    try:
        return _swap_ticks(addr, from_block, to_block, LOG_CHUNK)
    except Exception as e:  # some RPCs only allow small ranges
        print(f"getLogs big range failed ({e}); retrying in {SMALL_LOG_CHUNK}-block chunks")
        return _swap_ticks(addr, max(from_block, to_block - SMALL_LOG_MAX + 1), to_block, SMALL_LOG_CHUNK)


def read_meta(addr):
    meta = {}
    for side, sel in (("0", SEL_TOKEN0), ("1", SEL_TOKEN1)):
        taddr = "0x" + words(eth_call(addr, sel))[0][-40:]
        try:
            sym = decode_string(eth_call(taddr, SEL_SYMBOL))
        except Exception:
            sym = taddr[:8]
        try:
            dec = int(words(eth_call(taddr, SEL_DECIMALS))[0], 16)
        except Exception:
            dec = 18
        meta["sym" + side], meta["dec" + side] = sym, dec
    return meta


def price0(tick, meta):
    """Price of token0 in token1."""
    return (1.0001 ** tick) * (10 ** (meta["dec0"] - meta["dec1"]))


def price_text(tick, meta):
    if not meta or tick is None:
        return ""
    p = price0(tick, meta)
    return (f"1 {meta['sym0']} = {p:.6f} {meta['sym1']}\n"
            f"1 {meta['sym1']} = {1 / p:.6f} {meta['sym0']}")


# -------------------------------------------------------------- Coinbase

def local_now():
    return datetime.now(LOCAL_TZ)


def coinbase_due(cbs):
    """Refresh once a day, after COINBASE_REFRESH_LOCAL Warsaw time."""
    if not cbs or not cbs.get("rate"):
        return True
    fetched = datetime.fromtimestamp(cbs.get("ts", 0), LOCAL_TZ)
    now = local_now()
    h, m = COINBASE_REFRESH_LOCAL
    boundary = now.replace(hour=h, minute=m, second=0, microsecond=0)
    if now < boundary:
        boundary -= timedelta(days=1)
    return fetched < boundary


def refresh_coinbase(state, force=False):
    cbs = state.setdefault("coinbase", {})
    if not force and not coinbase_due(cbs):
        return
    try:
        data = http_json("https://api.exchange.coinbase.com/wrapped-assets/CBETH")
        rate = float(data["conversion_rate"])
        if rate > 0:
            if cbs.get("rate") and abs(rate - cbs["rate"]) > 1e-12:
                cbs["prev_rate"] = cbs["rate"]
            cbs.update(rate=rate, ts=time.time(),
                       redeem_days=data.get("redeem_time_estimate_days"), apy=data.get("apy"))
    except Exception as e:
        print(f"coinbase fetch failed: {e}")


def coinbase_text(key, tick, state):
    """'Aero дороже/дешевле Coinbase на N тиков' for the cbETH pool."""
    cfg = POOLS[key]
    meta = state["pools"][key].get("pool_meta")
    cbs = state.get("coinbase") or {}
    rate = cbs.get("rate")
    if not cfg.get("coinbase") or not meta or tick is None or not rate:
        return ""
    lst = cfg["lst"]
    p = price0(tick, meta)
    if meta["sym0"].lower() == lst.lower():
        aero = p                       # WETH per cbETH
        ref_tick = math.log(rate / (10 ** (meta["dec0"] - meta["dec1"]))) / LN_TICK
    elif meta["sym1"].lower() == lst.lower():
        aero = 1 / p
        ref_tick = -math.log(rate * (10 ** (meta["dec0"] - meta["dec1"]))) / LN_TICK
    else:
        return ""
    diff = math.log(aero / rate) / LN_TICK   # >0: cbETH дороже на Aerodrome
    pct = (aero / rate - 1) * 100
    when = datetime.fromtimestamp(cbs.get("ts", 0), LOCAL_TZ).strftime("%d.%m %H:%M")
    if abs(diff) < 0.5:
        verdict = "Aero ≈ Coinbase (разница меньше 1 тика)"
    elif diff > 0:
        verdict = f"🔴 Aero ДОРОЖЕ Coinbase на {diff:.1f} тика ({pct:+.3f}%): риск арбитража вниз"
    else:
        verdict = f"🟢 Aero ДЕШЕВЛЕ Coinbase на {abs(diff):.1f} тика ({pct:+.3f}%): есть запас вверх"
    return (f"Coinbase: 1 {lst} = {rate:.6f} ETH (курс от {when}), тик-эталон ≈ {ref_tick:.0f}\n"
            f"Aero: 1 {lst} = {aero:.6f} WETH\n{verdict}")


# ------------------------------------------------------------- Telegram

def tg(method, payload, timeout=20):
    if not BOT_TOKEN:
        print(f"[tg disabled] {method}: {payload}")
        return {"ok": False}
    try:
        return http_json(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", payload, timeout=timeout)
    except Exception as e:
        print(f"telegram {method} failed: {e}")
        return {"ok": False}


def keyboard(state, key=None):
    if key is None:  # general menu: one row per pool
        rows = []
        for k, cfg in POOLS.items():
            rows.append([{"text": f"📍 {cfg['name']}: взять тик", "callback_data": f"take:{k}"}])
        rows.append([{"text": "ℹ️ Статус всех пулов", "callback_data": "status:all"}])
        return {"inline_keyboard": rows}
    p = state["pools"][key]
    short = POOLS[key]["name"].split("/")[0]
    second = ({"text": "▶️ Возобновить", "callback_data": f"resume:{key}"} if p["paused"]
              else {"text": "⏸ Пауза", "callback_data": f"pause:{key}"})
    return {"inline_keyboard": [
        [{"text": f"📍 Взять текущий тик {short}", "callback_data": f"take:{key}"}],
        [second, {"text": "ℹ️ Статус", "callback_data": f"status:{key}"}],
    ]}


def send(text, state, key=None):
    tg("sendMessage", {"chat_id": CHAT_ID, "text": text, "reply_markup": keyboard(state, key)})


# ---------------------------------------------------------------- logic

def title(key):
    return f"[{POOLS[key]['name']}]"


def reset_alert(p):
    p.update(alert_active=False, last_alert_ts=0, seen_min=None, seen_max=None, out_swaps=0)


def set_watch(state, key, tick, reason):
    p = state["pools"][key]
    p["watch_tick"] = tick
    p["paused"] = False
    reset_alert(p)
    try:  # ignore swaps that happened before this moment
        p["last_block"] = latest_block()
    except Exception as e:
        print(f"latest_block failed: {e}")
    extra = coinbase_text(key, tick, state)
    send(f"📍 {title(key)} {reason}. Слежу за тиком {tick}.\n{price_text(tick, p.get('pool_meta'))}"
         + (f"\n{extra}" if extra else "") + "\nНапишу, как только цена выйдет из этого тика.", state, key)


def lst_dir(key, p, a, b):
    """+1 if moving the tick from a to b makes the LST more expensive in WETH, -1 if cheaper."""
    meta, lst = p.get("pool_meta"), POOLS[key].get("lst")
    if not meta or not lst or a is None or b is None or a == b:
        return 0
    up = b > a
    if meta["sym1"].lower() == lst.lower():   # LST is token1: its WETH price falls as tick rises
        up = not up
    return 1 if up else -1


def direction_text(key, p, tick):
    """Which side the price left the watched tick to, in plain words."""
    lst, w = POOLS[key].get("lst"), p["watch_tick"]
    if not lst or w is None:
        return ""
    def words_for(d):
        if d > 0:
            return f"📈 {lst} подорожал: цена ушла в сторону удорожания {lst}, позиция перелилась в WETH."
        return f"📉 {lst} подешевел: цена ушла в сторону удешевления {lst}, позиция перелилась в {lst}."
    d = lst_dir(key, p, w, tick)
    if d:
        return words_for(d)
    lo, hi = p.get("seen_min"), p.get("seen_max")
    dirs = {lst_dir(key, p, w, x) for x in (lo, hi) if x is not None and x != w}
    if len(dirs) == 1:
        return words_for(dirs.pop()) + " Сейчас цена вернулась в ваш тик."
    if len(dirs) == 2:
        return f"↕️ Цена ходила в обе стороны от тика ({lst} то дороже, то дешевле), сейчас снова в вашем тике."
    return ""


def range_text(p):
    lo, hi = p["seen_min"], p["seen_max"]
    if lo is None:
        return ""
    span = f"в тике {lo}" if lo == hi else f"в тиках от {lo} до {hi}"
    swaps = f", свопов вне тика: {p['out_swaps']}" if p["out_swaps"] else ""
    return f"Цена побывала {span}{swaps}."


def status_text(state, key):
    p = state["pools"][key]
    w, t = p["watch_tick"], p["last_tick"]
    lines = [f"ℹ️ {title(key)}", f"Отслеживаемый тик: {w}", f"Текущий тик: {t}"]
    if w is not None and t is not None:
        lines.append("Сейчас в тике ✅" if t == w else f"Сейчас вне тика ⚠️ (сдвиг {t - w:+d})")
    if p["alert_active"]:
        lines.append("Тревога активна: цена выходила из тика. " + range_text(p))
        lines.append(direction_text(key, p, t))
    lines.append("Оповещения: на паузе ⏸" if p["paused"] else "Оповещения: включены ▶️")
    lines.append(price_text(t, p.get("pool_meta")))
    lines.append(coinbase_text(key, t, state))
    return "\n".join(l for l in lines if l)


def help_text():
    return ("Команды:\n"
            "/status — статус обоих пулов\n"
            "/take wst | /take cb — взять текущий тик\n"
            "/tick cb 1351 — задать тик вручную\n"
            "/pause cb, /resume cb — пауза пула (без названия = оба)\n"
            "/coinbase — cbETH: Aero против Coinbase (обновить курс)\n"
            "Пулы: wst = wstETH/WETH, cb = cbETH/WETH")


def parse_pool(word):
    return ALIASES.get((word or "").lower())


def do_action(state, action, key, arg=None):
    keys = [key] if key else list(POOLS)
    if action == "take":
        for k in keys:
            try:
                t = read_tick(POOLS[k]["address"])
                state["pools"][k]["last_tick"] = t
                set_watch(state, k, t, "Новый тик сохранён")
            except Exception as e:
                send(f"❗ {title(k)} Не смог прочитать тик ({e}). Задайте вручную: /tick {k} <число>", state, k)
    elif action == "tick":
        try:
            set_watch(state, key, int(arg), "Тик задан вручную")
        except (TypeError, ValueError):
            send("Напишите так: /tick cb 1351  или  /tick wst -2234", state)
    elif action == "pause":
        for k in keys:
            state["pools"][k]["paused"] = True
            reset_alert(state["pools"][k])
            send(f"⏸ {title(k)} Оповещения на паузе. Последний тик: {state['pools'][k]['last_tick']}.", state, k)
    elif action == "resume":
        for k in keys:
            p = state["pools"][k]
            p["paused"] = False
            reset_alert(p)
            try:
                p["last_block"] = latest_block()
            except Exception:
                pass
            send(f"▶️ {title(k)} Оповещения включены. Слежу за тиком {p['watch_tick']}.", state, k)
    elif action == "status":
        for k in keys:
            send(status_text(state, k), state, k)
    elif action == "coinbase":
        refresh_coinbase(state, force=True)
        k = "cb"
        t = state["pools"][k]["last_tick"]
        cbs = state.get("coinbase") or {}
        extra = ""
        if cbs.get("redeem_days"):
            extra = f"\nВывод из обёртки на Coinbase: ~{float(cbs['redeem_days']):.1f} дн."
        send((coinbase_text(k, t, state) or "Курс Coinbase пока недоступен.") + extra, state, k)
    else:
        send(help_text(), state)


def handle_updates(state, wait):
    res = tg("getUpdates", {"offset": state["tg_offset"], "timeout": wait,
                            "allowed_updates": ["message", "callback_query"]}, timeout=wait + 15)
    if not res.get("ok"):
        if wait:
            time.sleep(min(wait, 5))
        return
    for upd in res.get("result", []):
        state["tg_offset"] = upd["update_id"] + 1
        action, key, arg, chat = "help", None, None, None
        if "callback_query" in upd:
            cq = upd["callback_query"]
            chat = str(cq.get("message", {}).get("chat", {}).get("id", ""))
            data = cq.get("data") or ""
            action, _, k = data.partition(":")
            key = None if k in ("", "all") else parse_pool(k)
            if not key and k and k != "all":   # legacy buttons from the one-pool version
                key = "wst"
            if data in ("take", "pause", "resume", "status"):
                action, key = data, "wst"
            tg("answerCallbackQuery", {"callback_query_id": cq["id"]})
        elif "message" in upd:
            msg = upd["message"]
            chat = str(msg.get("chat", {}).get("id", ""))
            parts = (msg.get("text") or "").strip().split()
            cmd = parts[0].split("@")[0].lower().lstrip("/") if parts else ""
            rest = parts[1:]
            if rest and parse_pool(rest[0]):
                key, rest = parse_pool(rest[0]), rest[1:]
            arg = rest[0] if rest else None
            action = cmd if cmd in ("take", "tick", "pause", "resume", "status", "coinbase") else "help"
            if action == "tick" and not key:
                if len(POOLS) == 1:
                    key = next(iter(POOLS))
                else:
                    send("Укажите пул: /tick wst -2234  или  /tick cb 1351", state)
                    continue

        if chat != CHAT_ID:  # ignore everyone except you
            continue
        do_action(state, action, key, arg)


def check_pool(state, key, head):
    """Scan swaps since the last check and the current tick; alert if needed."""
    cfg, p = POOLS[key], state["pools"][key]
    addr = cfg["address"]
    if not p.get("pool_meta"):
        p["pool_meta"] = read_meta(addr)
    tick = read_tick(addr)
    p["last_tick"] = tick
    if p["watch_tick"] is None:
        set_watch(state, key, tick, "Бот запущен")
    w = p["watch_tick"]

    swap_out = []
    if p["last_block"] is None:
        p["last_block"] = head
    elif head > p["last_block"]:
        start = max(p["last_block"] + 1, head - MAX_LOG_BLOCKS)
        try:
            swap_out = [t for t in swap_ticks(addr, start, head) if t != w]
            p["last_block"] = head
        except Exception as e:  # logs failed: fall back to the slot0 check only
            print(f"{key} getLogs failed: {e}")

    if p["paused"]:
        return

    seen = swap_out + ([tick] if tick != w else [])
    if seen:
        p["seen_min"] = min(seen + ([p["seen_min"]] if p["seen_min"] is not None else []))
        p["seen_max"] = max(seen + ([p["seen_max"]] if p["seen_max"] is not None else []))
        p["out_swaps"] += len(swap_out)

    now = time.time()
    meta = p.get("pool_meta")
    where = ("Сейчас цена снова в тике ✅, но выходила из него." if tick == w
             else f"Сейчас тик {tick} (сдвиг {tick - w:+d} от вашего).")
    extra = coinbase_text(key, tick, state)
    extra = f"\n{extra}" if extra else ""
    if seen:
        dtext = direction_text(key, p, tick)
        where = f"{dtext}\n{where}" if dtext else where
    if seen and not p["alert_active"]:
        p["alert_active"] = True
        p["last_alert_ts"] = now
        send(f"⚠️ {title(key)} Цена вышла из тика {w}!\n{where}\n{range_text(p)}\n"
             f"{price_text(tick, meta)}{extra}\n\n"
             f"После ребалансировки нажмите «📍 Взять текущий тик» или пришлите /tick {key} <число>. "
             f"«⏸ Пауза» остановит повторы.", state, key)
    elif p["alert_active"] and now - p["last_alert_ts"] >= REPEAT_SECONDS:
        p["last_alert_ts"] = now
        send(f"⚠️ {title(key)} Цена вышла из тика {w}!\n{where}\n{range_text(p)}\n"
             f"{price_text(tick, meta)}{extra}\n\n"
             f"После ребалансировки нажмите «📍 Взять текущий тик» или пришлите /tick {key} <число>. "
             f"«⏸ Пауза» остановит повторы.", state, key)


# ----------------------------------------------------------------- main

def load_state():
    try:
        with open(STATE_FILE) as f:
            s = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        s = {}
    pools = s.get("pools") or {}
    if "watch_tick" in s and "wst" not in pools:   # migrate the one-pool state
        pools["wst"] = {k: s[k] for k in POOL_KEYS if k in s}
    state = {"tg_offset": s.get("tg_offset", 0), "rpc_fail_count": s.get("rpc_fail_count", 0),
             "coinbase": s.get("coinbase") or {}, "pools": {}}
    for k in POOLS:
        state["pools"][k] = {**POOL_DEFAULT, **(pools.get(k) or {})}
    return state


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)
        f.write("\n")


def main():
    if not CHAT_ID:
        print("TELEGRAM_CHAT_ID is not set")
    state = load_state()
    deadline = time.time() + RUN_SECONDS

    while True:
        refresh_coinbase(state)
        handle_updates(state, wait=0)  # answer buttons first
        failed = False
        try:
            head = latest_block()
        except Exception as e:
            print(f"RPC error: {e}")
            head, failed = None, True
        if head is not None:
            for key in POOLS:
                try:
                    check_pool(state, key, head)
                except Exception as e:
                    print(f"{key} RPC error: {e}")
                    failed = True
        state["rpc_fail_count"] = state["rpc_fail_count"] + 1 if failed else 0
        if state["rpc_fail_count"] == 10:
            send("❗ Уже несколько минут не могу прочитать пулы (проблема с RPC). "
                 "Пока проверяйте позиции вручную.", state)
        save_state(state)
        for k, p in state["pools"].items():
            print(f"{k}: tick={p['last_tick']} watch={p['watch_tick']} paused={p['paused']} "
                  f"alert={p['alert_active']} block={p['last_block']}")
        remaining = deadline - time.time()
        if remaining <= 1:
            break
        handle_updates(state, wait=int(min(POLL_SECONDS, remaining)))  # waits, reacting instantly
        save_state(state)


if __name__ == "__main__":
    main()
