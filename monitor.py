#!/usr/bin/env python3
"""Tick watcher for an Aerodrome Slipstream (CL) pool on Base.

GitHub Actions starts this script every ~5-15 minutes. Each launch:
  * answers Telegram buttons/commands sent since the last launch,
  * reads every Swap event since the last check (so even a 10-second jump
    out of the tick and back is caught, like Tenderly did),
  * reads the current tick (slot0).
Set the repo variable RUN_SECONDS=270 for "fast mode" (stays ~4.5 min, checks every 20 s).

Once the price leaves the watched tick, the alert is "latched": it repeats
every 5 minutes, even if the price bounced back, until you press
"Take current tick", set a tick with /tick, or press "Pause".

Only the Python standard library is used. State lives in state.json.
"""

import json
import os
import time
import urllib.request

STATE_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state.json")

POOL = os.environ.get("POOL_ADDRESS") or "0x7f5964d8130D4F0c2ed9e7A4d6516bDdC218ce95"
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

SEL_SLOT0 = "0x3850c7bd"
SEL_TOKEN0 = "0x0dfe1681"
SEL_TOKEN1 = "0xd21220a7"
SEL_SYMBOL = "0x95d89b41"
SEL_DECIMALS = "0x313ce567"
# keccak("Swap(address,address,int256,int256,uint160,uint128,int24)")
SWAP_TOPIC = "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"

BTN_TAKE, BTN_PAUSE, BTN_RESUME, BTN_STATUS = "take", "pause", "resume", "status"

DEFAULT_STATE = {
    "watch_tick": None,      # tick we watch; None = take current tick on first run
    "paused": False,
    "alert_active": False,   # latched once the price left the tick
    "last_alert_ts": 0,
    "seen_min": None,        # lowest / highest tick seen since the alert started
    "seen_max": None,
    "out_swaps": 0,          # swaps outside the tick since the alert started
    "last_block": None,      # last block scanned for Swap events
    "last_tick": None,
    "tg_offset": 0,
    "rpc_fail_count": 0,
    "pool_meta": None,
}


# ------------------------------------------------------------------ RPC

def http_json(url, payload=None, timeout=20):
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json",
                                                          "User-Agent": "tick-watcher/2.0"})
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


def read_tick():
    return to_int24(words(eth_call(POOL, SEL_SLOT0))[1])


def latest_block():
    return int(rpc("eth_blockNumber", []), 16)


def swap_ticks(from_block, to_block):
    """Ticks of every Swap event in [from_block, to_block]."""
    ticks = []
    start = from_block
    while start <= to_block:
        end = min(start + LOG_CHUNK - 1, to_block)
        logs = rpc("eth_getLogs", [{"address": POOL, "topics": [SWAP_TOPIC],
                                    "fromBlock": hex(start), "toBlock": hex(end)}])
        for log in logs:
            w = words(log["data"])
            if len(w) >= 5:
                ticks.append(to_int24(w[4]))
        start = end + 1
    return ticks


def read_meta():
    meta = {}
    for side, sel in (("0", SEL_TOKEN0), ("1", SEL_TOKEN1)):
        addr = "0x" + words(eth_call(POOL, sel))[0][-40:]
        try:
            sym = decode_string(eth_call(addr, SEL_SYMBOL))
        except Exception:
            sym = addr[:8]
        try:
            dec = int(words(eth_call(addr, SEL_DECIMALS))[0], 16)
        except Exception:
            dec = 18
        meta["sym" + side], meta["dec" + side] = sym, dec
    return meta


def price_text(tick, meta):
    if not meta or tick is None:
        return ""
    p = (1.0001 ** tick) * (10 ** (meta["dec0"] - meta["dec1"]))
    return (f"1 {meta['sym0']} = {p:.6f} {meta['sym1']}\n"
            f"1 {meta['sym1']} = {1 / p:.6f} {meta['sym0']}")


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


def keyboard(paused):
    second = ({"text": "▶️ Возобновить", "callback_data": BTN_RESUME} if paused
              else {"text": "⏸ Пауза", "callback_data": BTN_PAUSE})
    return {"inline_keyboard": [
        [{"text": "📍 Взять текущий тик", "callback_data": BTN_TAKE}],
        [second, {"text": "ℹ️ Статус", "callback_data": BTN_STATUS}],
    ]}


def send(text, state):
    tg("sendMessage", {"chat_id": CHAT_ID, "text": text, "reply_markup": keyboard(state["paused"])})


# ---------------------------------------------------------------- logic

def reset_alert(state):
    state.update(alert_active=False, last_alert_ts=0, seen_min=None, seen_max=None, out_swaps=0)


def set_watch(state, tick, reason):
    state["watch_tick"] = tick
    state["paused"] = False
    reset_alert(state)
    try:  # ignore swaps that happened before this moment
        state["last_block"] = latest_block()
    except Exception as e:
        print(f"latest_block failed: {e}")
    meta = state.get("pool_meta")
    send(f"📍 {reason}. Слежу за тиком {tick}.\n{price_text(tick, meta)}\n"
         f"Напишу, как только цена выйдет из этого тика.", state)


def range_text(state):
    lo, hi = state["seen_min"], state["seen_max"]
    if lo is None:
        return ""
    span = f"в тике {lo}" if lo == hi else f"в тиках от {lo} до {hi}"
    swaps = f", свопов вне тика: {state['out_swaps']}" if state["out_swaps"] else ""
    return f"Цена побывала {span}{swaps}."


def status_text(state):
    w, t = state["watch_tick"], state["last_tick"]
    lines = ["ℹ️ Статус", f"Отслеживаемый тик: {w}", f"Текущий тик: {t}"]
    if w is not None and t is not None:
        lines.append("Сейчас в тике ✅" if t == w else f"Сейчас вне тика ⚠️ (сдвиг {t - w:+d})")
    if state["alert_active"]:
        lines.append("Тревога активна: цена выходила из тика. " + range_text(state))
    lines.append("Оповещения: на паузе ⏸" if state["paused"] else "Оповещения: включены ▶️")
    lines.append(price_text(t, state.get("pool_meta")))
    return "\n".join(l for l in lines if l)


def handle_updates(state, wait):
    res = tg("getUpdates", {"offset": state["tg_offset"], "timeout": wait,
                            "allowed_updates": ["message", "callback_query"]}, timeout=wait + 15)
    if not res.get("ok"):
        if wait:
            time.sleep(min(wait, 5))
        return
    for upd in res.get("result", []):
        state["tg_offset"] = upd["update_id"] + 1
        action, arg, chat = None, None, None
        if "callback_query" in upd:
            cq = upd["callback_query"]
            chat = str(cq.get("message", {}).get("chat", {}).get("id", ""))
            action = cq.get("data")
            tg("answerCallbackQuery", {"callback_query_id": cq["id"]})
        elif "message" in upd:
            msg = upd["message"]
            chat = str(msg.get("chat", {}).get("id", ""))
            parts = (msg.get("text") or "").strip().split()
            cmd = parts[0].split("@")[0].lower() if parts else ""
            arg = parts[1] if len(parts) > 1 else None
            action = {"/take": BTN_TAKE, "/pause": BTN_PAUSE, "/resume": BTN_RESUME,
                      "/status": BTN_STATUS, "/tick": "set_tick"}.get(cmd, "menu")

        if chat != CHAT_ID:  # ignore everyone except you
            continue

        if action == BTN_TAKE:
            try:
                t = read_tick()
                state["last_tick"] = t
                set_watch(state, t, "Новый тик сохранён")
            except Exception as e:
                send(f"❗ Не смог прочитать текущий тик ({e}). Задайте вручную: /tick <число>", state)
        elif action == "set_tick":
            try:
                set_watch(state, int(arg), "Тик задан вручную")
            except (TypeError, ValueError):
                send("Напишите так: /tick -1122", state)
        elif action == BTN_PAUSE:
            state["paused"] = True
            reset_alert(state)
            send(f"⏸ Оповещения на паузе. Последний тик: {state['last_tick']}.", state)
        elif action == BTN_RESUME:
            state["paused"] = False
            reset_alert(state)
            try:
                state["last_block"] = latest_block()
            except Exception:
                pass
            send(f"▶️ Оповещения включены. Слежу за тиком {state['watch_tick']}.", state)
        elif action == BTN_STATUS:
            send(status_text(state), state)
        else:
            send("Кнопки ниже, или команда /tick <число>, например /tick -1122.\n\n"
                 + status_text(state), state)


def check_pool(state):
    """Scan swaps since the last check and the current tick; alert if needed."""
    tick = read_tick()
    state["last_tick"] = tick
    head = latest_block()
    w = state["watch_tick"]

    swap_out = []
    if state["last_block"] is None:
        state["last_block"] = head
    elif head > state["last_block"]:
        start = max(state["last_block"] + 1, head - MAX_LOG_BLOCKS)
        try:
            swap_out = [t for t in swap_ticks(start, head) if w is not None and t != w]
            state["last_block"] = head
        except Exception as e:  # logs failed: fall back to the slot0 check only
            print(f"getLogs failed: {e}")

    if state["paused"] or w is None:
        return

    seen = swap_out + ([tick] if tick != w else [])
    if seen:
        state["seen_min"] = min(seen + ([state["seen_min"]] if state["seen_min"] is not None else []))
        state["seen_max"] = max(seen + ([state["seen_max"]] if state["seen_max"] is not None else []))
        state["out_swaps"] += len(swap_out)

    now = time.time()
    meta = state.get("pool_meta")
    where = ("Сейчас цена снова в тике ✅, но выходила из него." if tick == w
             else f"Сейчас тик {tick} ({'выше ⬆️' if tick > w else 'ниже ⬇️'}, сдвиг {tick - w:+d}).")
    if seen and not state["alert_active"]:
        state["alert_active"] = True
        state["last_alert_ts"] = now
        send(f"⚠️ Цена вышла из тика {w}!\n{where}\n{range_text(state)}\n{price_text(tick, meta)}\n\n"
             f"После ребалансировки нажмите «📍 Взять текущий тик» или пришлите /tick <число>. "
             f"«⏸ Пауза» остановит повторы.", state)
    elif state["alert_active"] and now - state["last_alert_ts"] >= REPEAT_SECONDS:
        state["last_alert_ts"] = now
        send(f"🔁 Напоминание: цена выходила из тика {w}.\n{where}\n{range_text(state)}\n"
             f"{price_text(tick, meta)}", state)


# ----------------------------------------------------------------- main

def load_state():
    try:
        with open(STATE_FILE) as f:
            s = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        s = {}
    s.pop("tolerance", None)
    return {**DEFAULT_STATE, **s}


def save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2, ensure_ascii=False)
        f.write("\n")


def main():
    if not CHAT_ID:
        print("TELEGRAM_CHAT_ID is not set")
    state = load_state()
    deadline = time.time() + RUN_SECONDS

    try:
        if not state.get("pool_meta"):
            state["pool_meta"] = read_meta()
        if state["watch_tick"] is None:
            t = read_tick()
            state["last_tick"] = t
            set_watch(state, t, "Бот запущен")
    except Exception as e:
        print(f"startup RPC error: {e}")

    while True:
        handle_updates(state, wait=0)  # answer buttons first
        try:
            check_pool(state)
            state["rpc_fail_count"] = 0
        except Exception as e:
            print(f"RPC error: {e}")
            state["rpc_fail_count"] += 1
            if state["rpc_fail_count"] == 10:
                send("❗ Уже несколько минут не могу прочитать пул (проблема с RPC). "
                     "Пока проверяйте позицию вручную.", state)
        save_state(state)
        print(f"tick={state['last_tick']} watch={state['watch_tick']} "
              f"paused={state['paused']} alert={state['alert_active']} block={state['last_block']}")
        remaining = deadline - time.time()
        if remaining <= 1:
            break
        handle_updates(state, wait=int(min(POLL_SECONDS, remaining)))  # waits, reacting instantly
        save_state(state)


if __name__ == "__main__":
    main()
