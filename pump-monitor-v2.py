#!/usr/bin/env python3
"""
pump_monitor.py — Pump.fun new token monitor with Telegram alerts
Connects to pumpportal.fun WebSocket, filters tokens with Telegram links,
fetches metadata from URI, then sends photo+caption (or text fallback) to Telegram.
"""

import asyncio
import json
import logging
import time
from datetime import datetime

import aiohttp
import websockets

# ── CONFIG ────────────────────────────────────────────────────────────────────
BOT_TOKEN = "8567515148:AAFMpk9ELAwstHKwQ5Ghj6HvInWMfo4yFx0"
CHAT_ID   = "-1003591079636"

# Alert filters — set to True to require that field
REQUIRE_TELEGRAM = True
REQUIRE_TWITTER  = False
REQUIRE_WEBSITE  = False

WS_URL      = "wss://pumpportal.fun/api/data"
TG_API      = f"https://api.telegram.org/bot{BOT_TOKEN}"
RECONNECT_S = 3       # seconds before reconnect on drop
URI_TIMEOUT = 5       # seconds for metadata fetch
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pump_monitor")

stats = {"scanned": 0, "with_tg": 0, "alerted": 0}


# ── Telegram helpers ──────────────────────────────────────────────────────────

async def tg_send_photo(session: aiohttp.ClientSession, photo: str, caption: str) -> bool:
    """Try sendPhoto; returns True on success."""
    try:
        payload = {
            "chat_id":    CHAT_ID,
            "photo":      photo,
            "caption":    caption,
            "parse_mode": "HTML",
        }
        async with session.post(f"{TG_API}/sendPhoto", json=payload, timeout=aiohttp.ClientTimeout(total=10)) as r:
            data = await r.json()
            return data.get("ok", False)
    except Exception as e:
        log.debug("sendPhoto failed: %s", e)
        return False


async def tg_send_text(session: aiohttp.ClientSession, text: str) -> bool:
    try:
        payload = {
            "chat_id":                  CHAT_ID,
            "text":                     text,
            "parse_mode":               "HTML",
            "disable_web_page_preview": False,
        }
        async with session.post(f"{TG_API}/sendMessage", json=payload, timeout=aiohttp.ClientTimeout(total=10)) as r:
            data = await r.json()
            return data.get("ok", False)
    except Exception as e:
        log.warning("sendMessage failed: %s", e)
        return False


async def send_alert(session: aiohttp.ClientSession, token: dict,
                     telegram: str, twitter: str, website: str,
                     image: str, desc: str) -> None:
    """Build and dispatch the Telegram alert."""
    name   = token.get("name",              "Unknown")
    symbol = token.get("symbol",            "TOKEN")
    mint   = token.get("mint",              "")
    dev_w  = token.get("traderPublicKey",   "")

    pump_url = f"https://pump.fun/{mint}"
    scan_url = f"https://solscan.io/token/{mint}"

    dev_line = ""
    if dev_w:
        short = f"{dev_w[:8]}...{dev_w[-4:]}"
        dev_line = (
            f"\n👤 <b>Developer:</b> "
            f"<a href=\"https://pump.fun/profile/{dev_w}\">View Profile</a>"
            f" · <code>{short}</code>"
        )

    links = [f'<a href="{telegram}">📢 Telegram</a>']
    if twitter:
        links.append(f'<a href="{twitter}">🐦 Twitter</a>')
    if website:
        links.append(f'<a href="{website}">🌐 Website</a>')

    desc_line = f"\n📝 <i>{desc[:200]}</i>" if desc else ""

    msg = (
        f"🚀 <b>NEW PUMP.FUN TOKEN</b>\n"
        f"────────────────────\n"
        f"<b>{name}</b>  (<b>${symbol}</b>)\n"
        f"{desc_line}\n\n"
        f"📋 <b>Contract:</b>\n<code>{mint}</code>\n\n"
        f"🔗 <b>Links:</b>  {' · '.join(links)}"
        f"{dev_line}\n\n"
        f'<a href="{pump_url}">💳 Buy on Pump.fun</a>  ·  <a href="{scan_url}">🔍 Solscan</a>'
    )

    sent = False
    if image and image.startswith("http"):
        sent = await tg_send_photo(session, image, msg)

    if not sent:
        await tg_send_text(session, msg)

    stats["alerted"] += 1
    log.info("✅ Alert sent  %-20s  $%s", name, symbol)


# ── Metadata fetch ────────────────────────────────────────────────────────────

async def fetch_metadata(session: aiohttp.ClientSession, uri: str) -> dict:
    try:
        async with session.get(uri, timeout=aiohttp.ClientTimeout(total=URI_TIMEOUT)) as r:
            if r.content_type and "json" in r.content_type:
                return await r.json()
            text = await r.text()
            return json.loads(text)
    except Exception as e:
        log.debug("URI fetch failed (%s): %s", uri, e)
        return {}


# ── Token processor ───────────────────────────────────────────────────────────

async def process_token(session: aiohttp.ClientSession, token: dict) -> None:
    stats["scanned"] += 1

    twitter    = token.get("twitter",    "")
    telegram   = token.get("telegram",   "")
    website    = token.get("website",    "")
    image      = token.get("image_uri",  "") or token.get("image", "")
    desc       = token.get("description", "")

    # Fetch extra fields from metadata URI
    uri = token.get("uri", "")
    if uri:
        meta      = await fetch_metadata(session, uri)
        twitter   = meta.get("twitter",     twitter)
        telegram  = meta.get("telegram",    telegram)
        website   = meta.get("website",     website)
        image     = meta.get("image",       "") or meta.get("image_uri", "") or image
        desc      = meta.get("description", desc)

    if telegram:
        stats["with_tg"] += 1

    # Apply filters
    if REQUIRE_TELEGRAM and not telegram:
        return
    if REQUIRE_TWITTER and not twitter:
        return
    if REQUIRE_WEBSITE and not website:
        return

    name   = token.get("name",   "Unknown")
    symbol = token.get("symbol", "???")
    log.info(
        "🪙  %-20s  $%-10s  tg=%-3s  tw=%-3s",
        name[:20], symbol[:10],
        "yes" if telegram else "no",
        "yes" if twitter  else "no",
    )

    await send_alert(session, token, telegram, twitter, website, image, desc)


# ── WebSocket loop ────────────────────────────────────────────────────────────

async def ws_loop(session: aiohttp.ClientSession) -> None:
    while True:
        try:
            log.info("Connecting to %s …", WS_URL)
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=30) as ws:
                await ws.send(json.dumps({"method": "subscribeNewToken"}))
                log.info("✔  Subscribed — watching for new tokens")

                async for raw in ws:
                    try:
                        data = json.loads(raw)
                        if data.get("txType") == "create":
                            asyncio.create_task(process_token(session, data))
                    except json.JSONDecodeError:
                        pass

        except (websockets.ConnectionClosed, OSError, asyncio.TimeoutError) as e:
            log.warning("WS disconnected (%s) — reconnecting in %ds …", e, RECONNECT_S)
        except Exception as e:
            log.error("WS error: %s — reconnecting in %ds …", e, RECONNECT_S)

        await asyncio.sleep(RECONNECT_S)


# ── Stats printer ─────────────────────────────────────────────────────────────

async def print_stats() -> None:
    while True:
        await asyncio.sleep(60)
        log.info(
            "📊 Stats — scanned: %d | with_tg: %d | alerted: %d",
            stats["scanned"], stats["with_tg"], stats["alerted"],
        )


# ── Entry point ───────────────────────────────────────────────────────────────

async def main() -> None:
    log.info("=" * 52)
    log.info("  PUMP MONITOR — Python edition")
    log.info("  Filters: tg=%-5s  tw=%-5s  web=%s",
             REQUIRE_TELEGRAM, REQUIRE_TWITTER, REQUIRE_WEBSITE)
    log.info("=" * 52)

    connector = aiohttp.TCPConnector(limit=40)
    async with aiohttp.ClientSession(connector=connector) as session:
        await asyncio.gather(
            ws_loop(session),
            print_stats(),
        )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Stopped.")
