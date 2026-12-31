import asyncio
import itertools
import os
import random
import threading
import time
from pathlib import Path

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands

# ---------------- CONFIG ----------------
BOT_TOKEN = os.getenv("DISCORD_TOKEN", "YOUR_BOT_TOKEN")
GUILD_ID = int(os.getenv("GUILD_ID", "0"))          # 0 = global commands
FRIEND_URL = "https://friends.roblox.com/v1/users/{target}/request-friend"
CSRF_URL = "https://auth.roblox.com/v2/logout"      # any authed endpoint that returns X-CSRF-Token

# Pacing: per-cookie seconds between requests (keep >= 1.0, higher = safer)
PER_COOKIE_DELAY = 1.5
MAX_CONCURRENT_PER_COOKIE = 1
# ----------------------------------------

BASE = Path(__file__).parent


def load_lines(name: str) -> list[str]:
    p = BASE / name
    if not p.exists():
        return []
    return [l.strip() for l in p.read_text().splitlines() if l.strip()]


COOKIES = load_lines("cookies.txt")
PROXIES = load_lines("proxies.txt")
TARGETS = [int(x) for x in load_lines("targets.txt") if x.isdigit()]


class CookieWorker:
    """Owns one cookie, one proxy, one aiohttp session, and its own rate pacing."""

    def __init__(self, cookie: str, proxy: str | None, target_queue: asyncio.Queue):
        self.cookie = cookie
        self.proxy = proxy
        self.queue = target_queue
        self.session: aiohttp.ClientSession | None = None
        self.csrf: str | None = None
        self.sent = 0
        self.failed = 0
        self.session_expired = False

    async def _ensure_session(self):
        if self.session is None or self.session.closed:
            connector = aiohttp.TCPConnector(ssl=False)
            self.session = aiohttp.ClientSession(
                connector=connector,
                cookie_jar=aiohttp.CookieJar(unsafe=True),
            )
            # Prime the cookie + get CSRF token
            await self._refresh_csrf()

    def _headers(self) -> dict:
        h = {
            "Cookie": f".ROBLOSECURITY={self.cookie}",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                          "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
            "Accept": "application/json, text/plain, */*",
            "Origin": "https://www.roblox.com",
            "Referer": "https://www.roblox.com/",
        }
        if self.csrf:
            h["X-CSRF-Token"] = self.csrf
        return h

    async def _refresh_csrf(self):
        await self._ensure_session()
        try:
            async with self.session.post(
                CSRF_URL,
                headers=self._headers(),
                proxy=self.proxy,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as r:
                token = r.headers.get("x-csrf-token")
                if token:
                    self.csrf = token
                if r.status == 401:
                    self.session_expired = True  # cookie dead
        except aiohttp.ClientError:
            pass

    async def send_one(self, target_id: int) -> str:
        await self._ensure_session()
        if self.session_expired:
            return "cookie_expired"
        try:
            async with self.session.post(
                FRIEND_URL.format(target=target_id),
                headers=self._headers(),
                proxy=self.proxy,
                timeout=aiohttp.ClientTimeout(total=15),
            ) as r:
                if r.status == 200:
                    self.sent += 1
                    return "ok"
                if r.status == 403:
                    new_tok = r.headers.get("x-csrf-token")
                    if new_tok:
                        self.csrf = new_tok
                        return "csrf_retry"
                    self.failed += 1
                    return "forbidden"
                if r.status == 401:
                    self.session_expired = True
                    return "cookie_expired"
                if r.status == 429:
                    return "rate_limited"
                self.failed += 1
                return f"http_{r.status}"
        except (aiohttp.ClientError, asyncio.TimeoutError):
            self.failed += 1
            return "network_error"

    async def run(self, stop_event: asyncio.Event):
        while not stop_event.is_set():
            try:
                target_id = self.queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            if self.session_expired:
                self.queue.put_nowait(target_id)  # hand back
                return
            result = await self.send_one(target_id)
            if result == "csrf_retry":
                # retry same target once with fresh token
                result = await self.send_one(target_id)
            if result == "rate_limited":
                # back off this cookie
                await asyncio.sleep(30)
                self.queue.put_nowait(target_id)
            elif result in ("network_error", "http_5", "http_500", "http_503"):
                self.queue.put_nowait(target_id)
                await asyncio.sleep(5)
            await asyncio.sleep(PER_COOKIE_DELAY)
            self.queue.task_done()

    async def close(self):
        if self.session and not self.session.closed:
            await self.session.close()


class RunState:
    def __init__(self):
        self.stop_event: asyncio.Event | None = None
        self.task: asyncio.Task | None = None
        self.workers: list[CookieWorker] = []
        self.started_at: float = 0
        self.remaining: int = 0


state = RunState()
intents = discord.Intents.default()
bot = commands.Bot(command_prefix="!", intents=intents)


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user}")
    if GUILD_ID:
        guild = discord.Object(id=GUILD_ID)
        bot.tree.copy_global_to(guild=guild)
        await bot.tree.sync(guild=guild)
    else:
        await bot.tree.sync()
    print("Slash commands synced.")


async def botting_loop(stop_event: asyncio.Event, cookie_list: list[str], proxy_list: list[str], targets: list[int]):
    queue: asyncio.Queue[int] = asyncio.Queue()
    for t in targets:
        queue.put_nowait(t)
    state.remaining = queue.qsize()
    state.started_at = time.time()

    # Pair cookies with proxies (round-robin so every cookie gets *a* proxy)
    proxy_cycle = itertools.cycle(proxy_list) if proxy_list else itertools.cycle([None])
    workers = [CookieWorker(c, next(proxy_cycle), queue) for c in cookie_list]
    state.workers = workers

    try:
        await asyncio.gather(*[w.run(stop_event) for w in workers], return_exceptions=True)
    finally:
        await asyncio.gather(*[w.close() for w in workers], return_exceptions=True)


@bot.tree.command(name="start", description="Start sending friend requests")
@app_commands.describe(cookies="Comma-separated cookies (omit to use cookies.txt)",
                       targets="Comma-separated target IDs (omit to use targets.txt)")
async def start_cmd(interaction: discord.Interaction, cookies: str | None = None, targets: str | None = None):
@bot.tree.command(name="start", description="Start sending friend requests")
@app_commands.describe(cookies="Comma-separated cookies (omit to use cookies.txt)",
                       targets="Comma-separated target IDs (omit to use targets.txt)")
async def start_cmd(interaction: discord.Interaction, cookies: str | None = None, targets: str | None = None):
    global state

    if state.task and not state.task.done():
        await interaction.response.send_message("⚠️ Already running. Use `/stop` first.", ephemeral=True)
        return

    cookie_list = [c.strip() for c in cookies.split(",")] if cookies else load_lines("cookies.txt")
    proxy_list = load_lines("proxies.txt")
    target_list = ([int(t.strip()) for t in targets.split(",") if t.strip().isdigit()]
                   if targets else TARGETS)

    if not cookie_list:
        await interaction.response.send_message("❌ No cookies found (cookies.txt empty and none given).", ephemeral=True)
        return
    if not target_list:
        await interaction.response.send_message("❌ No target IDs found (targets.txt empty and none given).", ephemeral=True)
        return

    stop_event = asyncio.Event()
    state = RunState()
    state.stop_event = stop_event
    state.task = asyncio.create_task(botting_loop(stop_event, cookie_list, proxy_list, target_list))

    await interaction.response.send_message(
        f"✅ Started.\n"
        f"• Cookies: **{len(cookie_list)}**\n"
        f"• Proxies: **{len(proxy_list) or 'none (direct)'}**\n"
        f"• Targets: **{len(target_list)}**\n"
        f"• Delay/cookie: **{PER_COOKIE_DELAY}s**\n"
        f"Watch progress with `/status`.",
        ephemeral=True,
    )


@bot.tree.command(name="stop", description="Stop the running botting task")
async def stop_cmd(interaction: discord.Interaction):
    if not state.task or state.task.done():
        await interaction.response.send_message("ℹ️ Nothing is running.", ephemeral=True)
        return
    state.stop_event.set()
    try:
        await asyncio.wait_for(state.task, timeout=20)
    except asyncio.TimeoutError:
        state.task.cancel()
    await interaction.response.send_message(summary_text(), ephemeral=True)


@bot.tree.command(name="status", description="Show current progress")
async def status_cmd(interaction: discord.Interaction):
    if not state.task or state.task.done():
        await interaction.response.send_message("ℹ️ Not running. " + summary_text(short=True), ephemeral=True)
        return
    elapsed = int(time.time() - state.started_at)
    await interaction.response.send_message(
        summary_text() + f"\nRuntime: **{elapsed}s**", ephemeral=True
    )


@bot.tree.command(name="reload", description="Reload cookies.txt, proxies.txt and targets.txt from disk")
async def reload_cmd(interaction: discord.Interaction):
    global COOKIES, PROXIES, TARGETS
    COOKIES = load_lines("cookies.txt")
    PROXIES = load_lines("proxies.txt")
    TARGETS = [int(x) for x in load_lines("targets.txt") if x.isdigit()]
    await interaction.response.send_message(
        f"🔄 Reloaded: {len(COOKIES)} cookies, {len(PROXIES)} proxies, {len(TARGETS)} targets.",
        ephemeral=True,
    )


def summary_text(short: bool = False) -> str:
    """Build a human summary from worker stats."""
    if not state.workers:
        return "No worker stats."
    sent = sum(w.sent for w in state.workers)
    failed = sum(w.failed for w in state.workers)
    expired = sum(1 for w in state.workers if w.session_expired)
    done = sum(1 for w in state.workers if w.queue.empty())
    lines = [
        f"📊 **Sent:** {sent}  |  **Failed:** {failed}  |  **Expired cookies:** {expired}",
        f"🧩 Workers finished: {done}/{len(state.workers)}  |  Queue remaining: {state.remaining}",
    ]
    if not short:
        for i, w in enumerate(state.workers[:10]):  # cap output
            status = "expired" if w.session_expired else "ok"
            lines.append(f"`#{i}` sent={w.sent} failed={w.failed} {status}")
        if len(state.workers) > 10:
            lines.append(f"…and {len(state.workers) - 10} more workers.")
    return "\n".join(lines)


# --- Optional: auto status ping every 30s into a channel ---
STATUS_CHANNEL_ID = int(os.getenv("STATUS_CHANNEL_ID", "0"))

async def status_reporter():
    await bot.wait_until_ready()
    while not bot.is_closed():
        await asyncio.sleep(30)
        if STATUS_CHANNEL_ID and state.task and not state.task.done():
            ch = bot.get_channel(STATUS_CHANNEL_ID)
            if ch:
                try:
                    await ch.send(summary_text())
                except discord.HTTPException:
                    pass


async def main():
    async with bot:
        bot.loop.create_task(status_reporter())
        await bot.start(BOT_TOKEN)


if __name__ == "__main__":
    asyncio.run(main())
