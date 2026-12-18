import asyncio
import logging
import os
import sys
import time

from aiohttp import ClientSession, web

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("ruongxu")
PORT = int(os.getenv("PORT", "7860"))


async def handle_root(request):
    return web.Response(text="ok")


async def handle_health(request):
    return web.Response(text="ok")


async def ping_loop():
    url = (os.getenv("RENDER_EXTERNAL_URL") or os.getenv("SELF_URL") or "").strip()
    if not url:
        host = (os.getenv("SPACE_HOST") or "").strip()
        if host:
            url = f"https://{host}"
    if not url:
        return
    if not url.startswith("http"):
        url = "https://" + url
    url = url.rstrip("/") + "/"
    async with ClientSession() as session:
        while True:
            await asyncio.sleep(600)
            try:
                async with session.get(url, timeout=20) as resp:
                    await resp.text()
            except Exception:
                pass


async def run_bot():
    delay = 3
    proc = None
    try:
        while True:
            started = time.time()
            proc = await asyncio.create_subprocess_exec(sys.executable, "-u", "bot.py")
            rc = await proc.wait()
            runtime = time.time() - started
            if runtime > 60:
                delay = 3
            log.warning("bot exited rc=%s after %.0fs, restart in %ss", rc, runtime, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)
    finally:
        if proc is not None and proc.returncode is None:
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), timeout=5)
            except Exception:
                proc.kill()


async def main():
    server_app = web.Application()
    server_app.router.add_get("/", handle_root)
    server_app.router.add_get("/health", handle_health)
    runner = web.AppRunner(server_app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    log.info("web listening on %s", PORT)
    tasks = [asyncio.create_task(run_bot()), asyncio.create_task(ping_loop())]
    try:
        await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
