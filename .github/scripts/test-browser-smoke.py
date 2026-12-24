"""Exercise a fresh local PH-DL deployment through its public frontend."""

import asyncio
import json
import os
import time
from urllib.parse import urlsplit

from playwright.async_api import async_playwright


async def main():
    base = f"http://127.0.0.1:{int(os.getenv('PHDL_PORT', '8080'))}"
    ttl = int(os.getenv("PHDL_SESSION_TTL_HOURS", "168")) * 3600
    snapshot = asyncio.get_running_loop().create_future()

    def on_frame(payload):
        frame = json.loads(payload)
        if frame.get("type") == "snapshot" and not snapshot.done():
            snapshot.set_result(frame["data"])

    def on_socket(socket):
        if urlsplit(socket.url).path == "/api/ws":
            socket.on("framereceived", on_frame)

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(channel=os.getenv("PHDL_BROWSER_CHANNEL"))
        try:
            page = await browser.new_page()
            page.on("websocket", on_socket)
            await page.goto(base + "/jobs")
            await page.get_by_role("heading", name="登录 PH-DL").wait_for()
            await page.locator('input[type="password"]').fill(os.environ["PHDL_ADMIN_PASSWORD"])
            async with page.expect_response(
                lambda r: urlsplit(r.url).path == "/api/jobs" and r.request.method == "GET"
            ) as response:
                await page.locator('button[type="submit"]').click()
            jobs = await response.value
            assert jobs.ok and isinstance((await jobs.json())["items"], list)
            await page.locator("h1", has_text="任务队列").wait_for()
            first = await asyncio.wait_for(snapshot, timeout=15)
            assert isinstance(first["live_progress"], dict) and isinstance(first["logs"], list)
            cookies = await page.context.cookies(base)
            session = next(cookie for cookie in cookies if cookie["name"] == "phdl_session")
            assert abs(session["expires"] - time.time() - ttl) < 90, "unexpected session lifetime"
            print("PASS: login, session lifetime, jobs page, jobs API and WebSocket snapshot")
        finally:
            await browser.close()


if __name__ == "__main__":
    asyncio.run(main())
