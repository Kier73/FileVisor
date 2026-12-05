"""Real-browser PDF.js range-navigation smoke test for CI."""
from __future__ import annotations

import json
import threading
import time

from playwright.sync_api import sync_playwright

from filevisor import LocalPDFRangeServer, RemoteHTTPSource, ResourceBudget


PDF_URL = (
    "https://raw.githubusercontent.com/mozilla/pdf.js/"
    "256c7565e95eae51bb98d1c439cf8a020de2fa7b/test/pdfs/TAMReview.pdf"
)
HOST = "raw.githubusercontent.com"


def main():
    budget = ResourceBudget(
        max_bytes=1_048_576,
        max_total_bytes=32 * 1024 * 1024,
        max_requests=256,
        max_memory_bytes=2 * 1024 * 1024,
        timeout_seconds=15.0,
    )
    source = RemoteHTTPSource(PDF_URL, allowed_hosts={HOST}, budget=budget)
    server = LocalPDFRangeServer(source)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    browser_requests = []
    browser_responses = []
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            page = browser.new_page()
            resource_url = server.viewer_url + "document.pdf"

            page.on("console", lambda message: print("BROWSER CONSOLE:", message.type, message.text))
            page.on("pageerror", lambda error: print("BROWSER PAGE ERROR:", error))
            page.on("requestfailed", lambda request: print("BROWSER REQUEST FAILED:", request.url, request.failure))
            page.on("response", lambda response: print("BROWSER HTTP:", response.status, response.url))
            page.on("request", lambda request: browser_requests.append({
                "method": request.method,
                "range": request.headers.get("range"),
                "url": request.url,
            }) if request.url == resource_url else None)
            page.on("response", lambda response: browser_responses.append({
                "status": response.status,
                "url": response.url,
            }) if response.url == resource_url else None)

            navigation = page.goto(server.viewer_url, wait_until="domcontentloaded", timeout=60_000)
            print("VIEWER NAVIGATION STATUS:", navigation.status if navigation else None)
            print("VIEWER BODY:", page.locator("body").inner_text()[:500])
            try:
                page.wait_for_selector(
                    "#status[data-state='rendered'], #status[data-state='error']",
                    timeout=90_000,
                )
            except Exception:
                print("VIEWER DOM:", page.content()[:5000])
                print("DOCUMENT REQUESTS:", browser_requests)
                print("DOCUMENT RESPONSES:", browser_responses)
                print("REMOTE COUNTERS:", source.request_count, source.bytes_transferred)
                raise
            first_status = page.locator("#status").inner_text()
            if page.locator("#status").get_attribute("data-state") != "rendered":
                print("DOCUMENT REQUESTS:", browser_requests)
                print("DOCUMENT RESPONSES:", browser_responses)
                print("REMOTE COUNTERS:", source.request_count, source.bytes_transferred)
                raise RuntimeError("PDF.js viewer failed: " + first_status)
            total_pages = int(page.locator("#pages").inner_text().split("/")[-1])

            second_status = None
            if total_pages > 1:
                page.locator("#next").click()
                page.wait_for_selector(
                    "#status[data-page='2'][data-state='rendered'], #status[data-state='error']",
                    timeout=60_000,
                )
                if page.locator("#status").get_attribute("data-state") != "rendered":
                    raise RuntimeError("PDF.js page navigation failed: " + page.locator("#status").inner_text())
                second_status = page.locator("#status").inner_text()

            descriptor = source.describe()
            time.sleep(0.25)
            browser.close()

        get_requests = [item for item in browser_requests if item["method"] == "GET"]
        if not get_requests:
            raise AssertionError("PDF.js made no GET request for the document")
        if any(not item["range"] for item in get_requests):
            raise AssertionError("PDF.js attempted an unbounded GET instead of a Range request")
        if not all(item["status"] in (200, 206) for item in browser_responses):
            raise AssertionError(f"Unexpected local PDF response: {browser_responses}")
        if descriptor.size is None or source.bytes_transferred >= descriptor.size:
            raise AssertionError(
                "The browser did not render using less than the complete remote object"
            )

        print(json.dumps({
            "fixture": descriptor.locator,
            "source_size_bytes": descriptor.size,
            "remote_body_bytes": source.bytes_transferred,
            "remote_range_requests": source.range_read_count,
            "browser_document_gets": len(get_requests),
            "browser_range_headers": [item["range"] for item in get_requests],
            "browser_response_statuses": [item["status"] for item in browser_responses],
            "pages": total_pages,
            "first_page_status": first_status,
            "second_page_status": second_status,
            "page_navigation_verified": total_pages < 2 or second_status == "Page 2 rendered",
            "partial_observation": True,
            "bytes_saved": descriptor.size - source.bytes_transferred,
        }, sort_keys=True, indent=2))
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


if __name__ == "__main__":
    main()
