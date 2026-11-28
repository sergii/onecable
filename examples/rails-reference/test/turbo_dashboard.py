#!/usr/bin/env python3
"""Drive real Turbo stream-source elements and verify actual DOM updates."""
import json
import os
from pathlib import Path
from playwright.sync_api import sync_playwright, expect

BASE = "http://localhost:3000"
ARTIFACTS = Path(os.environ.get("REFERENCE_ARTIFACTS", "examples/rails-reference/tmp"))
ARTIFACTS.mkdir(parents=True, exist_ok=True)

def open_user(browser, owner):
    context = browser.new_context()
    page = context.new_page()
    page.goto(f"{BASE}/fixture-login/{owner}")
    expect(page.locator("#owner")).to_have_text(owner)
    expect(page.locator("turbo-cable-stream-source")).to_have_attribute("connected", "", timeout=20000)
    return context, page

def post(page, operation, label):
    # Same origin, same browser cookies, Rails CSRF token, normal controller.
    response = page.evaluate("""async ([operation, label]) => {
      const csrf = document.querySelector('meta[name=csrf-token]').content;
      const response = await fetch('/dashboard/broadcast', {
        method: 'POST',
        headers: {'X-CSRF-Token': csrf, 'Content-Type': 'application/x-www-form-urlencoded'},
        body: new URLSearchParams({operation, label})
      });
      return response.status;
    }""", [operation, label])
    assert response == 204, (operation, response)

def main():
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        alice_context, alice = open_user(browser, "alice")
        alice_second = alice_context.new_page()
        alice_second.goto(BASE + "/dashboard")
        expect(alice_second.locator("turbo-cable-stream-source")).to_have_attribute("connected", "", timeout=20000)
        bob_context, bob = open_user(browser, "bob")
        try:
            post(alice, "append", "Alice appended")
            for page in (alice, alice_second):
                expect(page.locator("#orders > li").last).to_have_text("Alice appended")
            expect(bob.locator("#live-order")).to_have_count(0)
            post(alice, "replace", "Alice replaced")
            for page in (alice, alice_second):
                expect(page.locator("#live-order")).to_have_text("Alice replaced")
            post(alice, "update", "Alice updated")
            for page in (alice, alice_second):
                expect(page.locator("#live-order")).to_have_text("Alice updated")
            post(alice, "before", "Before")
            post(alice, "after", "After")
            for page in (alice, alice_second):
                expect(page.locator("#orders > li")).to_have_text(["Initial order for alice", "Before", "Alice updated", "After"])
            alice.screenshot(path=str(ARTIFACTS / "turbo-dashboard-alice.png"))
            post(alice, "remove", "")
            for page in (alice, alice_second):
                expect(page.locator("#live-order")).to_have_count(0)
            post(alice, "prepend", "Alice prepended")
            for page in (alice, alice_second):
                expect(page.locator("#orders > li").first).to_have_text("Alice prepended")
            post(bob, "append", "Bob appended")
            expect(bob.locator("#live-order")).to_have_text("Bob appended")
            expect(alice.locator("#live-order")).to_have_text("Alice prepended")
            expect(alice_second.locator("#live-order")).to_have_text("Alice prepended")
            bob.screenshot(path=str(ARTIFACTS / "turbo-dashboard-bob.png"))
            # Refresh has no persistent state in this fixture. Assert a real GET
            # and a newly rendered initial list, rather than simulating refresh.
            with alice.expect_request(lambda request: request.method == "GET" and request.url == BASE + "/dashboard", timeout=15000):
                post(alice, "refresh", "")
            expect(alice.locator("#orders > li")).to_have_text(["Initial order for alice"])
            expect(alice.locator("turbo-cable-stream-source")).to_have_attribute("connected", "", timeout=20000)
            expect(bob.locator("#live-order")).to_have_text("Bob appended")
            print("TURBO_DASHBOARD_RESULT " + json.dumps({
                "status": "passed", "browser": "chromium", "users": 2,
                "alice_tabs": 2, "actions": ["append", "replace", "update", "before", "after", "remove", "prepend", "refresh"]
            }))
        finally:
            alice_context.close()
            bob_context.close()
            browser.close()

if __name__ == "__main__":
    main()
