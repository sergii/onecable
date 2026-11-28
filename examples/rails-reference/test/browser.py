#!/usr/bin/env python3
"""Exercise the Action Cable JavaScript bundled with the pinned Rails gem."""
import json
import os
import pathlib
import time
from playwright.sync_api import sync_playwright

ORIGIN = "http://localhost:8082"
URL = "ws://localhost:8082/cable"
ASSET = pathlib.Path(os.environ["ACTION_CABLE_JS"])
EVENTS = pathlib.Path(os.environ["REFERENCE_EVENTS_PATH"])

def callbacks_since(baseline):
    return [json.loads(line) for line in EVENTS.read_text().splitlines()[baseline:]]

def page_for(browser, token):
    context = browser.new_context()
    context.add_cookies([{"name": "reference_token", "value": token, "url": ORIGIN}])
    page = context.new_page()
    page.goto(ORIGIN + "/healthz")
    page.add_script_tag(path=str(ASSET))
    page.evaluate("""url => {
      if (!window.ActionCable || typeof ActionCable.createConsumer !== "function")
        throw new Error("Official Action Cable bundle unavailable");
      window.events = [];
      window.consumer = ActionCable.createConsumer(url);
      window.subscriptions = {};
      window.subscribe = (key, owner) => {
        window.subscriptions[key] = consumer.subscriptions.create(
          { channel: "OrdersChannel", owner }, {
            connected() { events.push({ key, type: "connected" }); },
            rejected() { events.push({ key, type: "rejected" }); },
            received(message) { events.push({ key, type: "received", message }); },
            disconnected(details) {
              events.push({ key, type: "disconnected", reconnect: details.willAttemptReconnect });
            }
          }
        );
      };
    }""", URL)
    return context, page

def subscribe(page, key, owner):
    page.evaluate("([key, owner]) => subscribe(key, owner)", [key, owner])

def expect(page, key, kind):
    page.wait_for_function(
        "([key, kind]) => events.some(e => e.key === key && e.type === kind)",
        arg=[key, kind], timeout=15000
    )

def perform(page, key, order, owner):
    page.evaluate("([key, order]) => { if (!subscriptions[key].perform('read', {id: order})) throw new Error('send failed'); }", [key, order])
    page.wait_for_function(
        "([key, order, owner]) => events.some(e => e.key === key && e.type === 'received' && e.message.id === order && e.message.owner === owner)",
        arg=[key, order, owner], timeout=15000
    )

def main():
    assert ASSET.is_file(), "Rails gem JavaScript asset missing"
    baseline = len(EVENTS.read_text().splitlines()) if EVENTS.exists() else 0
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        invalid_context, invalid = page_for(browser, "invalid")
        subscribe(invalid, "invalid", "alice")
        expect(invalid, "invalid", "disconnected")
        assert invalid.evaluate("events.some(e => e.key === 'invalid' && e.type === 'disconnected' && e.reconnect === false)")
        assert not invalid.evaluate("events.some(e => e.type === 'connected')")
        invalid_context.close()

        alice_context, alice = page_for(browser, "fixture-alice")
        bob_context, bob = page_for(browser, "fixture-bob")
        subscribe(alice, "alice", "alice")
        subscribe(bob, "bob", "bob")
        expect(alice, "alice", "connected")
        expect(bob, "bob", "connected")
        subscribe(alice, "denied", "bob")
        expect(alice, "denied", "rejected")
        perform(alice, "alice", "browser-alice-1", "alice")
        perform(bob, "bob", "browser-bob-1", "bob")
        assert not alice.evaluate("events.some(e => e.type === 'received' && e.message.owner === 'bob')")
        assert not bob.evaluate("events.some(e => e.type === 'received' && e.message.owner === 'alice')")

        # Use the real subscription API for unsubscribe and re-subscribe.
        alice.evaluate("subscriptions.alice.unsubscribe()")
        subscribe(alice, "alice-again", "alice")
        expect(alice, "alice-again", "connected")
        perform(alice, "alice-again", "browser-alice-2", "alice")

        alice.evaluate("consumer.disconnect()")
        bob.evaluate("consumer.disconnect()")
        alice_context.close()
        bob_context.close()
        browser.close()

    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        records = callbacks_since(baseline)
        if all(any(e["action"] == "disconnect" and e["user"] == user for e in records) for user in ("alice", "bob")):
            break
        time.sleep(0.05)
    else:
        raise AssertionError("Rails disconnect callbacks did not complete")
    for user in ("alice", "bob"):
        for action in ("connect", "subscribe", "read", "disconnect"):
            assert any(e["action"] == action and e["user"] == user for e in records), (user, action)
    assert any(e["action"] == "unsubscribe" and e["user"] == "alice" for e in records)
    print("ACTION_CABLE_BROWSER_RESULT " + json.dumps({
        "status": "passed", "client": "official Rails gem ActionCable", "browser": "chromium",
        "invalid_connection": "rejected", "cross_user_subscription": "rejected",
        "authorized_users": 2, "direct_transmissions": 3, "disconnect_callbacks": 2
    }))

if __name__ == "__main__":
    main()
