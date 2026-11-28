// Real Action Cable client from the pinned Rails gem, without a browser or npm packages.
import assert from "node:assert/strict";
import fs from "node:fs";
import vm from "node:vm";
import { setTimeout as delay } from "node:timers/promises";

const source = fs.readFileSync(process.env.ACTION_CABLE_JS, "utf8");
const url = process.env.ONECABLE_CLIENT_URL ?? "ws://127.0.0.1:8082/cable";
const eventPath = process.env.REFERENCE_EVENTS_PATH;
const clients = [];
const readEvents = () => {
  try { return fs.readFileSync(eventPath, "utf8").trim().split("\n").filter(Boolean).map(JSON.parse); }
  catch (error) { if (error.code === "ENOENT") return []; throw error; }
};
const baseline = readEvents().length;
async function waitFor(predicate, label, timeout = 12000) {
  const deadline = performance.now() + timeout;
  while (!predicate()) {
    if (performance.now() >= deadline) throw new Error("Timeout: " + label);
    await delay(20);
  }
}
function createClient(token) {
  // Each consumer has independent adapter state and cookie credentials.
  class FixtureSocket extends WebSocket {
    constructor(address, protocols) {
      super(address, { protocols, headers: {
        Origin: "http://localhost:8082",
        Cookie: "reference_token=" + token
      } });
    }
  }
  const lifecycle = new EventTarget();
  const context = vm.createContext({
    console, WebSocket: FixtureSocket, setTimeout, clearTimeout,
    setInterval, clearInterval,
    addEventListener: lifecycle.addEventListener.bind(lifecycle),
    removeEventListener: lifecycle.removeEventListener.bind(lifecycle),
    document: { visibilityState: "visible" }
  });
  vm.runInContext(source, context, { filename: "official-action-cable.js" });
  assert.equal(typeof context.ActionCable?.createConsumer, "function");
  const consumer = context.ActionCable.createConsumer(url);
  const events = [];
  const client = { consumer, events, subscriptions: new Map() };
  clients.push(client);
  return client;
}
function subscribe(client, key, owner) {
  const subscription = client.consumer.subscriptions.create({ channel: "OrdersChannel", owner }, {
    connected() { client.events.push({ key, type: "connected" }); },
    rejected() { client.events.push({ key, type: "rejected" }); },
    received(message) { client.events.push({ key, type: "received", message }); },
    disconnected(details) { client.events.push({ key, type: "disconnected", reconnect: details.willAttemptReconnect }); }
  });
  client.subscriptions.set(key, subscription);
  return subscription;
}
function observed(client, key, type) {
  return client.events.some(e => e.key === key && e.type === type);
}
async function perform(client, key, order, owner) {
  assert.equal(client.subscriptions.get(key).perform("read", { id: order }), true);
  await waitFor(() => client.events.some(e => e.key === key && e.type === "received" &&
    e.message.id === order && e.message.owner === owner), "direct transmission " + order);
}
try {
  const invalid = createClient("invalid");
  subscribe(invalid, "invalid", "alice");
  await waitFor(() => observed(invalid, "invalid", "disconnected"), "invalid connection rejection");
  assert.ok(invalid.events.some(e => e.key === "invalid" && e.type === "disconnected" && e.reconnect === false));
  assert.ok(!observed(invalid, "invalid", "connected"));

  const alice = createClient("fixture-alice");
  const bob = createClient("fixture-bob");
  subscribe(alice, "alice", "alice");
  subscribe(bob, "bob", "bob");
  await waitFor(() => observed(alice, "alice", "connected") && observed(bob, "bob", "connected"), "authorized subscriptions");
  subscribe(alice, "denied", "bob");
  await waitFor(() => observed(alice, "denied", "rejected"), "cross-user rejection");
  await perform(alice, "alice", "node-alice-1", "alice");
  await perform(bob, "bob", "node-bob-1", "bob");
  alice.subscriptions.get("alice").unsubscribe();
  subscribe(alice, "alice-again", "alice");
  await waitFor(() => observed(alice, "alice-again", "connected"), "re-subscription");
  await perform(alice, "alice-again", "node-alice-2", "alice");
  assert.ok(!alice.events.some(e => e.type === "received" && e.message.owner === "bob"));
  assert.ok(!bob.events.some(e => e.type === "received" && e.message.owner === "alice"));
  alice.consumer.disconnect();
  bob.consumer.disconnect();
  await waitFor(() => ["alice", "bob"].every(user => readEvents().slice(baseline).some(e =>
    e.action === "disconnect" && e.user === user)), "Rails disconnect callbacks");
  const events = readEvents().slice(baseline);
  for (const user of ["alice", "bob"]) {
    for (const action of ["connect", "subscribe", "read", "disconnect"]) {
      assert.ok(events.some(e => e.action === action && e.user === user), user + ": " + action);
    }
  }
  assert.ok(events.some(e => e.action === "unsubscribe" && e.user === "alice"));
  console.log("ACTION_CABLE_NODE_RESULT " + JSON.stringify({
    status: "passed", client: "official Rails gem ActionCable", runtime: process.version,
    authorized_users: 2, direct_transmissions: 3, invalid_connection: "rejected", cross_user_subscription: "rejected"
  }));
} catch (error) {
  console.error(error);
  process.exitCode = 1;
} finally {
  // Ensure a failed test cannot retain reconnect or subscription timers indefinitely.
  for (const client of clients) {
    for (const subscription of [...client.consumer.subscriptions.subscriptions]) subscription.unsubscribe();
    client.consumer.disconnect();
  }
}
process.exit(process.exitCode ?? 0);
