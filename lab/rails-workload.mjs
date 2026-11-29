// Browser-free workload shared by all three real Rails configurations.
import fs from "node:fs";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";
const [url, countArg, roundsArg, holdArg, affinity] = process.argv.slice(2);
const count = Number(countArg), rounds = Number(roundsArg), hold = Number(holdArg);
const BATCH = 8;
const clients = [], sentAt = new Map(), latencies = [], actions = [];
const run = String(Date.now());
let publisher, publisherError, ready = false, metrics;
const acks = new Set();
const controls = new Set();
const controlInput = createInterface({input:process.stdin});
controlInput.on("line", line => controls.add(line));
let invalid = 0, duplicates = 0, closed = 0;
async function waitFor(predicate, label, timeout = 60000) {
  const end = performance.now() + timeout;
  while (!predicate()) {
    if (publisherError) throw publisherError;
    if (invalid || duplicates || closed) throw Error(`Invalid=${invalid} duplicate=${duplicates} closed=${closed} during ${label}`);
    if (performance.now() >= end) throw Error("Timeout: " + label);
    await sleep(5);
  }
}
const percentile = (values, q) => {
  const sorted = [...values].sort((a,b)=>a-b);
  return sorted[Math.min(sorted.length-1, Math.ceil(sorted.length*q)-1)] ?? null;
};
function connect(i) {
  const owner = i === count ? "bob" : "alice";
  const id = JSON.stringify({channel:"OrdersChannel",owner});
  const ws = new WebSocket(url,{protocols:["actioncable-v1-json"],headers:{Origin:"http://localhost",Cookie:"reference_token=fixture-"+owner}});
  const c = {ws,id,owner,confirmed:false,acted:false,seen:new Set(),actionStart:0};
  clients.push(c);
  ws.addEventListener("message", e => {
    try {
      const f = JSON.parse(e.data);
      if (f.type === "welcome") ws.send(JSON.stringify({command:"subscribe",identifier:id}));
      else if (f.type === "confirm_subscription" && f.identifier === id) c.confirmed=true;
      else if (f.type === "reject_subscription" || f.type === "disconnect") { console.error("Rejected frame",f.type,f.reason); invalid++; }
      else if (f.message?.action === "read") {
        if (c.acted || f.identifier !== id || f.message.owner !== owner || f.message.id !== run+":"+i) { invalid++; return; }
        c.acted=true; actions.push(performance.now()-c.actionStart);
      } else if (f.message?.run === run) {
        const seq = f.message.seq;
        if (owner !== "alice" || f.identifier !== id || !sentAt.has(seq)) { invalid++; return; }
        if (c.seen.has(seq)) { duplicates++; return; }
        c.seen.add(seq);
        if (seq >= 0) latencies.push(performance.now()-sentAt.get(seq));
      }
    } catch (e) { console.error(e.message); invalid++; }
  });
  ws.addEventListener("error",event=>{console.error("WebSocket error",event.message??"unknown");invalid++;});
  ws.addEventListener("close",event=>{if(!c.confirmed)console.error("Socket closed before confirmation",event.code,event.reason);closed++;});
}
function perform(c,i) {
  c.actionStart=performance.now();
  c.ws.send(JSON.stringify({command:"message",identifier:c.id,data:JSON.stringify({action:"read",id:run+":"+i})}));
}
async function publish(seq) {
  sentAt.set(seq,performance.now());
  publisher.stdin.write(JSON.stringify({seq,stream:"orders:alice",payload:{run,seq,text:"x".repeat(256)}})+"\n");
  await waitFor(()=>acks.has(seq)&&clients.slice(0,count).every(c=>c.seen.has(seq)),"publish "+seq,30000);
}
async function publisherMetrics() {
  metrics = undefined;
  publisher.stdin.write('{"command":"metrics"}\n');
  await waitFor(()=>metrics!==undefined,"publisher metrics");
  return metrics;
}
try {
  const args=["bundle","exec","ruby","bin/benchmark-publisher.rb"];
  publisher=spawn("taskset",["-c",affinity,...args],{cwd:"examples/rails-reference",env:process.env,stdio:["pipe","pipe","inherit"]});
  publisher.on("error",error=>{publisherError=error;});
  publisher.on("exit",code=>{publisherError=Error("publisher exited "+code);});
  createInterface({input:publisher.stdout}).on("line",line=>{
    if(line.startsWith("PUBLISH_READY ")) {
      const pid = Number(line.slice(14));
      assert.ok(Number.isSafeInteger(pid) && pid > 0);
      console.log("RAILS_BENCH_PUBLISHER_PID "+pid);
      ready=true;
    }
    else if(line.startsWith("PUBLISH_ACK ")) acks.add(Number(line.slice(12)));
    else if(line.startsWith("PUBLISH_METRICS ")) metrics=JSON.parse(line.slice(16));
  });
  await waitFor(()=>ready,"publisher boot");
  const started=performance.now();
  // Measure an initial single connection before admitting concurrent batches.
  connect(0);
  await waitFor(()=>clients[0].confirmed,"single connection preflight");
  for(let i=1;i<=count;i+=BATCH){
    for(let j=i;j<=count&&j<i+BATCH;j++) connect(j);
    await waitFor(()=>clients.every(c=>c.confirmed),"connect batch "+i);
    if(count>=10000 && (i-1)%1000===0) console.log("RAILS_BENCH_PROGRESS connect "+clients.length);
  }
  const connectMs=performance.now()-started;
  const actionStart=performance.now();
  for(let i=0;i<clients.length;i+=BATCH){
    for(let j=i;j<clients.length&&j<i+BATCH;j++) perform(clients[j],j);
    await waitFor(()=>clients.slice(0,Math.min(i+BATCH,clients.length)).every(c=>c.acted),"action batch "+i);
    if(count>=10000 && i%1000===0) console.log("RAILS_BENCH_PROGRESS action "+Math.min(i+BATCH,clients.length));
  }
  const actionMs=performance.now()-actionStart;
  await publish(-1);
  const publisherBefore=await publisherMetrics();
  console.log("RAILS_BENCH_HOLD_BEGIN");
  await sleep(hold*1000);
  console.log("RAILS_BENCH_PUBLISH_BEGIN");
  await waitFor(()=>controls.has("PUBLISH_BEGIN_ACK"),"measurement start barrier");
  const publishStart=performance.now();
  for(let seq=0;seq<rounds;seq++) await publish(seq);
  const publishMs=performance.now()-publishStart;
  console.log("RAILS_BENCH_PUBLISH_END");
  await waitFor(()=>controls.has("PUBLISH_END_ACK"),"measurement end barrier");
  const publisherAfter=await publisherMetrics();
  assert.equal(latencies.length,count*rounds);
  assert.equal(clients[count].seen.size,0);
  assert.equal(invalid+duplicates+closed,0);
  console.log("RAILS_BENCH_RESULT "+JSON.stringify({count,connections:count+1,rounds,deliveries:latencies.length,
    connect_ms:connectMs,action_ms:actionMs,action_p50_ms:percentile(actions,.5),action_p99_ms:percentile(actions,.99),
    publish_ms:publishMs,p50_ms:percentile(latencies,.5),p95_ms:percentile(latencies,.95),p99_ms:percentile(latencies,.99),
    observed_deliveries_per_second:latencies.length/(publishMs/1000),publisher_rss_kib:publisherAfter.rss_kib,
    publisher_cpu_seconds:publisherAfter.cpu_seconds-publisherBefore.cpu_seconds,invalid,duplicates,closed}));
} catch(error) { console.error(error);process.exitCode=1; }
finally {
  for(const c of clients)c.ws.close();
  controlInput.close();
  publisher?.stdin.end();
  await sleep(300);
  publisher?.kill();
}
process.exit(process.exitCode??0);
