// Coordinate source-IP shards and one real Ruby publisher on a single Linux host.
import assert from "node:assert/strict";
import { fork, spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { randomUUID } from "node:crypto";
import { setTimeout as sleep } from "node:timers/promises";
const [url,countArg,roundsArg,holdArg,affinity,sizeArg]=process.argv.slice(2);
const count=Number(countArg),rounds=Number(roundsArg),hold=Number(holdArg),size=Number(sizeArg);
assert.ok(process.platform==="linux"&&Number.isInteger(count)&&count>0&&count<=100000&&Number.isInteger(size)&&size>0&&size<=10000&&rounds>0&&rounds<=20);
const shards=Math.ceil(count/size);
assert.ok(shards<=100);
const clock=()=>Number(process.hrtime.bigint())/1e6;
const run=randomUUID(), workers=[], inbox=new Map(), acks=new Set(), controls=new Set();
let publisher, metrics, ready=false, failure=null, stopping=false;
const input=createInterface({input:process.stdin});
input.on("line",line=>controls.add(line));
const key=(shard,kind,seq="")=>[shard,kind,seq].join(":");
async function waitFor(predicate,label,timeout=60000){
  const deadline=clock()+timeout;
  while(true){
    if(failure)throw failure;
    if(predicate())return;
    if(clock()>=deadline)throw Error("Timeout: "+label);
    await sleep(5);
  }
}
async function receive(shard,kind,seq="",timeout=60000){
  const k=key(shard,kind,seq);
  await waitFor(()=>inbox.has(k),k,timeout);
  const msg=inbox.get(k);inbox.delete(k);return msg;
}
function startShard(i){
  const n=Math.min(size,count-i*size);
  const w=fork(new URL("./rails-shard-worker.mjs",import.meta.url),[url,String(i),String(n),run,String(rounds)],{serialization:"advanced",stdio:["ignore","ignore","inherit","ipc"]});
  workers.push(w);
  w.on("message",msg=>{
    if(msg.kind==="failure"){failure=Error("Shard "+i+": "+msg.error);return;}
    const k=key(i,msg.kind,msg.seq??"");
    if(msg.shard!==i||inbox.has(k)){failure=Error("Duplicate or invalid shard response "+k);return;}
    inbox.set(k,msg);
  });
  w.on("error",e=>{if(!stopping)failure=e;});
  w.on("exit",(code,signal)=>{if(!stopping)failure=Error("Shard "+i+" exited "+code+"/"+signal);});
}
function command(i,msg){workers[i].send(msg,error=>{if(error&&!stopping)failure=error;});}
async function all(kind,seq="",timeout=60000){return Promise.all(workers.map((_,i)=>receive(i,kind,seq,timeout)));}
async function arm(seq){
  workers.forEach((_,i)=>command(i,{kind:"arm",seq}));
  await all("armed",seq);
}
async function broadcast(seq){
  await arm(seq);
  const sent=clock();
  publisher.stdin.write(JSON.stringify({seq,stream:seq===-2?"orders:bob":"orders:alice",payload:{run,seq,text:"x".repeat(256),sent_at_ms:sent}})+"\n");
  const reports=await all("delivered",seq,120000);
  await waitFor(()=>acks.has(seq),"publisher ack "+seq);
  const received=reports.reduce((n,r)=>n+r.receipts,0);
  assert.equal(received,seq===-2?shards:count);
  return clock()-sent;
}
async function publisherMetrics(){
  metrics=undefined;publisher.stdin.write('{"command":"metrics"}\n');
  await waitFor(()=>metrics!==undefined,"publisher metrics");return metrics;
}
function percentiles(arrays){
  const n=arrays.reduce((sum,a)=>sum+a.length,0), values=new Float64Array(n);
  let offset=0;
  for(const a of arrays){values.set(a,offset);offset+=a.length;}
  values.sort();
  return [.5,.95,.99].map(q=>values[Math.ceil(n*q)-1]);
}
try{
  publisher=spawn("taskset",["-c",affinity,"bundle","exec","ruby","bin/benchmark-publisher.rb"],{cwd:"examples/rails-reference",env:process.env,stdio:["pipe","pipe","inherit"]});
  publisher.on("error",e=>{failure=e;});
  publisher.on("exit",code=>{if(!stopping)failure=Error("publisher exited "+code);});
  createInterface({input:publisher.stdout}).on("line",line=>{
    if(line.startsWith("PUBLISH_READY ")){
      const pid=Number(line.slice(14));assert.ok(Number.isSafeInteger(pid)&&pid>0);
      console.log("RAILS_BENCH_PUBLISHER_PID "+pid);ready=true;
    }else if(line.startsWith("PUBLISH_ACK "))acks.add(Number(line.slice(12)));
    else if(line.startsWith("PUBLISH_METRICS "))metrics=JSON.parse(line.slice(16));
  });
  await waitFor(()=>ready,"publisher boot");
  for(let i=0;i<shards;i++)startShard(i);
  await all("ready");
  const started=clock();
  // Keep eight concurrent admission requests across the entire server, not eight per shard.
  for(let i=0;i<shards;i++){
    command(i,{kind:"connect"});
    const r=await receive(i,"connected","",180000);
    assert.equal(r.subscribers,Math.min(size,count-i*size));assert.equal(r.connections,r.subscribers+1);
    assert.equal(r.source,"127.0.0."+(i+2));
    console.log("RAILS_BENCH_PROGRESS connected shard "+i+" source "+r.source+" sockets "+r.connections);
  }
  const connectMs=clock()-started, actionStart=clock();
  for(let i=0;i<shards;i++){
    command(i,{kind:"actions"});
    const r=await receive(i,"acted","",180000);
    assert.equal(r.actions,Math.min(size,count-i*size)+1);
  }
  const actionMs=clock()-actionStart;
  await broadcast(-1);
  const before=await publisherMetrics();
  console.log("RAILS_BENCH_HOLD_BEGIN");await sleep(hold*1000);
  console.log("RAILS_BENCH_PUBLISH_BEGIN");
  await waitFor(()=>controls.has("PUBLISH_BEGIN_ACK"),"measurement start");
  const start=clock();let deliveryMs=0;
  for(let seq=0;seq<rounds;seq++)deliveryMs+=await broadcast(seq);
  const publishMs=clock()-start;
  console.log("RAILS_BENCH_PUBLISH_END");
  await waitFor(()=>controls.has("PUBLISH_END_ACK"),"measurement end");
  const after=await publisherMetrics();
  // A distinct Bob-only broadcast and bounded drain strengthen isolation checks.
  await broadcast(-2);await sleep(500);
  workers.forEach((_,i)=>command(i,{kind:"finish"}));
  const reports=await all("finished","",120000);
  const total=key=>reports.reduce((n,r)=>n+r[key],0);
  assert.equal(total("connections"),count+shards);assert.equal(total("deliveries"),count*rounds);
  assert.equal(total("invalid")+total("duplicates")+total("closed"),0);
  const [p50,p95,p99]=percentiles(reports.map(r=>r.latencies));
  const [a50,,a99]=percentiles(reports.map(r=>r.actions));
  console.log("RAILS_BENCH_RESULT "+JSON.stringify({harness:"sharded-v1",count,connections:count+shards,shards,shard_size:size,rounds,deliveries:total("deliveries"),
    connect_ms:connectMs,action_ms:actionMs,action_p50_ms:a50,action_p99_ms:a99,publish_ms:publishMs,delivery_barrier_ms:deliveryMs,p50_ms:p50,p95_ms:p95,p99_ms:p99,
    observed_deliveries_per_second:count*rounds/(publishMs/1000),publisher_rss_kib:after.rss_kib,publisher_cpu_seconds:after.cpu_seconds-before.cpu_seconds,invalid:total("invalid"),duplicates:total("duplicates"),closed:total("closed")}));
}catch(e){console.error(e);process.exitCode=1;}
finally{
  stopping=true;
  for(const w of workers)if(w.connected)w.send({kind:"stop"},()=>{});
  input.close();publisher?.stdin.end();
  await sleep(500);for(const w of workers)if(w.exitCode===null)w.kill();publisher?.kill();
}
process.exit(process.exitCode??0);
