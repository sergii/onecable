// One process owns one cohort and binds an independent Linux loopback source IP.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { setTimeout as sleep } from "node:timers/promises";
const require = createRequire(import.meta.url);
const WebSocket = require(process.env.RAILS_BENCH_WS_MODULE);
const [url, shardArg, countArg, run, roundsArg] = process.argv.slice(2);
const shard = Number(shardArg), count = Number(countArg), rounds = Number(roundsArg);
const source = "127.0.0." + (shard + 2);
const BATCH = 8;
const clients = [], actions = new Float64Array(count+1), latencies = new Float64Array(count*rounds);
let confirmed=0, acted=0, receipts=0, invalid=0, duplicates=0, closed=0, expected=null, stopping=false;
let pending=Promise.resolve();
const clock=()=>Number(process.hrtime.bigint())/1e6;
const send=(kind, data={})=>process.send({kind,shard,...data});
function fail(error) {
  if(stopping)return;
  stopping=true;
  send("failure",{error:String(error?.stack??error),confirmed,acted,invalid,duplicates,closed});
  for(const c of clients)c.ws.terminate();
  process.exitCode=1;
  process.disconnect();
}
async function waitFor(predicate,label,timeout=60000) {
  const end=clock()+timeout;
  while(!predicate()){
    if(invalid||duplicates||closed||stopping)throw Error("Invalid client state during "+label);
    if(clock()>=end)throw Error("Timeout: "+label);
    await sleep(5);
  }
  assert.equal(invalid+duplicates+closed,0,label);
}
function connect(i) {
  const owner=i===count?"bob":"alice";
  const id=JSON.stringify({channel:"OrdersChannel",owner});
  const ws=new WebSocket(url,"actioncable-v1-json",{localAddress:source,headers:{Origin:"http://localhost",Cookie:"reference_token=fixture-"+owner},perMessageDeflate:false,handshakeTimeout:30000});
  const c={ws,id,owner,confirmed:false,acted:false,actionStart:0,lastSeq:null};
  clients.push(c);
  ws.on("upgrade",response=>{
    if(response.socket.localAddress!==source){invalid++;fail(Error("Source IP mismatch"));}
  });
  ws.on("message",data=>{
    if(stopping)return;
    try{
      const f=JSON.parse(data.toString());
      if(f.type==="welcome")ws.send(JSON.stringify({command:"subscribe",identifier:id}));
      else if(f.type==="confirm_subscription"&&f.identifier===id){
        if(c.confirmed)throw Error("Duplicate confirmation");
        c.confirmed=true;confirmed++;
      }else if(f.type==="reject_subscription"||f.type==="disconnect")throw Error("Rejected frame "+f.type+" "+f.reason);
      else if(f.message?.action==="read"){
        if(c.acted||f.identifier!==id||f.message.owner!==owner||f.message.id!==run+":"+shard+":"+i)throw Error("Wrong action response");
        c.acted=true;actions[acted++]=clock()-c.actionStart;
      }else if(f.message?.run===run){
        const seq=f.message.seq;
        if(!expected||seq!==expected.seq||owner!==expected.owner||f.identifier!==id||f.message.text!=="x".repeat(256))throw Error("Unexpected or cross-user broadcast");
        if(c.lastSeq===seq){duplicates++;throw Error("Duplicate broadcast");}
        c.lastSeq=seq;
        const elapsed=clock()-f.message.sent_at_ms;
        if(!Number.isFinite(elapsed)||elapsed<0)throw Error("Invalid monotonic latency");
        if(seq>=0)latencies[seq*count+receipts]=elapsed;
        receipts++;
        if(receipts===expected.count)send("delivered",{seq,receipts});
        else if(receipts>expected.count)throw Error("Receipt overflow");
      }
    }catch(e){invalid++;fail(e);}
  });
  ws.on("error",e=>{if(!stopping){invalid++;fail(e);}});
  ws.on("close",()=>{if(!stopping){closed++;fail(Error("Unexpected socket close"));}});
}
async function handle(msg){
  switch(msg.kind){
    case "connect":
      connect(0);await waitFor(()=>confirmed===1,"preflight");
      for(let i=1;i<=count;i+=BATCH){
        const end=Math.min(i+BATCH,count+1);
        for(let j=i;j<end;j++)connect(j);
        await waitFor(()=>confirmed===end,"connect "+i);
      }
      send("connected",{connections:confirmed,subscribers:count,source});break;
    case "actions":
      assert.equal(confirmed,count+1);
      for(let i=0;i<clients.length;i+=BATCH){
        const end=Math.min(i+BATCH,clients.length);
        for(let j=i;j<end;j++){
          const c=clients[j];c.actionStart=clock();
          c.ws.send(JSON.stringify({command:"message",identifier:c.id,data:JSON.stringify({action:"read",id:run+":"+shard+":"+j})}));
        }
        await waitFor(()=>acted===end,"action "+i);
      }
      send("acted",{actions:acted});break;
    case "arm":
      if(expected)assert.equal(receipts,expected.count,"Incomplete previous broadcast");
      assert.ok(Number.isInteger(msg.seq)&&msg.seq>=-2&&msg.seq<rounds);
      expected={seq:msg.seq,owner:msg.seq===-2?"bob":"alice",count:msg.seq===-2?1:count};receipts=0;
      send("armed",{seq:msg.seq});break;
    case "finish":
      assert.equal(expected.seq,-2);assert.equal(receipts,1);
      assert.equal(confirmed,count+1);assert.equal(acted,count+1);assert.equal(invalid+duplicates+closed,0);
      send("finished",{connections:confirmed,deliveries:latencies.length,actions,latencies,invalid,duplicates,closed});break;
    case "stop":
      stopping=true;
      for(const c of clients)c.ws.terminate();
      process.disconnect();break;
    default:throw Error("Unknown control message");
  }
}
process.on("message",msg=>{pending=pending.then(()=>handle(msg)).catch(fail);});
process.on("disconnect",()=>{stopping=true;for(const c of clients)c.ws.terminate();});
send("ready");
