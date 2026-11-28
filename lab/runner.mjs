// Shared by the browser and Node CLI. One workload for both engines.
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const deadline = 10000;
function assert(condition, message) { if (!condition) throw new Error(message); }
function waitFor(predicate, label, ms=deadline) {
  return new Promise((resolve,reject)=>{
    const start=performance.now();
    function poll(){
      if(predicate()) return resolve();
      if(performance.now()-start>=ms) return reject(new Error("Timeout: "+label));
      setTimeout(poll,10);
    }
    poll();
  });
}
function client(url, room) {
  const id=JSON.stringify({channel:"$pubsub",stream_name:room});
  const ws=new WebSocket(url,"actioncable-v1-json");
  const c={ws,id,ready:false,confirmed:false,closed:false,error:false,received:new Map(),duplicates:0,diagnostic:""};
  ws.addEventListener("message",event=>{
    const frame=JSON.parse(event.data);
    if(frame.type==="welcome"){
      c.ready=true; ws.send(JSON.stringify({command:"subscribe",identifier:id}));
    } else if(frame.type==="confirm_subscription" && frame.identifier===id) c.confirmed=true;
    else if(frame.type==="reject_subscription" || frame.type==="disconnect") { c.error=true; c.diagnostic=JSON.stringify(frame); }
    else if(frame.identifier===id && frame.message?.token){
      if(c.received.has(frame.message.token)) c.duplicates++;
      else c.received.set(frame.message.token,performance.now());
    }
  });
  ws.addEventListener("error",event=>{c.error=true;c.diagnostic=event.message||"WebSocket handshake or transport error";});
  ws.addEventListener("close",event=>{c.closed=true;c.diagnostic += " close="+event.code+" "+event.reason;});
  return c;
}
async function publish(url,room,token,text="Onecable Lab"){
  const start=performance.now();
  const response=await fetch(url,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({stream:room,data:JSON.stringify({token,text})}),signal:AbortSignal.timeout(deadline)});
  assert(response.ok,"Broadcast HTTP "+response.status);
  await response.text();
  return start;
}
function quantile(values,p){return values.length?values[Math.max(0,Math.ceil(values.length*p)-1)]:null;}
export async function run({ws,http},count=10,report=()=>{},holdSeconds=0,roomCount=1,options={}){
  assert(Number.isInteger(count)&&count>=2&&count<=10000,"Connection count must be 2..10000");
  assert(Number.isInteger(holdSeconds)&&holdSeconds>=0&&holdSeconds<=300,"Hold duration must be 0..300 seconds");
  assert(Number.isInteger(roomCount)&&roomCount>=1&&roomCount<=count,"Room count must be 1..subscriber count");
  const rounds=options.rounds??(roomCount===1?5:Math.max(30,roomCount));
  const payloadBytes=options.payloadBytes??0;
  const batchSize=options.batchSize??25;
  const intervalMs=options.intervalMs??0;
  assert(Number.isInteger(intervalMs)&&intervalMs>=0&&intervalMs<=10000,"Publication interval must be 0..10000 ms");
  assert(Number.isInteger(batchSize)&&batchSize>=1&&batchSize<=250,"Batch size must be 1..250");
  assert(Number.isInteger(rounds)&&rounds>=1&&rounds<=1000,"Rounds must be 1..1000");
  assert(Number.isInteger(payloadBytes)&&payloadBytes>=0&&payloadBytes<=12000,"Payload bytes must be 0..12000");
  const text=payloadBytes?"x".repeat(payloadBytes):"Onecable Lab";
  const suffix=Date.now().toString(36)+Math.random().toString(36).slice(2);
  const room="lab-"+suffix, other=room+"-isolated", clients=[];
  const rooms=Array.from({length:roomCount},(_,i)=>room+"-"+i);
  const start=performance.now();
  try{
    // Ramp in small batches to avoid overwhelming the load generator.
    for(let i=0;i<count;i+=batchSize){
      const batch=Array.from({length:Math.min(batchSize,count-i)},(_,offset)=>client(ws,rooms[(i+offset)%roomCount]));
      clients.push(...batch);
      await waitFor(()=>batch.every(c=>c.confirmed||c.closed||c.error),"subscriptions");
      assert(batch.every(c=>c.confirmed&&!c.closed&&!c.error),"Subscription failed: "+batch.filter(c=>!c.confirmed||c.closed||c.error).map(c=>c.diagnostic).slice(0,3).join("; "));
      if(count>=10000 && ((i+batch.length)%1000===0 || i+batch.length===count)) report("Subscription progress: "+(i+batch.length)+"/"+count);
    }
    const isolated=client(ws,other);clients.push(isolated);
    await waitFor(()=>isolated.confirmed||isolated.closed||isolated.error,"isolated subscription");
    assert(isolated.confirmed,"Isolated subscription failed");
    const connectMs=performance.now()-start;
    report("Connected and subscribed: "+clients.length);
    if(holdSeconds){
      report("Holding active subscriptions for "+holdSeconds+" seconds for resource sampling");
      await sleep(holdSeconds*1000);
      assert(clients.every(c=>!c.closed&&!c.error),"Client disconnected during hold");
    }
    const targets=clients.slice(0,count), samples=[];
    const groups=Array.from({length:roomCount},()=>[]);
    targets.forEach((c,i)=>groups[i%roomCount].push(c));
    if(options.warmup){
      report("BENCH_WARMUP_START");
      for(let i=0;i<roomCount;i++){
        const token=suffix+"-warmup-"+i;
        await publish(http,rooms[i],token,text);
        const recipients=groups[i];
        await waitFor(()=>recipients.every(c=>c.received.has(token)),"warmup");
      }
      assert(isolated.received.size===0,"Warmup cross-room delivery");
      assert(targets.every((c,i)=>c.received.size===1&&c.received.has(suffix+"-warmup-"+i%roomCount)&&c.duplicates===0),"Warmup delivery mismatch");
      for(const c of targets)c.received.clear();
    }
    report("BENCH_PUBLISH_START");
    const publishStart=performance.now();
    for(let round=0;round<rounds;round++){
      // Sequential paced publication, not an open-loop saturation test.
      const delay=publishStart+round*intervalMs-performance.now();
      if(delay>0) await sleep(delay);
      const token=suffix+"-"+round;
      const selected=round%roomCount;
      const recipients=groups[selected];
      const sentAt=await publish(http,rooms[selected],token,text);
      await waitFor(()=>recipients.every(c=>c.received.has(token)),"fan-out "+round);
      for(const c of recipients)samples.push(c.received.get(token)-sentAt);
      assert(!isolated.received.has(token),"Cross-room delivery");
    }
    const publishMs=performance.now()-publishStart;
    report("BENCH_PUBLISH_END");
    await sleep(250);
    assert(isolated.received.size===0,"Late cross-room delivery");
    assert(targets.every((c,i)=>[...c.received.keys()].every(token=>{const seq=Number(token.slice(suffix.length+1));return token.startsWith(suffix+"-")&&Number.isInteger(seq)&&seq>=0&&seq<rounds&&seq%roomCount===i%roomCount;})),"Wrong-room delivery");
    const expectedDeliveries=Array.from({length:rounds},(_,i)=>groups[i%roomCount].length).reduce((a,b)=>a+b,0);
    assert(samples.length===expectedDeliveries&&targets.reduce((n,c)=>n+c.received.size,0)===expectedDeliveries,"Delivery count mismatch");
    assert(clients.every(c=>c.duplicates===0&&!c.closed&&!c.error),"Duplicate or disconnected client");
    report("Fan-out and room isolation passed");
    const privateToken=suffix+"-private";
    await publish(http,other,privateToken);
    await waitFor(()=>isolated.received.has(privateToken),"private delivery");
    await sleep(250);
    assert(targets.every(c=>!c.received.has(privateToken)),"Private message leaked");
    const old=targets[0];old.ws.close();
    await waitFor(()=>old.closed,"disconnect");
    const replacement=client(ws,rooms[0]);clients.push(replacement);
    await waitFor(()=>replacement.confirmed||replacement.closed||replacement.error,"reconnect");
    assert(replacement.confirmed,"Reconnect failed");
    const reconnectToken=suffix+"-reconnect";
    await publish(http,rooms[0],reconnectToken);
    await waitFor(()=>replacement.received.has(reconnectToken)&&groups[0].slice(1).every(c=>c.received.has(reconnectToken)),"reconnect delivery");
    await sleep(250);
    assert(!isolated.received.has(reconnectToken)&&targets.every((c,i)=>i===0||i%roomCount===0||!c.received.has(reconnectToken)),"Reconnect room leak");
    assert(clients.filter(c=>c!==old).every(c=>!c.closed&&!c.error&&c.duplicates===0),"Unexpected disconnect or duplicate after reconnect");
    report("Private delivery and reconnect passed");
    samples.sort((a,b)=>a-b);
    return {status:"passed",connections:count+1,rooms:roomCount,rounds,batchSize,intervalMs,payloadBytes:payloadBytes||text.length,publishMs,connectMs,expectedDeliveries,deliveries:samples.length,observedDeliveriesPerSecond:samples.length/(publishMs/1000),p50:quantile(samples,.5),p95:quantile(samples,.95),p99:quantile(samples,.99)};
  }finally{
    for(const c of clients)if(c.ws.readyState<2)c.ws.close();
  }
}
