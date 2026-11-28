// A shard owns its sockets; the host coordinates through a private control directory.
import fs from "node:fs";
const [url,shardArg,countArg,roomsArg,runId,activeArg]=process.argv.slice(2);
const shard=Number(shardArg),count=Number(countArg),rooms=Number(roomsArg);
const active=activeArg===undefined?count:Number(activeArg);
if(!Number.isInteger(active)||active<0||active>count)throw new Error('Invalid active subscriber count');
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const clients=[];
const room=i=>runId+"-"+i;
const path=kind=>"/control/"+shard+"-"+kind+".json";
function write(kind,data){
  const p=path(kind);
  fs.writeFileSync(p+".tmp",JSON.stringify(data));
  fs.renameSync(p+".tmp",p);
}
async function waitFor(predicate,ms,label){
  const start=performance.now();
  while(!predicate()){
    if(performance.now()-start>=ms)throw new Error("Timeout: "+label);
    await sleep(20);
  }
}
function connect(index){
  const assigned=index<0?-1:index>=active?-2:(shard*active+index)%rooms;
  const id=JSON.stringify({channel:"$pubsub",stream_name:room(assigned)});
  const ws=new WebSocket(url,"actioncable-v1-json");
  const c={ws,id,assigned,ready:false,closed:false,error:false,seen:new Set(),duplicates:0,wrong:0,pings:0};
  ws.addEventListener("message",e=>{
    try{
      const frame=JSON.parse(e.data);
      if(frame.type==="welcome"){
        if(assigned===-2)c.ready=true;
        else ws.send(JSON.stringify({command:"subscribe",identifier:id}));
      }
      else if(frame.type==="ping")c.pings++;
      else if(frame.type==="confirm_subscription"&&frame.identifier===id)c.ready=true;
      else if(frame.type==="reject_subscription"||frame.type==="disconnect")c.error=true;
      else if(frame.message?.run===runId){
        const seq=frame.message.seq;
        if(frame.identifier!==id||!Number.isInteger(seq)||seq<0||seq%rooms!==assigned)c.wrong++;
        else if(c.seen.has(seq))c.duplicates++;
        else c.seen.add(seq);
      }
    }catch{c.error=true;}
  });
  ws.addEventListener("close",()=>{c.closed=true;});
  ws.addEventListener("error",()=>{c.error=true;});
  return c;
}
try{
  for(let i=0;i<count;i+=100){
    const batch=Array.from({length:Math.min(100,count-i)},(_,j)=>connect(i+j));
    clients.push(...batch);
    await waitFor(()=>batch.every(c=>c.ready||c.closed||c.error),30000,"subscribe");
    if(batch.some(c=>!c.ready||c.closed||c.error))throw new Error("Subscription failure");
  }
  const sentinel=connect(-1);clients.push(sentinel);
  await waitFor(()=>sentinel.ready||sentinel.closed||sentinel.error,30000,"sentinel");
  if(!sentinel.ready||clients.some(c=>c.closed||c.error))throw new Error("Connection failure before barrier");
  write("ready",{connections:clients.length,subscribers:active,idle:count-active});
  await waitFor(()=>fs.existsSync("/control/done.json"),240000,"publication barrier");
  const {rounds,accepted}=JSON.parse(fs.readFileSync("/control/done.json","utf8"));
  const acceptedSet=new Set(accepted??Array.from({length:rounds},(_,i)=>i));
  const expectedByRoom=Array(rooms).fill(0);
  for(const seq of acceptedSet)expectedByRoom[seq%rooms]++;
  const expected=c=>c.assigned<0?0:expectedByRoom[c.assigned];
  const receivedAccepted=c=>{let n=0;for(const seq of c.seen)if(acceptedSet.has(seq))n++;return n;};
  let drainTimedOut=false;
  try{await waitFor(()=>clients.every(c=>receivedAccepted(c)>=expected(c))||clients.some(c=>c.closed||c.error),10000,"delivery drain");}
  catch{drainTimedOut=true;}
  await sleep(500);
  let received=0,missing=0,unexpected=0;
  for(const c of clients){
    for(const seq of c.seen){if(acceptedSet.has(seq))received++;else unexpected++;}
    missing+=expected(c)-receivedAccepted(c);
  }
  const result={connections:clients.length,subscribers:active,idle:count-active,idleWithoutHeartbeat:clients.filter(c=>c.assigned===-2&&c.pings===0).length,totalHeartbeats:clients.reduce((n,c)=>n+c.pings,0),withoutHeartbeat:clients.filter(c=>c.pings===0).length,received,missing,unexpected,duplicates:clients.reduce((n,c)=>n+c.duplicates,0),wrongRoom:clients.reduce((n,c)=>n+c.wrong,0),disconnected:clients.filter(c=>c.closed||c.error).length,drainTimedOut};
  write("result",result);
  // Keep sockets alive until the host has sampled the end of the trial.
  await waitFor(()=>fs.existsSync("/control/release.json"),30000,"release");
  if(result.idleWithoutHeartbeat||result.missing||result.unexpected||result.duplicates||result.wrongRoom||result.disconnected||result.drainTimedOut)process.exitCode=1;
}catch(e){
  write("error",{message:String(e.message??e),connections:clients.filter(c=>c.ready&&!c.closed&&!c.error).length});
  process.exitCode=1;
}finally{
  for(const c of clients)if(c.ws.readyState<2)c.ws.close();
}
