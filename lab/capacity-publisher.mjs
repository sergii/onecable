// Independent HTTP publisher; no WebSocket receive callbacks in this process.
import fs from "node:fs";
import {offerAtRate} from "./open-loop.mjs";
const [url,runId,roomsArg,rateArg,roundsArg]=process.argv.slice(2);
const rooms=Number(roomsArg),rate=Number(rateArg),rounds=Number(roundsArg);
const text="x".repeat(256);
const started=performance.now();
const result=await offerAtRate({rounds,rate,maxInflight:64,send:async seq=>{
  const response=await fetch(url,{
    method:"POST",headers:{"Content-Type":"application/json"},
    body:JSON.stringify({stream:runId+"-"+(seq%rooms),data:JSON.stringify({run:runId,seq,text})}),
    signal:AbortSignal.timeout(10000)
  });
  await response.text();
  if(!response.ok)throw new Error("HTTP "+response.status);
}});
const accepted=result.offers.flatMap((o,i)=>o.accepted?[i]:[]);
const lags=result.offers.filter(o=>o.offered!==null).map(o=>o.offered-o.scheduled).sort((a,b)=>a-b);
const report={rounds,rate,accepted,skipped:result.skipped,httpErrors:result.httpErrors,
  schedulerLate:result.offers.filter(o=>o.reason==="scheduler_late").length,
  inflightLimited:result.offers.filter(o=>o.reason==="inflight_limit").length,
  peakInflight:result.peakInflight,offerMs:result.offerMs,elapsedMs:performance.now()-started,
  schedulerLagP99:lags.length?lags[Math.ceil(lags.length*.99)-1]:null};
fs.writeFileSync("/control/publisher.tmp",JSON.stringify(report));
fs.renameSync("/control/publisher.tmp","/control/publisher.json");
