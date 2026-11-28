import test from "node:test";
import assert from "node:assert/strict";
import {offerAtRate} from "./open-loop.mjs";

test("offers do not wait for earlier HTTP completion", async()=>{
  let clock=0, firstDone=false, release;
  const first=new Promise(r=>{release=r;});
  const result=await offerAtRate({rounds:3,rate:100,maxInflight:3,now:()=>clock,
    sleep:async ms=>{clock+=ms;},
    send:async seq=>{
      if(seq===0){await first;firstDone=true;}
      if(seq===1){assert.equal(firstDone,false);release();}
    }});
  assert.equal(result.skipped,0);
  assert.equal(result.httpErrors,0);
  assert.equal(result.offers.filter(x=>x.accepted).length,3);
});

test("bounds outstanding requests and reports skipped offers",async()=>{
  let clock=0, release;
  const pending=new Promise(r=>{release=r;});
  const result=await offerAtRate({rounds:3,rate:100,maxInflight:1,now:()=>clock,
    sleep:async ms=>{clock+=ms;if(clock>=20)queueMicrotask(release);},
    send:()=>pending});
  assert.ok(result.skipped>=1);
  assert.equal(result.peakInflight,1);
  assert.equal(result.offers.length,3);
});

test("HTTP rejection is counted rather than hidden",async()=>{
  let clock=0;
  const result=await offerAtRate({rounds:2,rate:100,maxInflight:2,now:()=>clock,
    sleep:async ms=>{clock+=ms;},send:async seq=>{if(seq===0)throw new Error("503");}});
  assert.equal(result.httpErrors,1);
  assert.equal(result.offers[0].accepted,false);
  assert.equal(result.offers[1].accepted,true);
});
