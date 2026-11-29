// Offer publications independently of prior acknowledgements and receipts.
export async function offerAtRate({rounds, rate, maxInflight, send, now=()=>performance.now(), sleep=ms=>new Promise(r=>setTimeout(r,ms))}) {
  const started=now(), spacing=1000/rate;
  const active=new Set(), offers=[];
  let skipped=0, httpErrors=0, peakInflight=0;
  for(let seq=0;seq<rounds;seq++){
    const scheduled=started+seq*spacing;
    while(now()<scheduled) await sleep(Math.max(1,scheduled-now()));
    const offered=now(), late=offered-scheduled;
    const entry={scheduled,offered:null,accepted:false,reason:null};
    offers.push(entry);
    // Count missed schedule slots instead of producing an unlimited catch-up burst.
    if(late>=Math.max(20,spacing*2)||active.size>=maxInflight){
      entry.reason=late>=Math.max(20,spacing*2)?"scheduler_late":"inflight_limit";
      skipped++;
      continue;
    }
    entry.offered=offered;
    const task=Promise.resolve().then(()=>send(seq)).then(()=>{
      entry.accepted=true;
    },error=>{
      entry.reason=String(error?.message??error);
      httpErrors++;
    });
    active.add(task);
    task.finally(()=>active.delete(task));
    peakInflight=Math.max(peakInflight,active.size);
  }
  const offerMs=now()-started;
  await Promise.all(active);
  return {offers,started,offerMs,skipped,httpErrors,peakInflight};
}
