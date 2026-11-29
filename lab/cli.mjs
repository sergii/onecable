import {run} from "./runner.mjs";
const count=Number(process.argv[2]||10);
const holdSeconds=Number(process.argv[3]||0);
const engines={
  Onecable:{ws:"ws://onecable:8080/cable",http:"http://onecable:8080/_broadcast"},
  AnyCable:{ws:"ws://anycable:8080/cable",http:"http://anycable:8090/_broadcast"}
};
const selected=process.argv[4];
const roomCount=Number(process.argv[5]||1);
const options=process.argv[6]?JSON.parse(process.argv[6]):{};
if(selected && !Object.hasOwn(engines,selected)) throw new Error('Unknown engine: '+selected);
let failed=false;
for(const [name,config] of Object.entries(engines)){
  if(selected && selected!==name) continue;
  try{const result=await run(config,count,msg=>console.error(name+": "+msg),holdSeconds,roomCount,options);console.log(JSON.stringify({engine:name,...result}));if(result.status!=="passed")failed=true;}
  catch(error){failed=true;console.error(name+": "+error.message);}
}
process.exitCode=failed?1:0;
