// Offline adapter for the real Worker 003 entry point. No external sockets.
import {spawn} from "node:child_process";
import {createHash, randomUUID, timingSafeEqual, webcrypto} from "node:crypto";
import {createInterface} from "node:readline";
import {pathToFileURL} from "node:url";
import {resolve} from "node:path";
const root = resolve(process.argv[2]);
const {default:worker} = await import(pathToFileURL(resolve(root,"src/index.mjs")));
const mime = "application/x-ndjson";
const python = "/home/jeremy/Python3.13Env/bin/python";
const sha = bytes => createHash("sha256").update(bytes).digest("hex");
const subtle = webcrypto.subtle;
subtle.timingSafeEqual = (a,b) => timingSafeEqual(Buffer.from(a),Buffer.from(b));
Object.defineProperty(globalThis,"crypto",{configurable:true,value:{subtle,randomUUID,DigestStream:class extends WritableStream {
  constructor() {
    const hash=createHash("sha256");
    let finish;
    const result=new Promise(resolveDigest=>{finish=resolveDigest;});
    super({write(data){hash.update(data);},close(){finish(hash.digest());},abort(){finish(Buffer.alloc(0));}});
    this.digest=result;
  }
}}});
globalThis.FixedLengthStream = class extends TransformStream {
  constructor(size) {
    let count=0;
    super({transform(chunk,out){count+=chunk.length;out.enqueue(chunk);},
      flush(){if (count!==size) throw new Error("length mismatch");}});
  }
};
const sql = spawn(python,[resolve(root,"offline/sqlite_binding.py")],{stdio:["pipe","pipe","inherit"]});
const queue=[];
createInterface({input:sql.stdout}).on("line",line=>{
  const item=queue.shift(), response=JSON.parse(line);
  if (response.error) item.reject(new Error(response.error)); else item.resolve(response.result);
});
const rpc = input=>new Promise((accept,reject)=>{
  queue.push({resolve:accept,reject});
  sql.stdin.write(JSON.stringify(input)+"\n");
});
const DB={prepare(text){
  const stmt={sql:text,params:[]};
  return {stmt,bind(...params){stmt.params=params;return this;},
    async first(){return (await rpc(stmt)).results[0]??null;},all:()=>rpc(stmt),run:()=>rpc(stmt)};
},batch:items=>rpc({type:"batch",items:items.map(item=>item.stmt)})};
const objects=new Map();
const EVIDENCE={
  async put(key,data,options){
    if (objects.has(key)) return null;
    const bytes=data instanceof ReadableStream?new Uint8Array(await new Response(data).arrayBuffer()):data;
    if (sha(bytes)!==options.sha256) throw new Error("fixture checksum");
    const object={key,size:bytes.length,uploaded:new Date(),checksums:{sha256:Buffer.from(options.sha256,"hex")},
      arrayBuffer:async()=>bytes,get body(){return new Blob([bytes]).stream();}};
    objects.set(key,object);
    return object;
  },
  async get(key){return objects.get(key)??null;},
  async head(key){return objects.get(key)??null;},
  async delete(keys){for (const key of Array.isArray(keys)?keys:[keys]) objects.delete(key);}
};
const project="book",origin="desk",server="biznet";
const token=role=>role+"_offline_credential_0123456789012345";
const env={DB,EVIDENCE,AUTOSCRIBE_DISPATCH_ENABLED:"true",AUTOSCRIBE_RESPONSE_ENABLED:"true",
  AUTOSCRIBE_CURSOR_KEY:"fixture_cursor_key_012345678901234567890",
  AUTOSCRIBE_SERVER_IDS:'["biznet"]',
  AUTOSCRIBE_NOTIFICATION_TARGETS:JSON.stringify({[project]:{url:"https://biznet.invalid/autoscribe/worker/v1/input-available",token:token("ingress")}}),
  AUTOSCRIBE_PRINCIPALS:JSON.stringify([
    ["dispatch",["reserve","submit","status"]],["retrieve",["discover","fetch","deliver"]],
    ["pipeline",["input_read","response","failure","runtime"]],
  ].map(([role,operations])=>({id:role,role,enabled:true,token_sha256:sha(token(role)),
    grants:[{project,origin,server,operations}]})))};
let notice;
globalThis.fetch = async (url,options)=>{
  if (url.hostname!=="biznet.invalid") throw new Error("network is disabled");
  notice={body:Buffer.from(options.body).toString("base64"),authorization:options.headers.Authorization};
  return new Response(null,{status:202});
};
try {
  for (let index=0;index<4;index++) await rpc({type:"migrate",index});
  await DB.prepare("INSERT INTO dispatch_catalogue VALUES(?,?,?,?,?)").bind(project,"edit","pln_TEST","Fixture","fixture").run();
  for await (const line of createInterface({input:process.stdin})) {
    const input=JSON.parse(line);
    notice=null;
    const lifetime=[];
    const response=await worker.fetch(new Request("https://worker.invalid"+input.path,{
      method:input.method,headers:{Authorization:"Bearer "+token(input.role),
        "Content-Type":mime,Accept:mime},...(input.body?{body:Buffer.from(input.body,"base64")}:{}),
    }),env,{waitUntil(task){lifetime.push(task);}});
    const bytes=Buffer.from(await response.arrayBuffer()).toString("base64");
    await Promise.all(lifetime);
    process.stdout.write(JSON.stringify({status:response.status,bytes,notice})+"\n");
  }
} finally {
  sql.stdin.end();
}
