import http from 'node:http';
import {readFile} from 'node:fs/promises';
import {randomBytes} from 'node:crypto';
import {WebSocketServer, WebSocket} from 'ws';

// One process hosts the page, the clock and the in-memory rooms.
const port=Number(process.env.PORT||3000);
const rooms=new Map();
const paths=new Map([['/','index.html'],['/index.html','index.html'],['/download/','download/index.html'],['/download','download/index.html'],['/Zaceping-Simulator.zip','Zaceping-Simulator.zip'],['/Zaceping-Render.zip','Zaceping-Render.zip']]);
const app=http.createServer(async(req,res)=>{
 const url=req.url.split('?')[0];
 res.setHeader('X-Content-Type-Options','nosniff');
 res.setHeader('Cache-Control','no-store');
 if(!['GET','HEAD'].includes(req.method))return res.writeHead(405).end();
 if(url==='/healthz')return res.writeHead(200,{'Content-Type':'text/plain'}).end('ok');
 const file=paths.get(url);
 if(!file)return res.writeHead(404).end();
 try{
  const data=await readFile(new URL(file,import.meta.url));
  if(file.endsWith('.zip'))res.setHeader('Content-Disposition','attachment; filename="'+file+'"');
  res.writeHead(200,{'Content-Type':file.endsWith('.zip')?'application/zip':'text/html; charset=utf-8','Content-Length':data.length});
  res.end(req.method==='HEAD'?undefined:data)
 }catch{res.writeHead(404).end()}
});
const wss=new WebSocketServer({server:app,path:'/play',maxPayload:2048,perMessageDeflate:false});
const now=()=>performance.now()/1000;
const elapsed=r=>r.start===null?-1:now()-r.start;
const send=(s,m)=>{if(s.readyState===WebSocket.OPEN&&s.bufferedAmount<131072)s.send(JSON.stringify(m))};
function broadcast(r,m){for(const s of r.clients)send(s,m)}
function roster(r){
 broadcast(r,{op:'members',host:r.clients.values().next().value?.id,people:[...r.clients].map(s=>({id:s.id,name:s.name,slot:s.slot}))})
}
function makeRoom(msg){
 let code;
 do{code=randomBytes(3).toString('hex').toUpperCase()}while(rooms.has(code));
 const pick=(key,cap,fallback=0)=>Number.isInteger(msg[key])&&msg[key]>=0&&msg[key]<cap?msg[key]:fallback;
 let room={code,clients:new Set(),created:now(),start:null,empty:null,config:{train:pick('train',3),weather:pick('weather',4),time:pick('time',4,2),cycle:!!msg.cycle}};
 rooms.set(code,room);return room
}
function parsePose(p){
 if(!Array.isArray(p)||p.length!==12||!p.every(Number.isFinite))return null;
 const [x,y,z,yaw,dir,stop,ride,id,stage,flags,move,kind]=p;
 if(Math.abs(x)>14||y<0||y>12||Math.abs(z)>155||Math.abs(yaw)>7||![1,-1].includes(dir))return null;
 if(!Number.isInteger(stop)||Math.abs(stop)>100000||!Number.isInteger(id)||Math.abs(id)>1000000||![0,1].includes(ride)||![0,1].includes(stage)||![0,1,2].includes(kind)||flags<0||flags>31||move<0||move>2)return null;
 return p
}
wss.on('connection',s=>{
 if(wss.clients.size>512)return s.close(1013,'Busy');
 s.id=randomBytes(6).toString('hex');s.lastPong=now();s.connected=now();s.count=0;s.rateStart=now();
 s.on('error',()=>s.terminate());s.on('pong',()=>s.lastPong=now());
 s.on('message',(buf,binary)=>{
  if(binary)return s.close(1003);
  if(now()-s.rateStart>1){s.rateStart=now();s.count=0}
  if(++s.count>55)return s.close(1008);
  let m;try{m=JSON.parse(buf.toString())}catch{return s.close(1007)}
  if(!m||typeof m!=='object')return;
  if(!s.room){
   if(m.op!=='join')return;
   const code=String(m.code||'').toUpperCase();
   if(!code&&rooms.size>=128)return send(s,{op:'error',text:'Сервер заполнен.'});
   const r=code?rooms.get(code):makeRoom(m);
   if(!r)return send(s,{op:'error',text:'Комната не найдена. Проверьте код.'});
   if(r.clients.size>=8)return send(s,{op:'error',text:'В комнате уже восемь игроков.'});
   s.name=String(m.name||'').replace(/[^a-zA-Zа-яА-ЯёЁ0-9 _-]/gu,'').trim().slice(0,16)||'Пассажир';
   s.slot=0;while([...r.clients].some(p=>p.slot===s.slot))s.slot++;
   s.room=r;r.empty=null;r.clients.add(s);
   send(s,{op:'welcome',code:r.code,id:s.id,slot:s.slot,config:r.config,time:elapsed(r)});
   roster(r);return
  }
  const r=s.room;
  if(m.op==='start'&&r.clients.values().next().value===s&&r.start===null){
   r.start=now();broadcast(r,{op:'start',time:0})
  }
  if(m.op==='pose'&&r.start!==null){let pose=parsePose(m.p);if(pose)s.pose=pose}
  if(m.op==='ping'&&Number.isFinite(m.stamp))send(s,{op:'pong',stamp:m.stamp,time:elapsed(r)})
 });
 s.on('close',()=>{
  let r=s.room;if(!r)return;
  r.clients.delete(s);if(!r.clients.size)r.empty=now();else roster(r)
 })
});
setInterval(()=>{
 for(const [code,r] of rooms){
  if(!r.clients.size){if(now()-r.empty>60)rooms.delete(code);continue}
  if(r.start===null)continue;
  const poses=[...r.clients].filter(s=>s.pose).map(s=>[s.id,s.pose]);
  broadcast(r,{op:'state',time:elapsed(r),poses})
 }
},100).unref();
setInterval(()=>{
 for(const s of wss.clients){
  if(now()-s.lastPong>45||(!s.room&&now()-s.connected>18))s.terminate();
  else if(s.readyState===WebSocket.OPEN)s.ping()
 }
},15000).unref();
app.listen(port,'0.0.0.0',()=>console.log('Zaceping running on port',port));
process.on('SIGTERM',()=>{
 for(const s of wss.clients)s.close(1012,'Restarting');
 app.close(()=>process.exit(0));setTimeout(()=>process.exit(0),4500).unref()
});
