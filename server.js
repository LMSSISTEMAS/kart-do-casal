const express=require('express'),http=require('http'),{WebSocketServer}=require('ws');
const app=express();app.use(express.static(__dirname+'/public',{maxAge:'1h'}));
app.get('/health',(q,r)=>r.send('ok'));
const srv=http.createServer(app),wss=new WebSocketServer({server:srv,path:'/ws',maxPayload:8192}),rooms=new Map();let n=0;
wss.on('connection',ws=>{ws.id='p'+(++n).toString(36)+Math.random().toString(36).slice(2,6);ws.alive=true;ws.on('pong',()=>ws.alive=true);
ws.on('message',d=>{let m;try{m=JSON.parse(d)}catch{return}
 if(m.t==='join'&&!ws.room){const r=String(m.room||'').slice(0,48);if(!rooms.has(r))rooms.set(r,new Map());const R=rooms.get(r);if(R.size>=8){ws.send(JSON.stringify({t:'full'}));return}ws.room=r;ws.p={};ws.send(JSON.stringify({t:'hello',id:ws.id,peers:[...R].map(([id,c])=>[id,c.p||{}])}));R.set(ws.id,ws)}
 else if(m.t==='p'&&ws.room&&m.p&&typeof m.p==='object'){ws.p=m.p;const s=JSON.stringify({t:'p',id:ws.id,p:m.p});for(const c of rooms.get(ws.room).values())if(c!==ws&&c.readyState===1)c.send(s)}});
ws.on('close',()=>{if(!ws.room)return;const R=rooms.get(ws.room);if(!R)return;R.delete(ws.id);const s=JSON.stringify({t:'left',id:ws.id});for(const c of R.values())if(c.readyState===1)c.send(s);if(!R.size)rooms.delete(ws.room)})});
setInterval(()=>wss.clients.forEach(c=>{if(!c.alive)return c.terminate();c.alive=false;c.ping()}),25000);
srv.listen(process.env.PORT||3000,()=>console.log('kart on',process.env.PORT||3000));
