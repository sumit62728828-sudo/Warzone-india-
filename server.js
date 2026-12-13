// War Zone India - multiplayer server
// Node.js 18+; dependencies: ws (and pg when DATABASE_URL is configured)
'use strict';
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = Number(process.env.PORT || 3000);
if (process.env.NODE_ENV === 'production' && !process.env.SECRET) throw new Error('Set a strong SECRET environment variable before production deployment.');
const SECRET = process.env.SECRET || 'war-zone-india-dev-only-change-me';
const FILE = path.join(process.env.DATA_DIR || __dirname, 'wz-data.json');
let pool = null;
if (process.env.DATABASE_URL) {
  const { Pool } = require('pg');
  pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: process.env.PGSSL === 'off' ? false : { rejectUnauthorized: false } });
}
const users = Object.create(null), byName = Object.create(null), conns = new Map();
const rooms = new Map(), queue = new Set(), queueSince = new Map();
const MAX_PLAYERS = 50, MIN_START = Math.max(2, Math.min(50, Number(process.env.MIN_MATCH_PLAYERS || 2)));
const COUNTDOWN_SECONDS = Math.max(5, Math.min(60, Number(process.env.MATCH_COUNTDOWN || 20)));
const now = () => Date.now();
const add = u => { users[u.uid] = u; byName[u.name.toLowerCase()] = u.uid; };
async function load() {
  if (pool) {
    await pool.query('create table if not exists wz_users(uid text primary key, data jsonb not null)');
    (await pool.query('select data from wz_users')).rows.forEach(r => add(r.data));
  } else {
    try { JSON.parse(fs.readFileSync(FILE, 'utf8')).forEach(add); } catch (e) { if (e.code !== 'ENOENT') console.error('User data load failed:', e.message); }
  }
  console.log('users loaded:', Object.keys(users).length, pool ? '(postgres)' : '(file)');
}
const dirty = new Set();
const save = u => dirty.add(u.uid);
setInterval(async () => {
  if (!dirty.size) return;
  const ids = [...dirty]; dirty.clear();
  try {
    if (pool) {
      for (const id of ids) if (users[id]) await pool.query(
        'insert into wz_users(uid,data) values($1,$2) on conflict(uid) do update set data=$2', [id, users[id]]);
    } else {
      fs.writeFileSync(FILE, JSON.stringify(Object.values(users)));
    }
  } catch (e) { console.error('save error:', e.message); ids.forEach(id => dirty.add(id)); }
}, 2000);
const hash = (p, s) => crypto.scryptSync(p, s, 32).toString('hex');
const safeEq = (a,b) => { const x=Buffer.from(String(a)), y=Buffer.from(String(b)); return x.length===y.length && crypto.timingSafeEqual(x,y); };
const token = u => crypto.createHmac('sha256', SECRET).update(u.uid + u.ph).digest('hex');
const prof = u => ({ uid:u.uid, name:u.name, rp:u.rp, xp:u.xp, matches:u.matches, wins:u.wins, sh:u.sh, gold:u.gold, dia:u.dia, own:u.own });
const send = (ws,m) => { if (ws && ws.readyState===1) ws.send(JSON.stringify(m)); };
const broadcast = (r,m,except=null) => { for (const ws of r.players.values()) if (ws!==except) send(ws,m); };
const num = (v,lo,hi,d=lo) => { v=Number(v); return Number.isFinite(v)?Math.max(lo,Math.min(hi,v)):d; };
function newUid(){ let id; do{id=String(Math.floor(1e9+Math.random()*9e9));}while(users[id]); return id; }
function friendsOf(u){return {t:'friends',f:u.fr.map(i=>users[i]).filter(Boolean).map(x=>({uid:x.uid,n:x.name,on:conns.has(x.uid),rp:x.rp})),rq:u.rin.map(i=>users[i]).filter(Boolean).map(x=>({uid:x.uid,n:x.name})),out:u.rout};}
const pushF=id=>{const u=users[id],w=conns.get(id);if(u&&w)send(w,friendsOf(u));};
const pull=(a,v)=>{const i=a.indexOf(v);if(i>=0)a.splice(i,1);};

function leaveRoom(ws) {
  if (!ws.room) return;
  const r=rooms.get(ws.room);
  if (r) {
    r.players.delete(ws.u); r.dirty=true;
    if(r.leader===ws.u){r.leader=r.players.keys().next().value||null;if(r.leader)broadcast(r,{t:'leader',id:r.leader});}
    if (r.players.size===0) rooms.delete(r.id);
    else { broadcast(r,{t:'playerLeft',id:ws.u}); publishRoom(r); if(r.status==='playing'){const st=r.state.get(ws.u);if(st){st.status='eliminated';st.hp=0;}checkWinner(r);} }
  }
  ws.room=null; ws.matchId=null;
}
function publicRoom(r) {
  return {t:'roomState',id:r.id,mode:r.mode,status:r.status,capacity:r.capacity,players:[...r.players.keys()].map(id=>({
    id,name:users[id]?.name||'Player',team:r.teams.get(id)||0,alive:r.state.get(id)?.status!=='eliminated'
  })),countdown:r.countdown||0};
}
function publishRoom(r){const m=publicRoom(r);broadcast(r,m);}
function roomPeers(r,ws) {
  send(ws,{t:'peers',list:[...r.players].filter(([id])=>id!==ws.u).map(([id,w])=>({id,n:users[id]?.name||'Player',pres:w.pres||{}}))});
}
function createRoom(id,mode='br',capacity=MAX_PLAYERS) {
  return {id,mode,capacity,leader:null,players:new Map(),teams:new Map(),state:new Map(),status:'waiting',countdown:0,countdownAt:0,dirty:true,created:now()};
}
function joinRoom(ws,id,mode='br',capacity=MAX_PLAYERS) {
  if (!ws.u) return send(ws,{t:'err',m:'Online match ke liye LOGIN zaroori hai'});
  leaveRoom(ws);
  id=String(id||'').toUpperCase().replace(/[^A-Z0-9_-]/g,'').slice(0,24);
  if (!id) return;
  capacity=Math.min(MAX_PLAYERS,num(capacity,2,MAX_PLAYERS,MAX_PLAYERS));
  let r=rooms.get(id);
  if (!r) { r=createRoom(id,mode,capacity); rooms.set(id,r); }
  if (r.status==='playing' || r.players.size>=r.capacity) return send(ws,{t:'err',m:'Room full ya match already start ho gaya'});
  r.players.set(ws.u,ws); if(!r.leader)r.leader=ws.u; ws.room=id; ws.matchId=id; ws.pres={};
  r.state.set(ws.u,{hp:100,status:'alive',knockedBy:null,knockAt:0,lastShot:0,lastDamage:0,reviveAt:0});
  assignTeams(r); r.dirty=true;
  send(ws,{t:'room',code:id,id,mode:r.mode,capacity:r.capacity,team:r.teams.get(ws.u),status:r.status});
  roomPeers(r,ws); publishRoom(r); broadcast(r,{t:'peerJoined',id:ws.u,n:users[ws.u].name,team:r.teams.get(ws.u)},ws);
  if (r.players.size>=r.capacity) beginCountdown(r,5);
}
function assignTeams(r) {
  if (r.mode==='solo') { let n=0; for(const id of r.players.keys()) if(!r.teams.has(id)) r.teams.set(id,n++); return; }
  if (r.mode==='cs') {
    const counts=[0,0];
    for(const id of r.players.keys()) if(r.teams.has(id)) counts[r.teams.get(id)===1?1:0]++;
    for(const id of r.players.keys()) if(!r.teams.has(id)) { const t=counts[0]<=counts[1]?0:1; r.teams.set(id,t); counts[t]++; }
    return;
  }
  const counts=new Map();
  for(const [id,t] of r.teams) counts.set(t,(counts.get(t)||0)+1);
  for(const id of r.players.keys()) if(!r.teams.has(id)) {
    let t=0; while((counts.get(t)||0)>=4)t++;
    r.teams.set(id,t); counts.set(t,(counts.get(t)||0)+1);
  }
}
function beginCountdown(r,seconds=COUNTDOWN_SECONDS) {
  if (!r || r.status!=='waiting' || r.players.size<MIN_START) return;
  r.status='countdown'; r.countdown=seconds; r.countdownAt=now()+seconds*1000;
  broadcast(r,{t:'countdown',seconds:r.countdown,players:r.players.size});
  publishRoom(r);
}
function startMatch(r) {
  if (!r || r.status==='playing' || r.players.size<MIN_START) return;
  r.status='playing'; r.countdown=0; assignTeams(r);
  const roster=[...r.players.keys()].map(id=>({id,n:users[id]?.name||'Player',team:r.teams.get(id),sh:users[id]?.sh||0xff9933}));
  for(const [id,ws] of r.players) {
    const st=r.state.get(id)||{hp:100,status:'alive'};
    st.hp=100;st.status='alive';st.knockedBy=null;st.lastShot=0;st.reviveAt=0;r.state.set(id,st);
    send(ws,{t:'matchStart',matchId:r.id,mode:r.mode,team:r.teams.get(id),roster,seed:crypto.randomInt(1,0x7fffffff)});
  }
  publishRoom(r);
}
function removeFromQueue(ws){if(ws.u){queue.delete(ws.u);const mode=ws.queueMode||'br';if(![...queue].some(id=>conns.get(id)?.queueMode===mode))queueSince.delete(mode);}if(ws.queued){ws.queued=false;send(ws,{t:'queueLeft'});}}
function joinQueue(ws,mode='br') {
  if(!ws.u)return send(ws,{t:'err',m:'Online matchmaking ke liye LOGIN karo'});
  leaveRoom(ws); removeFromQueue(ws);
  const qmode=mode==='cs'?'cs':'br';
  ws.queueMode=qmode;ws.queued=true;queue.add(ws.u);if(!queueSince.has(qmode))queueSince.set(qmode,now());
  send(ws,{t:'queue',position:[...queue].indexOf(ws.u)+1,players:queue.size,mode:qmode});
  formMatches(qmode);
}
function formMatches(mode='br') {
  const waiting=[...queue].filter(id=>{const w=conns.get(id);return w&&w.queued&&w.queueMode===mode;});
  const ready = waiting.length >= MAX_PLAYERS || (waiting.length >= MIN_START && now()-(queueSince.get(mode)||now()) >= 25000);
  if (ready) while(waiting.length>=MIN_START) {
    const batch=waiting.splice(0,Math.min(MAX_PLAYERS,waiting.length));
    if(batch.length<MIN_START)break;
    const id='M'+crypto.randomBytes(5).toString('hex').toUpperCase();
    const r=createRoom(id,mode,MAX_PLAYERS);rooms.set(id,r);
    for(const uid of batch){const ws=conns.get(uid);if(!ws)continue;queue.delete(uid);ws.queued=false;r.players.set(uid,ws);ws.room=id;ws.matchId=id;ws.pres={};r.state.set(uid,{hp:100,status:'alive',lastShot:0,lastDamage:0,knockedBy:null,reviveAt:0});}
    r.leader=batch[0]||null;assignTeams(r);
    for(const [uid,ws] of r.players)send(ws,{t:'room',code:id,id,mode,capacity:MAX_PLAYERS,team:r.teams.get(uid),status:'waiting',matchmaking:true});
    broadcast(r,{t:'matchmaking',players:r.players.size,capacity:MAX_PLAYERS,mode});
    beginCountdown(r,COUNTDOWN_SECONDS);
  }
  if (!waiting.length) queueSince.delete(mode);
}
function checkWinner(r){
  const alive=[...r.state].filter(([,x])=>x.status!=='eliminated');
  if(alive.length<=1){r.status='finished';broadcast(r,{t:'matchEnd',winner:alive[0]?.[0]||null});}
}
function getRoom(ws){return ws.room&&rooms.get(ws.room);}
function handle(ws,m) {
  if(!m||typeof m!=='object'||typeof m.t!=='string')return;
  const me=ws.u?users[ws.u]:null;
  switch(m.t){
    case 'reg': {
      const n=String(m.u||''),p=String(m.p||'');
      if(!/^[A-Za-z0-9_]{3,12}$/.test(n))return send(ws,{t:'auth',ok:0,m:'Username 3-12 akshar (A-Z, 0-9, _)'});
      if(p.length<4||p.length>40)return send(ws,{t:'auth',ok:0,m:'Password 4+ akshar ka rakho'});
      if(byName[n.toLowerCase()])return send(ws,{t:'auth',ok:0,m:'Ye username le liya gaya hai'});
      const salt=crypto.randomBytes(16).toString('hex'),u={uid:newUid(),name:n,salt,ph:hash(p,salt),rp:0,xp:0,matches:0,wins:0,sh:0xff9933,gold:300,dia:20,own:[],fr:[],rin:[],rout:[]};
      add(u);save(u);return login(ws,u);
    }
    case 'login': {
      const u=users[byName[String(m.u||'').toLowerCase()]];
      if(!u||!safeEq(hash(String(m.p||''),u.salt),u.ph)){ws.bad=(ws.bad||0)+1;if(ws.bad>8)ws.close();return send(ws,{t:'auth',ok:0,m:'Username ya password galat hai'});}
      return login(ws,u);
    }
    case 'tok': {
      const u=users[String(m.uid)];if(!u||!safeEq(token(u),m.k))return send(ws,{t:'auth',ok:0,m:'Session expire ho gaya'});
      return login(ws,u);
    }
    case 'logout': return logout(ws);
    case 'queue': return joinQueue(ws,m.mode);
    case 'queueLeave': removeFromQueue(ws); return;
    case 'join': return joinRoom(ws,m.code,m.mode||'br',m.capacity||MAX_PLAYERS);
    case 'leave': removeFromQueue(ws); leaveRoom(ws); return;
    case 'start': {
      const r=getRoom(ws);if(!r)return;
      if(ws.u!==r.leader)return send(ws,{t:'err',m:'Sirf room leader match start kar sakta hai'});
      if(r.players.size<MIN_START)return send(ws,{t:'err',m:'Match start ke liye kam se kam '+MIN_START+' players chahiye'});
      if(r.status==='waiting')beginCountdown(r,5);
      return;
    }
    case 'pres': {
      const r=getRoom(ws);if(!r||!m.p||typeof m.p!=='object')return;
      const p=m.p,old=ws.pres||{},clean={...old};
      for(const k of ['x','y','z','r','hp','in','sh','go'])if(typeof p[k]==='number'&&Number.isFinite(p[k]))clean[k]=num(p[k],k==='hp'?0:-10000,k==='hp'?100:10000,0);
      if(typeof p.mode==='string'&&['br','cs'].includes(p.mode))clean.mode=p.mode;
      ws.pres=clean;r.dirty=true;
      if(r.status==='playing'){const st=r.state.get(ws.u)||{};broadcast(r,{t:'state',id:ws.u,p:clean,hp:st.hp,status:st.status||'alive',team:r.teams.get(ws.u)},ws);}
      return;
    }
    case 'hit': {
      const r=getRoom(ws);if(!r||r.status!=='playing')return;
      const target=String(m.to||''),victim=r.players.get(target),attacker=r.state.get(ws.u),vs=r.state.get(target);
      if(!victim||victim===ws||!attacker||!vs||attacker.status!=='alive'||vs.status!=='alive')return;
      const a=ws.pres||{},b=victim.pres||{};
      const dist=Math.hypot((a.x||0)-(b.x||0),(a.y||0)-(b.y||0),(a.z||0)-(b.z||0));
      if(!Number.isFinite(dist)||dist>180)return;
      const t=now();if(t-attacker.lastShot<90)return;attacker.lastShot=t;attacker.lastDamage=t;
      if(r.mode!=='solo'&&r.teams.get(ws.u)===r.teams.get(target))return;
      const damage=num(m.d,1,100,10);
      vs.hp=Math.max(0,vs.hp-damage);vs.lastDamage=t;
      if(vs.hp<=0){
        vs.status='knocked';vs.knockedBy=ws.u;vs.knockAt=t;vs.reviveAt=0;
        broadcast(r,{t:'knocked',id:target,by:ws.u,hp:0});
      } else broadcast(r,{t:'damage',id:target,hp:vs.hp,d:damage,by:ws.u});
      return;
    }
    case 'zoneDamage': {
      const r=getRoom(ws),st=r&&r.state.get(ws.u);
      if(!r||r.status!=='playing'||!st||st.status!=='alive')return;
      const d=num(m.d,0,2,0);if(!d)return;
      st.hp=Math.max(0,st.hp-d);st.lastDamage=now();
      if(st.hp<=0){st.status='knocked';st.knockedBy='zone';st.knockAt=now();broadcast(r,{t:'knocked',id:ws.u,by:'zone',hp:0});}
      else send(ws,{t:'damage',id:ws.u,hp:st.hp,d,by:'zone'});
      return;
    }
    case 'revive': {
      const r=getRoom(ws);if(!r||r.status!=='playing')return;
      const target=String(m.to||''),vs=r.state.get(target),vws=r.players.get(target),as=r.state.get(ws.u);
      if(!vs||!vws||!as||as.status!=='alive'||vs.status!=='knocked'||r.teams.get(target)!==r.teams.get(ws.u))return;
      const a=ws.pres||{},b=vws.pres||{},dist=Math.hypot((a.x||0)-(b.x||0),(a.z||0)-(b.z||0));
      if(dist>4)return send(ws,{t:'err',m:'Revive ke liye teammate ke paas jao'});
      vs.reviveAt=now()+5000;vs.reviveBy=ws.u;as.reviveTarget=target;as.reviveStart=now();send(ws,{t:'reviveStarted',to:target,ms:5000});
      setTimeout(()=>{if(rooms.get(r.id)!==r||vs.status!=='knocked'||!r.players.has(target)||!r.players.has(ws.u))return;const aa=ws.pres||{},bb=vws.pres||{},actorState=r.state.get(ws.u);if(!actorState||actorState.status!=='alive'||actorState.lastDamage>(actorState.reviveStart||0)||Math.hypot((aa.x||0)-(bb.x||0),(aa.z||0)-(bb.z||0))>5)return;vs.status='alive';vs.hp=35;vs.reviveAt=0;vs.reviveBy=null;broadcast(r,{t:'revived',id:target,hp:35,by:ws.u});},5000);
      return;
    }
    case 'eliminate': {
      const r=getRoom(ws),st=r&&r.state.get(ws.u);if(!r||!st)return;
      st.status='eliminated';st.hp=0;broadcast(r,{t:'eliminated',id:ws.u});
      checkWinner(r);
      return;
    }
    case 'find': {
      const t=users[String(m.uid)];if(!t||t===me)return send(ws,{t:'found',uid:String(m.uid),n:null});
      return send(ws,{t:'found',uid:t.uid,n:t.name,on:conns.has(t.uid),fr:me.fr.includes(t.uid)});
    }
    case 'friends': return me&&send(ws,friendsOf(me));
    case 'freq': {
      const t=users[String(m.uid)];if(!me||!t||t===me||me.fr.includes(t.uid))return;
      if(me.rin.includes(t.uid)){pull(me.rin,t.uid);pull(t.rout,me.uid);me.fr.push(t.uid);t.fr.push(me.uid);}
      else{if(!me.rout.includes(t.uid))me.rout.push(t.uid);if(!t.rin.includes(me.uid))t.rin.push(me.uid);}
      save(me);save(t);pushF(me.uid);pushF(t.uid);return;
    }
    case 'facc': {
      const t=users[String(m.uid)];if(!me||!t||!me.rin.includes(t.uid))return;
      pull(me.rin,t.uid);pull(t.rout,me.uid);if(!me.fr.includes(t.uid))me.fr.push(t.uid);if(!t.fr.includes(me.uid))t.fr.push(me.uid);
      save(me);save(t);pushF(me.uid);pushF(t.uid);return;
    }
    case 'fdec': {const t=users[String(m.uid)];if(!me||!t)return;pull(me.rin,t.uid);pull(t.rout,me.uid);save(me);save(t);pushF(me.uid);pushF(t.uid);return;}
    case 'fdel': {const t=users[String(m.uid)];if(!me||!t)return;pull(me.fr,t.uid);pull(t.fr,me.uid);save(me);save(t);pushF(me.uid);pushF(t.uid);return;}
    case 'inv': {const t=users[String(m.to)],w=t&&conns.get(t.uid);if(t&&w&&me?.fr.includes(t.uid))send(w,{t:'inv',from:me.name,code:String(m.code||'').slice(0,24)});return;}
    case 'save': {
      if(!me)return;const p=m.prof||{};
      me.rp=num(p.rp,0,5000,me.rp);me.xp=num(p.xp,0,1e7,me.xp);me.matches=num(p.matches,0,1e5,me.matches);me.wins=num(p.wins,0,1e5,me.wins);
      me.gold=num(p.gold,0,1e7,me.gold);me.dia=num(p.dia,0,1e7,me.dia);me.sh=num(p.sh,0,0xffffff,me.sh);
      if(Array.isArray(p.own))me.own=p.own.slice(0,20).map(x=>num(x,0,0xffffff,0));save(me);return;
    }
    default: return;
  }
}
function login(ws,u){
  if(ws.u&&ws.u!==u.uid)logout(ws);
  removeFromQueue(ws);
  ws.u=u.uid;const old=conns.get(u.uid);if(old&&old!==ws){leaveRoom(old);send(old,{t:'err',m:'Dusre device se login hua'});old.u=null;}
  conns.set(u.uid,ws);send(ws,{t:'auth',ok:1,k:token(u),prof:prof(u)});send(ws,friendsOf(u));u.fr.forEach(pushF);
}
function logout(ws){
  if(!ws.u)return;removeFromQueue(ws);leaveRoom(ws);
  const u=users[ws.u];if(conns.get(ws.u)===ws)conns.delete(ws.u);
  ws.u=null;if(u)u.fr.forEach(pushF);
}
const server=http.createServer((q,s)=>{
  if(q.url==='/health'||q.url==='/healthz'){s.writeHead(200,{'Content-Type':'application/json'});s.end(JSON.stringify({ok:true,rooms:rooms.size,queued:queue.size}));return;}
  if(q.url==='/'){s.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'});fs.createReadStream(path.join(__dirname,'index.html')).pipe(s);return;}
  s.writeHead(404);s.end('Not found');
});
const wss=new WebSocketServer({server,maxPayload:8192});
wss.on('connection',(ws,req)=>{
  const allowed=(process.env.ALLOWED_ORIGINS||'').split(',').map(x=>x.trim()).filter(Boolean),origin=req.headers.origin;
  if(allowed.length&&origin&&!allowed.includes(origin)){ws.close(1008,'Origin not allowed');return;}
  ws.alive=true;ws.on('pong',()=>ws.alive=true);
  ws.on('message',d=>{try{handle(ws,JSON.parse(d.toString()));}catch(e){console.error('message error:',e.message);}});
  ws.on('close',()=>logout(ws));
});
setInterval(()=>{
  for(const r of rooms.values()){
    if(r.status==='countdown'){
      if(r.players.size<MIN_START){r.status='waiting';r.countdown=0;broadcast(r,{t:'countdownCancelled',players:r.players.size});publishRoom(r);continue;}
      const left=Math.max(0,Math.ceil((r.countdownAt-now())/1000));
      if(left!==r.countdown){r.countdown=left;broadcast(r,{t:'countdown',seconds:left,players:r.players.size});}
      if(left<=0)startMatch(r);
    }
    if(r.status==='playing'){
      for(const [id,st] of r.state)if(st.status==='knocked'&&now()-st.knockAt>45000){st.status='eliminated';st.hp=0;broadcast(r,{t:'eliminated',id});checkWinner(r);}
    }
  }
  for(const mode of ['br','cs'])formMatches(mode);
},250);
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping();}),25000);
load().then(()=>server.listen(PORT,()=>console.log('War Zone India multiplayer server on',PORT))).catch(e=>{console.error(e);process.exit(1);});
