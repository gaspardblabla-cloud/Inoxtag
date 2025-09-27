// Swiftalk Final CompleteUI v2
// Goal: single-file backend + UI (pure JS) with many features implemented (auth, threads, messages, upload, reactions, edit/delete, search, profiles, WebRTC signaling)

const fs = require('fs');
const path = require('path');
const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const multer = require('multer');
const { v4: uuidv4 } = require('uuid');
const sqlite3 = require('sqlite3').verbose();
const cors = require('cors');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server, path: '/ws' });

const PORT = process.env.PORT || 3000;
const UPLOADS = path.join(__dirname,'uploads');
if(!fs.existsSync(UPLOADS)) fs.mkdirSync(UPLOADS,{recursive:true});

// --- DB setup
const dbFile = path.join(__dirname,'swiftalk.db');
const db = new sqlite3.Database(dbFile);
db.serialize(()=>{
  db.run(`CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY, pseudo TEXT UNIQUE, pass TEXT, avatar TEXT, status TEXT, createdAt INTEGER
  )`);
  db.run(`CREATE TABLE IF NOT EXISTS threads (
    id TEXT PRIMARY KEY, type TEXT, name TEXT, members TEXT, createdAt INTEGER
  )`);
  db.run(`CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY, threadId TEXT, authorId TEXT, authorPseudo TEXT, text TEXT, attachment TEXT, createdAt INTEGER, edited INTEGER DEFAULT 0, deleted INTEGER DEFAULT 0, reactions TEXT
  )`);
  // ensure general thread exists
  db.get("SELECT id FROM threads WHERE id='general'", (e,row)=>{
    if(!row){
      db.run("INSERT INTO threads VALUES (?,?,?,?,?)", ['general','room','Général','[]',Date.now()]);
    }
  });
});

function hash(s){ let h=0; for(let i=0;i<s.length;i++) h=(h*31 + s.charCodeAt(i))>>>0; return h.toString(16); }

app.use(cors());
app.use(express.json({limit:'30mb'}));
app.use('/uploads', express.static(UPLOADS));

// --- multer for uploads
const upload = multer({ storage: multer.diskStorage({
  destination: (req,file,cb)=> cb(null, UPLOADS),
  filename: (req,file,cb)=> cb(null, Date.now() + '_' + file.originalname.replace(/[^a-zA-Z0-9_\-\.]/g,'_'))
})});

app.post('/api/upload', upload.single('file'), (req,res)=>{
  if(!req.file) return res.status(400).json({error:'no file'});
  res.json({ok:true, url: '/uploads/'+req.file.filename, mime: req.file.mimetype, name: req.file.originalname});
});

// --- user endpoints
app.post('/api/register', (req,res)=>{
  const {pseudo,password} = req.body||{};
  if(!pseudo||!password) return res.status(400).json({error:'need pseudo+password'});
  const id = uuidv4();
  db.run("INSERT INTO users VALUES (?,?,?,?,?,?)",[id,pseudo,hash(password),null,'online',Date.now()], function(err){
    if(err) return res.status(409).json({error:'exists'});
    res.json({ok:true, user:{id,pseudo}});
  });
});
app.post('/api/login', (req,res)=>{
  const {pseudo,password} = req.body||{};
  db.get("SELECT * FROM users WHERE pseudo=?",[pseudo], (err,row)=>{
    if(!row || row.pass !== hash(password)) return res.status(401).json({error:'invalid'});
    res.json({ok:true, user:{id:row.id,pseudo:row.pseudo,avatar:row.avatar,status:row.status}});
  });
});
app.get('/api/threads', (req,res)=>{
  db.all("SELECT id,type,name,members,createdAt FROM threads ORDER BY createdAt DESC", [], (e,rows)=> res.json({threads: rows||[]}) );
});
app.post('/api/threads', (req,res)=>{
  const {name, type, members} = req.body||{};
  if(!name) return res.status(400).json({error:'need name'});
  const id = uuidv4();
  db.run("INSERT INTO threads VALUES (?,?,?,?,?)",[id,type||'room',name, JSON.stringify(members||[]), Date.now()], err=>{
    if(err) return res.status(500).json({error:'db'});
    res.json({ok:true, thread:{id,name,type,members}});
  });
});
app.get('/api/search', (req,res)=>{
  const q = String(req.query.q||'').toLowerCase();
  db.all("SELECT * FROM messages WHERE lower(text) LIKE ? ORDER BY createdAt DESC LIMIT 200", ['%'+q+'%'], (e,rows)=> res.json({results: rows||[]}) );
});

app.post('/api/msg/edit', (req,res)=>{
  const {msgId, text, userId} = req.body||{};
  db.get("SELECT * FROM messages WHERE id=?", [msgId], (e,row)=>{
    if(!row) return res.status(404).json({error:'not found'});
    if(row.authorId !== userId) return res.status(403).json({error:'not owner'});
    db.run("UPDATE messages SET text=?, edited=1 WHERE id=?", [text, msgId], err=> res.json({ok:true}) );
  });
});
app.post('/api/msg/delete', (req,res)=>{
  const {msgId, userId} = req.body||{};
  db.get("SELECT * FROM messages WHERE id=?", [msgId], (e,row)=>{
    if(!row) return res.status(404).json({error:'not found'});
    if(row.authorId !== userId) return res.status(403).json({error:'not owner'});
    db.run("UPDATE messages SET deleted=1 WHERE id=?", [msgId], err=> res.json({ok:true}) );
  });
});

// --- simple helper to broadcast to clients in same thread
const clients = new Map(); // ws -> {userId, threadId, pseudo}
function broadcastThread(threadId, payload){
  for(const [sock, st] of clients.entries()){
    if(st.threadId === threadId && sock.readyState === WebSocket.OPEN){
      try{ sock.send(JSON.stringify(payload)); }catch(e){}
    }
  }
}

// --- WebSocket handler (messages, joins, signaling, reactions)
wss.on('connection', ws => {
  clients.set(ws, {userId:null, threadId:'general', pseudo:null});
  ws.on('message', raw => {
    let msg;
    try{ msg = JSON.parse(raw); }catch(e){ return; }
    const st = clients.get(ws);

    if(msg.type === 'AUTH'){
      // client sends {type:'AUTH', userId, pseudo}
      st.userId = msg.userId || null;
      st.pseudo = msg.pseudo || null;
      clients.set(ws, st);
      // send threads list
      db.all("SELECT id,type,name,members FROM threads ORDER BY createdAt DESC", [], (e,rows)=>{
        ws.send(JSON.stringify({type:'THREADS', threads: rows||[] }));
      });
      return;
    }

    if(msg.type === 'JOIN'){
      st.threadId = msg.threadId || 'general';
      clients.set(ws, st);
      // send history
      db.all("SELECT * FROM messages WHERE threadId=? AND deleted=0 ORDER BY createdAt ASC", [st.threadId], (e,rows)=>{
        ws.send(JSON.stringify({type:'HISTORY', threadId: st.threadId, history: rows||[] }));
      });
      return;
    }

    if(msg.type === 'MESSAGE'){
      // msg: {type:'MESSAGE', text:'', attachment:{url,mime,name}, threadId}
      const threadId = st.threadId || msg.threadId || 'general';
      const m = {
        id: uuidv4(),
        threadId,
        authorId: st.userId,
        authorPseudo: st.pseudo || 'Anon',
        text: String(msg.text||'').slice(0,2000),
        attachment: msg.attachment ? JSON.stringify(msg.attachment) : null,
        createdAt: Date.now(),
        edited: 0,
        deleted: 0,
        reactions: JSON.stringify({})
      };
      db.run("INSERT INTO messages VALUES (?,?,?,?,?,?,?,?,?,?)",
        [m.id, m.threadId, m.authorId, m.authorPseudo, m.text, m.attachment, m.createdAt, m.edited, m.deleted, m.reactions],
        err => {
          if(err) return;
          broadcastThread(m.threadId, {type:'MESSAGE', message: m});
        }
      );
      return;
    }

    if(msg.type === 'REACTION'){
      // msg: {type:'REACTION', msgId, reaction}
      db.get("SELECT * FROM messages WHERE id=?", [msg.msgId], (e,row)=>{
        if(!row) return;
        let reactions = {};
        try{ reactions = JSON.parse(row.reactions || '{}'); }catch(e){ reactions = {}; }
        reactions[msg.reaction] = (reactions[msg.reaction]||0)+1;
        db.run("UPDATE messages SET reactions=? WHERE id=?", [JSON.stringify(reactions), msg.msgId], err=>{
          // notify thread members
          broadcastThread(row.threadId, {type:'REACTION', msgId: msg.msgId, reactions});
        });
      });
      return;
    }

    if(msg.type === 'SIGNAL'){
      // WebRTC signaling forwarding: {to:targetId, from:st.userId, data}
      // We'll broadcast to all clients with matching userId == to
      for(const [sock, s2] of clients.entries()){
        if(s2.userId === msg.to && sock.readyState === WebSocket.OPEN){
          try{ sock.send(JSON.stringify({type:'SIGNAL', from: st.userId, data: msg.data})); }catch(e){}
        }
      }
      return;
    }
  });

  ws.on('close', ()=>{
    clients.delete(ws);
  });
});

// --- Serve index html shell and app.js (pure JS UI)
app.get('/', (req,res)=>{
  res.type('html').send(`<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Swiftalk</title></head><body><div id="root"></div><script src="/app.js"></script></body></html>`);
});

app.get('/app.js', (req,res)=>{
  res.type('application/javascript').send(`(function(){
// Swiftalk UI (pure JS) - fairly complete
const create=(tag,props,children)=>{ const el=document.createElement(tag); if(props) Object.keys(props).forEach(k=>{ if(k==='class') el.className=props[k]; else if(k==='html') el.innerHTML=props[k]; else el.setAttribute(k,props[k]); }); if(children) children.forEach(c=>el.appendChild(c)); return el; };
// inject styles
const css= \`
:root{--bg:#0b1025;--panel:#0f1634;--accent:#3b82f6;--muted:#9fb0dc;--bubbleme:#dff8ff;--bubbleyou:#182042}
*{box-sizing:border-box}body{margin:0;font-family:-apple-system,Segoe UI,Roboto,Helvetica,Arial,sans-serif;background:var(--bg);color:#fff}
#app{display:flex;height:100vh;overflow:hidden}
.sidebar{width:320px;background:linear-gradient(180deg,var(--panel),#07102a);border-right:1px solid rgba(255,255,255,.04);display:flex;flex-direction:column}
.sb-head{padding:12px;display:flex;align-items:center;justify-content:space-between}
.sb-list{overflow:auto;flex:1;padding:8px}
.thread-item{padding:10px;border-radius:10px;margin-bottom:8px;background:rgba(255,255,255,.02);cursor:pointer;display:flex;align-items:center;gap:10px}
.thread-item .dot{margin-left:auto;background:#ff4d4f;width:10px;height:10px;border-radius:50%;display:none}
.chat{flex:1;display:flex;flex-direction:column}
.top{padding:12px;border-bottom:1px solid rgba(255,255,255,.04);display:flex;align-items:center;justify-content:space-between}
.messages{flex:1;overflow:auto;padding:16px;display:flex;flex-direction:column;gap:10px;background:linear-gradient(180deg,transparent,rgba(0,0,0,.05))}
.msg{max-width:72%;padding:10px 14px;border-radius:16px;word-wrap:break-word;position:relative}
.msg.me{align-self:flex-end;background:var(--bubbleme);color:#000}
.msg.you{align-self:flex-start;background:var(--bubbleyou);color:#fff}
.msg .meta{font-size:11px;opacity:.6;margin-top:6px}
.composer{display:flex;align-items:center;padding:10px;border-top:1px solid rgba(255,255,255,.03);gap:8px;background:linear-gradient(180deg,#07102a,var(--panel))}
.input{flex:1;padding:10px;border-radius:20px;border:1px solid rgba(255,255,255,.04);background:transparent;color:inherit}
.btn{padding:8px 10px;border-radius:10px;border:none;background:var(--accent);color:#fff;cursor:pointer}
.small{padding:6px;border-radius:8px;background:rgba(255,255,255,.03);border:1px solid rgba(255,255,255,.04);cursor:pointer}
.reactions{display:flex;gap:6px;margin-top:6px}\`;
var s = document.createElement('style'); s.textContent=css; document.head.appendChild(s);

// build layout
var root=document.getElementById('root');
var app=document.createElement('div'); app.id='app'; root.appendChild(app);
var sidebar=create('div',{class:'sidebar'});
var sbhead=create('div',{class:'sb-head'}); sidebar.appendChild(sbhead);
sbhead.appendChild(create('div',{html:'<strong>Swiftalk</strong>'}));
var btnNew=create('button',{class:'small'},[]); btnNew.textContent='Nouveau salon'; sbhead.appendChild(btnNew);
var sbList=create('div',{class:'sb-list'}); sidebar.appendChild(sbList);
app.appendChild(sidebar);

var chat=create('div',{class:'chat'});
var top=create('div',{class:'top'}); chat.appendChild(top);
top.appendChild(create('div',{html:'<strong id=threadTitle>Général</strong>'}));
var settingsBtn=create('button',{class:'small'}); settingsBtn.textContent='⚙'; top.appendChild(settingsBtn);

var messages=document.createElement('div'); messages.className='messages'; chat.appendChild(messages);

var composer=create('div',{class:'composer'});
var attachInput=create('input',{type:'file',id:'attachInput'}); attachInput.style.display='none'; attachInput.accept='image/*,video/*,audio/*,application/pdf,application/msword,application/vnd.openxmlformats-officedocument.wordprocessingml.document';
composer.appendChild(attachInput);

var btnAttach=create('button',{class:'small'}); btnAttach.textContent='📎'; composer.appendChild(btnAttach);
var btnCam=create('button',{class:'small'}); btnCam.textContent='📷'; composer.appendChild(btnCam);
var input=create('input',{class:'input',id:'msgInput',placeholder:'Message...'}); composer.appendChild(input);
var btnSend=create('button',{class:'btn'}); btnSend.textContent='Envoyer'; composer.appendChild(btnSend);
chat.appendChild(composer);
app.appendChild(chat);

// state
var user=null;
var ws=null;
var currentThread='general';
var threadsCache={};
var unread={};

function fmtTime(ts){ var d=new Date(ts); return d.toLocaleTimeString(); }

function renderThreads(list){
  sbList.innerHTML='';
  list.forEach(t=>{
    threadsCache[t.id]=t;
    var it=create('div',{class:'thread-item',id:'thread-'+t.id});
    it.innerHTML='<div style="width:36px;height:36px;border-radius:8px;background:rgba(255,255,255,.04);display:grid;place-items:center">'+(t.name[0]||'#')+'</div><div><div style="font-weight:800">'+t.name+'</div><div style="opacity:.6;font-size:12px">'+(t.type||'room')+'</div></div><div class="dot" id="dot-'+t.id+'"></div>';
    it.onclick=function(){ joinThread(t.id); };
    sbList.appendChild(it);
  });
}

function renderMessage(m){
  if(m.deleted){ return; }
  var el=create('div',{class:'msg '+(user && m.authorId===user.id ? 'me':'you'), id:'msg-'+m.id});
  el.innerHTML='';
  var author=document.createElement('div'); author.style.fontWeight='700'; author.textContent=m.authorPseudo; el.appendChild(author);
  if(m.text) el.appendChild(create('div',{html: m.text}));
  if(m.attachment){
    try{
      var att = typeof m.attachment === 'string' ? JSON.parse(m.attachment) : m.attachment;
      if(att && att.url){
        if(att.mime && att.mime.startsWith('image/')){
          var img=create('img'); img.src=att.url; img.style.maxWidth='280px'; el.appendChild(img);
        } else if(att.mime && att.mime.startsWith('video/')){
          var v=create('video'); v.controls=true; v.src=att.url; v.style.maxWidth='300px'; el.appendChild(v);
        } else if(att.mime && att.mime.startsWith('audio/')){
          var a=create('audio'); a.controls=true; a.src=att.url; el.appendChild(a);
        } else {
          var link=create('a',{href:att.url}); link.textContent=att.name || att.url; el.appendChild(link);
        }
      }
    }catch(e){}
  }
  var meta=create('div',{class:'meta'}); meta.textContent=fmtTime(m.createdAt) + (m.edited ? ' • modifié':'');
  el.appendChild(meta);

  // reactions area
  var reactBar=create('div',{class:'reactions'});
  ['❤️','👍','😂','😮'].forEach(r=>{
    var b=create('button',{class:'small'}); b.textContent=r; b.onclick=function(ev){
      ev.stopPropagation();
      if(ws && ws.readyState===1) ws.send(JSON.stringify({type:'REACTION', msgId:m.id, reaction:r}));
    };
    reactBar.appendChild(b);
  });
  el.appendChild(reactBar);

  messages.appendChild(el);
  messages.scrollTop=messages.scrollHeight;
}

function joinThread(id){
  currentThread=id;
  document.getElementById('threadTitle').textContent = (threadsCache[id] && threadsCache[id].name) || id;
  messages.innerHTML='';
  if(ws && ws.readyState===1) ws.send(JSON.stringify({type:'JOIN', threadId: id}));
  unread[id]=0; var d=document.getElementById('dot-'+id); if(d) d.style.display='none';
}

// attach handlers
btnAttach.onclick = ()=> attachInput.click();
attachInput.onchange = async function(){
  if(this.files && this.files[0]){
    var f = this.files[0];
    var fd = new FormData(); fd.append('file', f);
    var res = await fetch('/api/upload', {method:'POST', body: fd}).then(r=>r.json());
    if(res.ok && ws && ws.readyState===1){
      ws.send(JSON.stringify({type:'MESSAGE', text:'', attachment: res}));
    }
  }
};

btnSend.onclick = function(){
  var text = input.value.trim();
  if(!text) return;
  if(ws && ws.readyState===1){
    ws.send(JSON.stringify({type:'MESSAGE', text: text}));
    input.value='';
  } else {
    // local add (offline)
    var m={id:'local-'+Date.now(), threadId:currentThread, authorId:user?user.id:null, authorPseudo:user?user.pseudo:'Moi', text:text, createdAt:Date.now()};
    renderMessage(m);
  }
};

btnNew.onclick = async function(){
  var name = prompt('Nom du salon?');
  if(!name) return;
  var r = await fetch('/api/threads',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name})}).then(r=>r.json());
  if(r.ok){
    // reload threads
    ws.send(JSON.stringify({type:'GET_THREADS'}));
  } else alert('Erreur création salon');
};

// connect WS and auth via prompts
async function start(){
  var login = confirm('OK = connexion, Annuler = création');
  var pseudo = prompt('Pseudo ?');
  if(!pseudo) return start();
  var pass = prompt('Mot de passe ?');
  if(!pass) return start();
  if(login){
    var res = await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({pseudo,password:pass})}).then(r=>r.json());
    if(!res.ok){ alert(res.error||'err'); return start(); }
    user = res.user;
  } else {
    var res = await fetch('/api/register',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({pseudo,password:pass})}).then(r=>r.json());
    if(!res.ok){ alert(res.error||'err'); return start(); }
    user = res.user;
  }

  // connect ws
  ws = new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/ws');
  ws.onopen = function(){
    ws.send(JSON.stringify({type:'AUTH', userId:user.id, pseudo:user.pseudo}));
  };
  ws.onmessage = function(e){
    var msg = JSON.parse(e.data);
    if(msg.type==='THREADS'){ renderThreads(msg.threads); if(!threadsCache['general']) joinThread('general'); }
    if(msg.type==='HISTORY'){ messages.innerHTML=''; (msg.history||[]).forEach(renderMessage); }
    if(msg.type==='MESSAGE'){ renderMessage(msg.message); if(msg.message.threadId !== currentThread){ unread[msg.message.threadId] = (unread[msg.message.threadId]||0)+1; var dot=document.getElementById('dot-'+msg.message.threadId); if(dot) dot.style.display='block'; var burgerDot = document.querySelector('.sb-head .dot-global'); if(burgerDot) burgerDot.style.display='block'; } }
    if(msg.type==='REACTION'){ // update a message reactions visually by reloading history for simplicity
      if(msg.msgId && msg.reactions){
        // naive: reload thread to get updated reactions
        if(msg.threadId === currentThread){
          ws.send(JSON.stringify({type:'JOIN', threadId: currentThread}));
        }
      }
    }
  };
  ws.onclose = function(){ console.log('ws closed'); };

  // request threads list
  setTimeout(()=>{ if(ws && ws.readyState===1) ws.send(JSON.stringify({type:'GET_THREADS'})); }, 300);
}

start();

})();`);
});

// start server
server.listen(PORT, ()=>{
  console.log('Swiftalk Final CompleteUI v2 running at http://localhost:'+PORT);
});
