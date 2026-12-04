// Ranking global — módulo para o servidor WebSocket existente.
// Uso (1 linha, depois de criar o `wss`):  require('./ranking-server')(wss);
const fs=require('fs'),path=require('path');
const FILE=process.env.RANKING_FILE||path.join(__dirname,'ranking.json');
module.exports=function attachRanking(wss){
  const E=new Map();let dirty=1,sorted=[],wt=0,bt=0;
  try{for(const e of JSON.parse(fs.readFileSync(FILE,'utf8')))E.set(e.uid,e)}catch(e){}
  const cl=(v,a,b)=>Math.max(a,Math.min(b,v|0));
  const order=()=>{if(dirty){sorted=[...E.values()].sort((a,b)=>b.tro-a.tro||b.w-a.w||b.lv-a.lv||a.t-b.t);dirty=0}return sorted};
  const save=()=>{clearTimeout(wt);wt=setTimeout(()=>fs.writeFile(FILE,JSON.stringify([...E.values()]),()=>{}),1500)};
  const pub=(e,p,me)=>({p,n:e.n,skin:e.skin,tro:e.tro,lv:e.lv,w:e.w,m:me?1:0});
  function listFor(uid){const o=order(),top=o.slice(0,50).map((e,i)=>pub(e,i+1,e.uid===uid));const i=o.findIndex(e=>e.uid===uid);
    return{t:'rk_list',top,me:i>=0?pub(o[i],i+1,1):null,total:o.length}}
  function push(){clearTimeout(bt);bt=setTimeout(()=>{for(const c of wss.clients)if(c.readyState===1&&c._rkSub)try{c.send(JSON.stringify(listFor(c._rkUid)))}catch(e){}},500)}
  wss.on('connection',ws=>{ws.on('message',raw=>{let m;try{m=JSON.parse(raw.toString())}catch(e){return}
    if(!m||typeof m.t!=='string'||m.t.indexOf('rk_')!==0||typeof m.uid!=='string'&&m.t!=='rk_unsub')return;
    if(m.t==='rk_unsub'){ws._rkSub=0;return}
    const uid=String(m.uid).slice(0,40);
    if(m.t==='rk_get'){ws._rkUid=uid;ws._rkSub=m.sub?1:0;ws.send(JSON.stringify(listFor(uid)));return}
    if(m.t==='rk_up'){const now=Date.now();if(ws._rkT&&now-ws._rkT<2000)return;ws._rkT=now;ws._rkUid=uid;
      const old=E.get(uid);E.set(uid,{uid,n:String(m.n||'Jogador').replace(/[<>]/g,'').slice(0,12)||'Jogador',skin:cl(m.skin,0,60),tro:cl(m.tro,0,99999),lv:cl(m.lv,1,10),w:cl(m.w,0,99999),g:cl(m.g,0,99999),t:old?old.t:now});
      dirty=1;save();push()}
  })});
};
