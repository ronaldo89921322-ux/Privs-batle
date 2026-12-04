// Sistema de amigos — módulo para o servidor WebSocket existente.
// Uso (1 linha, depois de criar o `wss`):  require('./friends-server')(wss);
const fs=require('fs'),path=require('path'),crypto=require('crypto');
const FILE=process.env.FRIENDS_FILE||path.join(__dirname,'friends.json');
module.exports=function attachFriends(wss){
  const U=new Map(),P=new Map(),C=new Map();let wt=0;   // uid->rec, pid->rec, uid->Set(ws)
  const pidOf=u=>crypto.createHash('sha1').update('bpfr'+u).digest('hex').slice(0,12);
  try{for(const r of JSON.parse(fs.readFileSync(FILE,'utf8'))){U.set(r.uid,r);P.set(r.pid,r)}}catch(e){}
  const save=()=>{clearTimeout(wt);wt=setTimeout(()=>fs.writeFile(FILE,JSON.stringify([...U.values()]),()=>{}),1500)};
  const cl=(v,a,b)=>Math.max(a,Math.min(b,v|0));
  const clean=s=>String(s||'Jogador').replace(/[<>]/g,'').trim().slice(0,12)||'Jogador';
  const pub=r=>({id:r.pid,n:r.n,skin:r.skin,lv:r.lv,tro:r.tro,w:r.w,g:r.g});
  const on=r=>{const s=C.get(r.uid);return s&&s.size>0?1:0};
  const out=(r,o)=>{const s=C.get(r.uid);if(!s)return;const d=JSON.stringify(o);for(const w of s)if(w.readyState===1)try{w.send(d)}catch(e){}};
  const get=ids=>ids.map(i=>P.get(i)).filter(Boolean);
  const state=r=>({t:'fr_state',friends:get(r.fr).map(f=>({...pub(f),on:on(f)})),inc:get(r.inc).map(pub),out:get(r.out).map(pub)});
  const push=r=>out(r,state(r));
  const pushFriends=r=>{for(const f of get(r.fr))push(f)};
  const rm=(a,id)=>{const i=a.indexOf(id);if(i>=0)a.splice(i,1)};
  const rel=(me,o)=>o.pid===me.pid?'me':me.fr.includes(o.pid)?'friend':me.out.includes(o.pid)?'out':me.inc.includes(o.pid)?'in':'none';
  wss.on('connection',ws=>{
    ws._fq=[];
    ws.on('close',()=>{const u=ws._fu;if(!u)return;const s=C.get(u);if(s){s.delete(ws);if(!s.size){C.delete(u);const r=U.get(u);if(r)pushFriends(r)}}});
    ws.on('message',raw=>{let m;try{m=JSON.parse(raw.toString())}catch(e){return}
      if(!m||typeof m.t!=='string'||m.t.indexOf('fr_')!==0)return;
      const now=Date.now();ws._fq=ws._fq.filter(t=>now-t<10000);if(ws._fq.length>=30)return;ws._fq.push(now);
      if(m.t==='fr_hi'){const uid=String(m.uid||'');if(uid.length<8||uid.length>60)return;
        let r=U.get(uid);if(!r){r={uid,pid:pidOf(uid),fr:[],inc:[],out:[]};U.set(uid,r);P.set(r.pid,r)}
        r.n=clean(m.n);r.skin=cl(m.skin,0,60);r.lv=cl(m.lv,1,10);r.tro=cl(m.tro,0,99999);r.w=cl(m.w,0,99999);r.g=cl(m.g,0,99999);
        if(ws._fu&&ws._fu!==uid){const o=C.get(ws._fu);if(o)o.delete(ws)}
        ws._fu=uid;if(!C.has(uid))C.set(uid,new Set());C.get(uid).add(ws);save();push(r);pushFriends(r);return}
      const me=ws._fu&&U.get(ws._fu);if(!me)return;
      const T=id=>typeof id==='string'?P.get(id):null;
      switch(m.t){
        case'fr_get':push(me);break;
        case'fr_search':{const q=String(m.q||'').trim().toLowerCase().slice(0,12);if(q.length<2){out(me,{t:'fr_res',q,list:[]});break}
          const list=[];for(const o of U.values()){if(o.pid===me.pid||!o.n||o.n.toLowerCase().indexOf(q)<0)continue;list.push({...pub(o),on:on(o),rel:rel(me,o)});if(list.length>=20)break}
          out(me,{t:'fr_res',q,list});break}
        case'fr_add':{const o=T(m.to);if(!o||o===me||me.fr.includes(o.pid)||me.out.includes(o.pid))break;
          if(me.fr.length>=100||o.fr.length>=100||o.inc.length>=50)break;
          if(me.inc.includes(o.pid)){rm(me.inc,o.pid);rm(o.out,me.pid);me.fr.push(o.pid);o.fr.push(me.pid);out(o,{t:'fr_note',k:'acc',from:pub(me)})}
          else{me.out.push(o.pid);o.inc.push(me.pid);out(o,{t:'fr_note',k:'req',from:pub(me)})}
          save();push(me);push(o);break}
        case'fr_acc':{const o=T(m.from);if(!o||!me.inc.includes(o.pid))break;rm(me.inc,o.pid);rm(o.out,me.pid);
          if(!me.fr.includes(o.pid)&&me.fr.length<100&&o.fr.length<100){me.fr.push(o.pid);o.fr.push(me.pid)}
          out(o,{t:'fr_note',k:'acc',from:pub(me)});save();push(me);push(o);break}
        case'fr_dec':{const o=T(m.from);if(!o)break;rm(me.inc,o.pid);rm(o.out,me.pid);save();push(me);push(o);break}
        case'fr_rem':{const o=T(m.id);if(!o)break;rm(me.fr,o.pid);rm(o.fr,me.pid);save();push(me);push(o);break}
        case'fr_inv':{const o=T(m.to);if(!o||!me.fr.includes(o.pid))break;
          if(!on(o)){out(me,{t:'fr_note',k:'invfail',from:pub(o)});break}
          out(o,{t:'fr_note',k:'inv',from:pub(me),m:cl(m.m,0,9)});break}
        case'fr_invr':{const o=T(m.to);if(!o||!me.fr.includes(o.pid))break;out(o,{t:'fr_note',k:m.ok?'invok':'invno',from:pub(me)});break}
        case'fr_prof':{const o=T(m.id);if(!o)break;out(me,{t:'fr_prof',p:{...pub(o),on:on(o),rel:rel(me,o)}});break}
      }
    });
  });
};
