const isISIN = id => /^(?:[A-Z]{2}[A-Z0-9]{9}[0-9]|N[0-9]{4,6})$/.test(id);
function stable(x) {
  if (!x || typeof x !== 'object') return JSON.stringify(x);
  if (Array.isArray(x)) return '['+x.map(stable).join(',')+']';
  return '{'+Object.keys(x).sort().map(k=>JSON.stringify(k)+':'+stable(x[k])).join(',')+'}';
}
const same = (a,b) => a===b || stable(a)===stable(b);
const byISIN = x => new Map(Object.entries(x??{}).filter(([id])=>isISIN(id)));
function addConflict(conflicts,category,id,local,remote) {
  const versions=[local??null,remote??null];
  const exists=conflicts.some(c=>c.id===id&&c.category===category&&
    ((same(versions[0],c.versions[0])&&same(versions[1],c.versions[1]))||
     (same(versions[0],c.versions[1])&&same(versions[1],c.versions[0]))));
  if(!exists) conflicts.push({category,id,versions});
}
export function mergeRadar(base={},local={},remote={}) {
  const data={favorites:{},notes:{},funds:{},conflicts:[]};
  for(const entry of [...(remote.conflicts??[]),...(local.conflicts??[])])
    if(isISIN(entry.id)&&['notes','funds'].includes(entry.category)&&entry.versions?.length===2)
      addConflict(data.conflicts,entry.category,entry.id,...entry.versions);
  for(const category of ['favorites','notes','funds']){
    const b=byISIN(base[category]),l=byISIN(local[category]),r=byISIN(remote[category]);
    for(const id of new Set([...b.keys(),...l.keys(),...r.keys()])){
      const before=b.get(id),lv=l.get(id),rv=r.get(id);
      const localChanged=!same(before,lv),remoteChanged=!same(before,rv);
      const conflict=localChanged&&remoteChanged&&!same(lv,rv);
      if(conflict&&category!=='favorites')addConflict(data.conflicts,category,id,lv,rv);
      const selected=conflict?(rv??lv):localChanged?lv:rv;
      if(selected!==undefined)data[category][id]=selected;
    }
  }
  return data;
}
// Non-destructive synchronisation. A store must acknowledge a compare-and-swap
// for the exact revision read, returning false on a race and throwing on error.
export async function mergeAndCommit({base,local,read,compareAndSwap,maxAttempts=4}){
  for(let i=0;i<maxAttempts;i++){
    const current=await read();
    const data=mergeRadar(base,local,current.data??{});
    if(same(data,current.data)) return {data,revision:current.revision};
    const ack=await compareAndSwap(current.revision,data);
    if(ack!==false && ack?.revision!=null)return {data,revision:ack.revision};
    if(ack!==false)throw Error('No se confirmó la escritura.');
  }
  throw Error('Hay cambios simultáneos. Los datos locales no se han modificado.');
}

export function createTransport({origin,key,fetcher=fetch}){
  const base=new URL(origin);
  if(base.protocol!=='https:'||!base.hostname.endsWith('.supabase.co')||base.pathname!=='/'||base.username||base.password||base.port)
    throw Error('Origen de sincronización no válido.');
  if(!/^sb_publishable_[A-Za-z0-9_-]+$/.test(key))
    throw Error('Se requiere una clave pública de Supabase.');
  async function call(path,{method='GET',token,body,prefer,conflictAllowed=false}={}){
    const headers={apikey:key,'Content-Type':'application/json'};
    if(token)headers.Authorization='Bearer '+token;
    if(prefer)headers.Prefer=prefer;
    const resp=await fetcher(new URL(path,base),{method,headers,
      body:body===undefined?undefined:JSON.stringify(body),cache:'no-store',credentials:'omit',
      redirect:'error',referrerPolicy:'no-referrer',signal:AbortSignal.timeout(12000)});
    if(conflictAllowed&&resp.status===409)return false;
    if(!resp.ok){const err=Error('Supabase ha devuelto un error ('+resp.status+').');err.status=resp.status;throw err;}
    return resp.status===204?null:await resp.json();
  }
  const who=s=>{if(!s?.access_token||!s?.user?.id||!s?.refresh_token)throw Error('Sesión incompleta.');return s;};
  const identity=s=>{
    if(!s?.access_token||!/^[a-f0-9-]{36}$/i.test(s?.user?.id??''))throw Error('Falta iniciar sesión.');
    return s.user.id;
  };
  return {
    sendRecovery(email,redirect){
      const target=new URL(redirect);
      if(target.protocol!=='https:'||target.hash||target.search)throw Error('Destino inválido.');
      return call('/auth/v1/recover?redirect_to='+encodeURIComponent(target.href),{method:'POST',body:{email}});
    },
    async signIn(email,password){return who(await call('/auth/v1/token?grant_type=password',{method:'POST',body:{email,password}}));},
    async recoverSession(access_token,refresh_token,expires_at){
      const user=await call('/auth/v1/user',{token:access_token});
      return who({user,access_token,refresh_token,expires_at});
    },
    async updatePassword(session,password){
      identity(session);
      return call('/auth/v1/user',{method:'PUT',token:session.access_token,body:{password}});
    },
    async refresh(refresh_token){return who(await call('/auth/v1/token?grant_type=refresh_token',{method:'POST',body:{refresh_token}}));},
    forSession(session){
      const id=identity(session),token=session.access_token;
      const filter='user_id=eq.'+encodeURIComponent(id);
      return {
        async read(){
          const rows=await call('/rest/v1/radar_data?select=data,updated_at&'+filter,{token});
          if(!Array.isArray(rows)||rows.length>1)throw Error('Respuesta inesperada al abrir tus datos.');
          return rows[0]?{data:rows[0].data,revision:rows[0].updated_at}:{data:null,revision:null};
        },
        async compareAndSwap(old,data){
          // Keep unrelated fields untouched by publishing a separate versioned key.
          const stamp=new Date(Math.max(Date.now(),(Date.parse(old)||0)+1)).toISOString();
          const pref={token,prefer:'return=representation',conflictAllowed:true};
          const rows=old===null
            ?await call('/rest/v1/radar_data?select=updated_at',{...pref,method:'POST',body:{user_id:id,data,updated_at:stamp}})
            :await call('/rest/v1/radar_data?'+filter+'&updated_at=eq.'+encodeURIComponent(old)+'&select=updated_at',
              {...pref,method:'PATCH',body:{data,updated_at:stamp}});
          if(rows===false||(Array.isArray(rows)&&!rows.length))return false;
          if(!rows?.[0]?.updated_at)throw Error('El servidor no ha confirmado el guardado.');
          return {revision:rows[0].updated_at};
        }
      };
    }
  };
}


export const NS='radarSyncV1';
export function makeSyncEngine({api, storage, snapshot, apply, clock=()=>new Date()}){
  let pending;
  return {sync(session) {
    if(pending)return pending;
    const task = async()=>{
      const local=snapshot(), fingerprint=JSON.stringify(local);
      const account=session.user.id;
      const baseKey='radar-sync-base-v1:'+account;
      const previous=JSON.parse(storage.getItem(baseKey)||'{}');
      const backup='radar-sync-first-backup-v1:'+account;
      if(!storage.getItem(backup))storage.setItem(backup,JSON.stringify({date:clock().toISOString(),data:local}));
      const channel=api.forSession(session);
      let envelope;
      const result=await mergeAndCommit({
        base:previous,local,
        read:async()=>{
          const row=await channel.read();
          if(row.data!==null && (typeof row.data!=='object'||Array.isArray(row.data))) throw Error('La copia del servidor no tiene el formato esperado.');
          envelope=row.data??{};
          return {revision:row.revision,data:envelope[NS]??null};
        },
        compareAndSwap:(revision,data)=>channel.compareAndSwap(revision,{...envelope,[NS]:data})
      });
      // If the user made another edit in flight, leave it in place. At the next
      // run, only this device's just-acknowledged snapshot is its base.
      if(JSON.stringify(snapshot())!==fingerprint){storage.setItem(baseKey,fingerprint);return {applied:false,again:true};}
      const rollback='radar-sync-last-backup-v1:'+account;
      storage.setItem(rollback,JSON.stringify({date:clock().toISOString(),data:local}));
      apply(result.data);
      storage.setItem(baseKey,JSON.stringify(result.data));
      return {applied:true,conflicts:result.data.conflicts??[]};
    };
    pending=task().finally(()=>{pending=undefined;});
    return pending;
  }};
}


export function initRadarSync({config,adapter,slot,storage=localStorage}){
  if(!config?.key||!slot)return;
  const {origin,key}=config, api=createTransport({origin,key});
  const engine=makeSyncEngine({api, storage,...adapter});
  const sessionKey='radar-sync-session-v1', enabledKey='radar-sync-enabled-v1';
  const add=(parent,tag,text)=>{
    const n=document.createElement(tag);if(text)n.textContent=text;parent.append(n);return n;
  };
  const button=(parent,text,action)=>{
    const b=add(parent,'button',text);b.type='button';b.addEventListener('click',action);return b;
  };
  const dialog=add(document.body,'dialog');
  add(dialog,'h2','Sincronización privada');
  add(dialog,'p','Usa el mismo correo en el iPhone y el PC. La primera sincronización guarda una copia local.');
  const auth=add(dialog,'section');
  const label=add(auth,'label','Correo de Radar Fons ');
  const email=add(label,'input');email.type='email';email.autocomplete='email';email.required=true;
  const pw=add(add(auth,'label',' Contraseña de Radar Fons '),'input');
  pw.autocomplete='current-password';pw.type='password';
  const reset=add(dialog,'section');reset.hidden=true;
  const newPassword=add(add(reset,'label',' Crea una contraseña para Radar Fons '),'input');
  newPassword.autocomplete='new-password';newPassword.type='password';
  const account=add(dialog,'section');
  const indicator=add(dialog,'p');indicator.setAttribute('role','status');
  const details=add(dialog,'details');details.hidden=true;
  add(details,'summary','Versiones distintas conservadas');
  const list=add(details,'ul');
  let session, recovery, timer, occupied=false;
  const boundKey='radar-sync-bound-account-v1';
  const hash=new URLSearchParams(location.hash.slice(1));
  if(hash.get('type')==='recovery'&&hash.get('access_token')&&hash.get('refresh_token')){
    recovery={access:hash.get('access_token'),refresh:hash.get('refresh_token'),expires:Number(hash.get('expires_at'))};
    history.replaceState(null,'',location.pathname+location.search);
  }
  
  try {session=JSON.parse(storage.getItem(sessionKey));}catch{}
  const tokenPresent=()=>!!session?.access_token;
  const update=()=>{reset.hidden=!recovery;auth.hidden=!!recovery||tokenPresent();account.hidden=!!recovery||!tokenPresent();};
  const saveSession=s=>{session=s;if(s)storage.setItem(sessionKey,JSON.stringify(s));else storage.removeItem(sessionKey);update();};
  const showError=e=>{
    if(e?.status===429)indicator.textContent='Demasiados intentos. Espera al menos un minuto.';
    else if(e?.status===401||e?.status===403)indicator.textContent='No se ha podido confirmar la sesión o sus permisos.';
    else indicator.textContent='No se ha completado la operación. Tus datos locales no se han borrado.';
  };
  const perform=async(action)=>{
    if(occupied)return false;occupied=true;dialog.setAttribute('aria-busy','true');
    try{await action();return true;}catch(e){showError(e);return false;}finally{occupied=false;dialog.removeAttribute('aria-busy');}
  };
  async function sync(){
    if(!tokenPresent()||!navigator.onLine)return;
    const ok=await perform(async()=>{
      if(Date.now()>Number(session.expires_at??0)*1000-60000)saveSession(await api.refresh(session.refresh_token));
      const result=await engine.sync(session);
      if(result.again){changed();return;}
      indicator.textContent='Sincronizado a las '+new Date().toLocaleTimeString('es-ES',{hour:'2-digit',minute:'2-digit'});
      list.replaceChildren();details.hidden=!result.conflicts.length;
      for(const value of result.conflicts){
        const row=add(list,'li',value.id+' · '+(value.category==='notes'?'Nota':'Ficha'));
        for(const v of value.versions)add(row,'p',typeof v==='string'?v:v===null?'(sin contenido)':JSON.stringify(v));
      }
    });
    return ok;
  }
  const enabled=()=>tokenPresent()&&storage.getItem(enabledKey)===session.user.id;
  function changed(){
    clearTimeout(timer);
    if(enabled())timer=setTimeout(sync,900);
  }
  const accept=s=>{
    const bound=storage.getItem(boundKey);
    if(bound&&bound!==s.user.id)throw Error('Este dispositivo usa otra cuenta para Radar Fons.');
    saveSession(s);
  };
  button(auth,'Entrar',()=>perform(async()=>{
    if(!email.reportValidity()||!pw.value)return;
    const secret=pw.value;pw.value='';
    accept(await api.signIn(email.value.trim(),secret));
    indicator.textContent='Sesión iniciada. Pulsa «Combinar y sincronizar» para activar este dispositivo.';
  }));
  button(auth,'Crear o restablecer contraseña',()=>perform(async()=>{
    if(!email.reportValidity())return;
    await api.sendRecovery(email.value.trim(),config.callback);
    indicator.textContent='Si el correo está registrado, recibirás un enlace para crear tu contraseña.';
  }));
  button(reset,'Guardar contraseña',()=>perform(async()=>{
    const password=newPassword.value;
    if(password.length<12){indicator.textContent='Usa al menos 12 caracteres.';return;}
    const r=await api.recoverSession(recovery.access,recovery.refresh,recovery.expires);
    const bound=storage.getItem(boundKey);
    if(bound&&bound!==r.user.id)throw Error('Este dispositivo usa otra cuenta.');
    await api.updatePassword(r,password);
    recovery=null;newPassword.value='';update();
    indicator.textContent='Contraseña guardada. Ya puedes entrar con ella en el iPhone y el PC.';
  }));
  button(account,'Combinar y sincronizar',async()=>{
    if(!tokenPresent()||occupied||!navigator.onLine)return;
    storage.setItem(boundKey,session.user.id);
    storage.setItem(enabledKey,session.user.id);
    if(!await sync())storage.removeItem(enabledKey);
  });
  button(account,'Desactivar en este dispositivo',()=>{
    if(occupied)return;
    clearTimeout(timer);storage.removeItem(enabledKey);saveSession(null);details.hidden=true;
    indicator.textContent='Sincronización desactivada aquí. Tus datos siguen en este dispositivo.';
  });
  button(dialog,'Cerrar',()=>dialog.close());
  button(slot,'Sincronización',()=>{update();dialog.showModal();});
  addEventListener('online',changed);
  document.addEventListener('visibilitychange',()=>{if(!document.hidden)changed();});
  setInterval(()=>{if(!document.hidden&&enabled())void sync();},90000);
  if(recovery){update();dialog.showModal();}
  if(enabled()&&!recovery)changed();
  update();
  return {changed};
}
