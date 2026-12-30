// Never substitute a recording when the connected service is down.
let frame, paused = false, loading = false, lastTick = null, lastChange = Date.now();
const hosted = document.documentElement.dataset.source;
let recording, inputs, replay=false;
if(hosted!=='postgres'){
  const toggle=document.createElement('button');
  toggle.textContent='October replay';
  $('strip').insertBefore(toggle,$('pause'));
  toggle.onclick=()=>{
    replay=!replay;
    paused=false; frame=null; lastTick=null;
    toggle.textContent=replay?'Live simulator':'October replay';
    $('pause').textContent='Pause';
    tab=6;render();refresh();
  };
}
async function getJSON(path) {
  const response = await fetch(path, {cache:'no-store',signal:AbortSignal.timeout(4200)});
  if (!response.ok) throw Error(response.status);
  return response.json();
}
async function sample(){
  if(hosted) return getJSON(replay?'./api/replay':'./api/live');
  if(!replay){
    const {feed}=await import('./simulation.mjs');
    inputs ||= await getJSON('./simulation.json');
    return {...feed(Date.now(),...inputs),mode:'Browser simulator'};
  }
  recording ||= await getJSON('./replay.json');
  const i = Math.floor(Date.now()/5000) % recording.length;
  return {rows: recording.slice(Math.max(i-23,0),i+1), mode:'Browser replay'};
}
function showLive(){
  $('period').hidden = true;
  $('title').textContent = 'Live activity';
  $('subtitle').textContent = 'Synthetic OTT events · Rolling hour · 15 simulated minutes every 5 seconds';
  $('csv').disabled = !frame;
  if(!frame){
    $('body').innerHTML = '<article>Waiting for the first update…</article>';
    return;
  }
  const a=frame.rows, x=a.at(-1), values=k=>a.map(r=>r[k]);
  if(frame.streaming){
    $('subtitle').textContent='Synthetic OTT events · Last 60 seconds · Updates every 5 seconds';
    headers=['Window end IST','Viewers','Starts','Impressions','Ad spend INR','Events'];
    output=a.map(r=>[r.time,r.users,r.starts,r.impressions,r.spend,r.events]);
    const extras=[['Viewing starts',fmt(x.starts)],['Ad impressions',fmt(x.impressions)]];
    if(frame.lag!=null)extras.push(['Kafka lag · live topics',fmt(frame.lag)]);
    $('body').innerHTML=cards([
      ['Viewers',fmt(x.users),'Unique accounts',values('users')],
      ['Viewing starts',fmt(x.starts),'Playback sessions',values('starts')],
      ['Ad impressions',fmt(x.impressions),'Ads displayed',values('impressions')],
      ['Ad spend','₹'+fmt(x.spend,2),'Based on CPM',values('spend')]
    ])+'<div class="grid">'+panel('Event volume','Playback starts and impressions · Rolling 60 seconds',
      a.length>1?graph(a.map(r=>[r.time,r.events]),1,colors[0]):'<p>Collecting the next sample…</p>')+
      panel('Trending titles','Ranked by viewing starts',bars(x.top,colors[1]))+'</div><div class="grid">'+
      panel('Ad frequency alerts','Repeat impressions above each campaign’s demo threshold in 60 seconds',
        x.alerts.length? table(['Campaign','Excess impressions'],x.alerts):'<p class="clear">No breaches in this window.</p>')+
      panel('Stream details',esc(frame.mode),table(['Measure','Count'],extras))+'</div>';
    $('foot').textContent=frame.lag==null?'Simulated events · Two-second batches · No Kafka connection':'Kafka live topics · PostgreSQL · Five-second samples';
    return;
  }
  headers=['Window end IST','Viewers','Watch hours','Impressions','Gateway receipts INR','Playback events','Starts'];
  output=a.map(r=>[r.time,r.users,r.hours,r.impressions,r.receipts,r.events,r.starts]);
  const points = a.map(r=>[r.time,r.events]);
  const chart = points.length>1 ? graph(points,1,colors[0]) : '<p>Collecting the next window…</p>';
  const traffic = panel('Playback events','Rolling hourly totals · '+esc(a[0].time.slice(11,16))+' – '+esc(x.time.slice(11,16))+' IST',chart);
  const leaders = panel('Most watched','Minutes watched in the latest hour',bars(x.top.map(([k,s])=>[k,s/60]),colors[1]));
  const alerts = panel('Ad frequency alerts','Impressions above the daily viewer cap',x.alerts.length?
    table(['Campaign','Over cap'],x.alerts):'<p class="clear">No excess impressions in this window.</p>');
  const rows = [['Playback events',fmt(x.events)],['Playback starts',fmt(x.starts)]];
  if(frame.lag!=null) rows.push(['Kafka lag · dashboard topic',fmt(frame.lag)],['Consumed offset',fmt(frame.offset)]);
  $('body').innerHTML = cards([
    ['Active viewers',fmt(x.users),'Distinct accounts',values('users')],
    ['Watch hours',fmt(x.hours,2),'Playback progress',values('hours')],
    ['Ad impressions',fmt(x.impressions),'Ads displayed',values('impressions')],
    ['Gateway receipts','₹'+fmt(x.receipts),'Before reconciliation',values('receipts')]
  ])+'<div class="grid">'+traffic+leaders+'</div><div class="grid">'+alerts+
    panel('Stream details',esc(frame.mode),table(['Measure','Count'],rows))+'</div>';
  $('foot').textContent = 'StreamBharat  /  1–7 October 2026 simulation · Windows overlap. Historical reports are in Overview.';
}
function state(message,kind){
  $('signal').textContent=message;
  $('signal').dataset.kind=kind;
}
function display(){
  const x=frame.rows.at(-1);
  const stalled=Date.now()-lastChange>16000;
  const end=x.time.slice(0,10)+' '+x.time.slice(11,19)+' IST';
  state((paused?'Paused':stalled?'Delayed':frame.mode)+' · '+end,paused||stalled?'wait':'ok');
  $('stamp').textContent='Window ends '+end+' · Received '+new Date().toLocaleTimeString('en-IN');
  if(tab===6) showLive();
}
async function refresh(){
  if(paused||loading||document.hidden) return;
  loading=true;
  try {
    const wanted=replay, data=await sample();
    if(wanted!==replay)return;
    if(paused) return;
    const tick=data.rows.at(-1).time;
    if(tick!==lastTick){lastTick=tick; lastChange=Date.now();}
    frame=data;
    display();
  } catch {
    if(!paused) state('Feed unavailable · Retrying in 5s','wait');
  } finally {loading=false;}
}
$('pause').onclick=()=>{
  paused=!paused;
  $('pause').textContent=paused?'Resume':'Pause';
  if(paused) state('Paused · Last window held','wait');
  else refresh();
};
$('signal').onclick=()=>{tab=6;render()};
document.addEventListener('visibilitychange',refresh);
render();
refresh();
setInterval(refresh,5000);
if(hosted==='postgres'){
  let previous='', busy=false;
  async function sync(){
    if(busy||paused||document.hidden)return;
    busy=true;
    try{
      const data=await getJSON('./api/dashboard');
      if(!data.daily.length) throw Error();
      const key=JSON.stringify({...data,asof:null});
      if(previous!==key && !paused){
        previous=key; D=data;
        if(tab!==6)render();
      }
      $('warehouse').textContent='History · PostgreSQL';
    }catch{$('warehouse').textContent='History · Last saved snapshot';}
    finally{busy=false;}
  }
  sync(); setInterval(sync,5000);
}
