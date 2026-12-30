// Shared real-time synthetic feed for hosts without a Kafka broker.
// A two-second clock seed gives concurrent viewers the same events.
function batch(t, titles, campaigns) {
  let seed = Math.floor(t/2000) >>> 0;
  function random() {
    seed = (Math.imul(seed,1664525)+1013904223) >>> 0;
    seed ^= seed >>> 16;
    return (seed >>> 0)/4294967296;
  }
  const pick=n=>Math.floor(random()*n);
  const surge=Math.floor(t/180000)%titles.length;
  const plays=[], ads=[];
  for(let i=60+pick(41);i>0;--i){
    const title=random()<.18?surge:Math.floor(random()**2*titles.length);
    plays.push([pick(2500),titles[title]]);
  }
  for(let i=40+pick(31);i>0;--i){
    const sticky=random()<.08;
    const user=pick(sticky?15:2500);
    const index=sticky?user%campaigns.length:(random()<.25?1:pick(campaigns.length));
    ads.push([user,...campaigns[index]]);
  }
  return {plays,ads};
}
const recent = new Map();
export function feed(now,titles,campaigns) {
  const end=Math.floor(now/5000)*5000, batches=new Map(), rows=[];
  const top=map=>[...map.entries()].sort((a,b)=>b[1]-a[1]).slice(0,5);
  const inc=(m,k)=>m.set(k,(m.get(k)||0)+1).get(k);
  for(let at=end-115000;at<=end;at+=5000){
    if(recent.has(at)){rows.push(recent.get(at));continue;}
    const users=new Set(), plays=new Map(), frequency=new Map(), breaches=new Map();
    let starts=0, impressions=0, cost=0;
    for(let t=at-at%2000;t>at-60000;t-=2000){
      if(!batches.has(t)) batches.set(t,batch(t,titles,campaigns));
      const b=batches.get(t);
      for(const [user,title] of b.plays){
        users.add(user);inc(plays,title);starts++;
      }
      for(const [user,id,cpm,cap] of b.ads){
        cost+=cpm;impressions++;
        if(inc(frequency,user+'-'+id)>cap) inc(breaches,id);
      }
    }
    rows.push({time:new Date(at+19800000).toISOString().slice(0,19),users:users.size,starts,impressions,
      spend:cost/1000,events:starts+impressions,top:top(plays),alerts:top(breaches)});
    recent.set(at,rows.at(-1));
  }
  for(const t of recent.keys()) if(t<end-115000||t>end)recent.delete(t);
  return {rows,mode:'Live simulator',streaming:true};
}
