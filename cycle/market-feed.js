'use strict'
const MarketFeed=(()=>{
 const boards='0437 0428 0475 0473 0474 0420 0421 0422 0424 0436 0447 0448 0450 0451 0456 0459 0464 0465 0471 0478 0481 0486 0538 0727 0737 0739 1031 1033 1034 1036 1037 1038 1045'.split(' ')
 const cn=ms=>new Date(ms+28800000).toISOString()
 async function get(url){
  const r=await fetch(url,{signal:AbortSignal.timeout(9000),cache:'no-store',credentials:'omit'})
  if(!r.ok)throw Error('HTTP '+r.status)
  return (await r.json()).data
 }
 async function daily(code){
  const d=(await get('https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param='+code+',day,,,120,qfq'))[code]
  return new Map(d.day.filter(r=>/^\d{4}-\d\d-\d\d$/.test(r[0])&&+r[5]>0).map(r=>[r[0],+r[5]]))
 }
 async function quote(code){
  const q=await get('https://push2.eastmoney.com/api/qt/stock/get?secid='+code+'&fields=f47,f48,f57,f58,f86,f137,f152,f170,f140,f143')
  if(!q||q.f57!==code.split('.')[1]||!Number.isFinite(q.f48)||!(q.f48>0)||!Number.isFinite(q.f47)||!(q.f47>0)||!Number.isFinite(q.f137)||!Number.isFinite(q.f86))throw Error('quote')
  const time=cn(q.f86*1000)
  if(time.slice(11,16)<'15:00'||time>cn(Date.now()+60000))throw Error('not closed')
  if(!Number.isFinite(q.f140)||!Number.isFinite(q.f143)||Math.abs(q.f137-q.f140-q.f143)>Math.max(2000,q.f48*.00001))throw Error('flow split')
  return {day:time.slice(0,10),id:q.f57,name:q.f58,vol:q.f47,amount:q.f48,net:q.f137}
 }
 function merge(...sets){
  const all=new Map()
  for(const set of sets)for(const r of set||[]){
   if(!r||!/^\d{4}-\d\d-\d\d$/.test(r.day)||!Number.isFinite(r.vol)||r.vol<=0)continue
   const last=all.get(r.day)||{day:r.day,boards:{}}
   last.vol=r.vol
   if(Number.isFinite(r.amount)&&r.amount>0&&Number.isFinite(r.net)){
    last.amount=r.amount;last.net=r.net
   }
   for(const [id,b] of Object.entries(r.boards||{}))
    if(b&&typeof b.name==='string'&&b.name.trim()&&Number.isFinite(b.net)&&Number.isFinite(b.amount)&&b.amount>0)last.boards[id]=b
   all.set(r.day,last)
  }
  return [...all.values()].sort((a,b)=>a.day.localeCompare(b.day)).slice(-260)
 }
 async function update(base){
  const [sh,sz]=await Promise.all(['sh000001','sz399001'].map(daily))
  const now=cn(Date.now()),dates=[...sh.keys()].filter(d=>sz.has(d)&&d+'T15:30'<=now).sort()
  if(dates.length<90||dates.at(-1)<base.at(-1)?.day)throw Error('calendar')
  const out=merge(base,dates.map(day=>({day,vol:sh.get(day)+sz.get(day)})))
  const last=out.at(-1)
  const [a,b]=await Promise.all(['1.000001','0.399001'].map(k=>quote(k).catch(()=>null)))
  if(a?.day===last.day&&b?.day===last.day&&Math.abs((a.vol+b.vol)/last.vol-1)<.001){
   last.amount=a.amount+b.amount;last.net=a.net+b.net
  }
  const queue=boards.slice()
  async function worker(){
   while(queue.length){
    const k=queue.shift()
    const v=await quote('90.BK'+k).catch(()=>null)
    if(v?.day===last.day&&typeof v.name==='string'&&v.name.trim())last.boards[v.id]={name:v.name,net:v.net,amount:v.amount}
   }
  }
  await Promise.all(Array.from({length:4},worker))
  return out
 }
 function isComplete(r){
  return !!r&&Number.isFinite(r.vol)&&r.vol>0&&Number.isFinite(r.amount)&&r.amount>0&&Number.isFinite(r.net)&&
   boards.filter(k=>{const b=r.boards?.['BK'+k];return !!b&&typeof b.name==='string'&&!!b.name.trim()&&Number.isFinite(b.net)&&Number.isFinite(b.amount)&&b.amount>0}).length>=Math.ceil(boards.length*.95)
 }
 return {update,merge,boards,isComplete}
})()
if(typeof module!=='undefined')module.exports=MarketFeed
