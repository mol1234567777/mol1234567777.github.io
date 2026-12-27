'use strict';
// The site talks directly to the data provider. No calls to the momentum site.
const Updates=(()=>{
 const VAL='RPT_VALUEANALYSIS_DET',FIN='RPT_LICO_FN_CPD',BAL='RPT_DMSK_FN_BALANCE'
 const fields={
  [VAL]:'SECURITY_NAME_ABBR,CLOSE_PRICE,TOTAL_MARKET_CAP,BOARD_NAME,PE_TTM,PB_MRQ,TOTAL_SHARES,CHANGE_RATE',
  [FIN]:'WEIGHTAVG_ROE,MGJYXJJE,BASIC_EPS,PARENT_NETPROFIT,TOTAL_OPERATE_INCOME,XSMLL,YSTZ,SJLTZ',
  [BAL]:'DEBT_ASSET_RATIO,INVENTORY_RATIO'
 }
 function db(action){
  return new Promise((ok,fail)=>{
   const req=indexedDB.open('cycle-lens-v1',1)
   req.onupgradeneeded=()=>req.result.createObjectStore('snapshots')
   req.onerror=()=>fail(req.error)
   req.onsuccess=()=>{
    const tx=req.result.transaction('snapshots','readwrite')
    const op=action(tx.objectStore('snapshots'))
    tx.oncomplete=()=>{req.result.close();ok(op.result)}
    tx.onabort=()=>fail(tx.error)
   }
  })
 }
 async function query(reportName,columns,filter,pageNumber=1,calendar=false){
  const params=new URLSearchParams({reportName,columns,filter,pageSize:calendar?120:1000,pageNumber,
   sortColumns:calendar?'TRADE_DATE':'SECURITY_CODE',sortTypes:calendar?-1:1})
  for(let i=0;i<3;i++){
   try{
    const response=await fetch('https://datacenter-web.eastmoney.com/api/data/v1/get?'+params,{credentials:'omit',signal:AbortSignal.timeout(30000)})
    if(!response.ok)throw Error('HTTP '+response.status)
    const {result}=await response.json()
    if(!result?.data?.length)throw Error('empty')
    return result
   }catch(error){if(i===2)throw error;await new Promise(resolve=>setTimeout(resolve,1300*(i+1)))}
  }
 }
 async function table(report,date,asof){
  const key=report===VAL?'TRADE_DATE':report===FIN?'REPORTDATE':'REPORT_DATE'
  const extra=report===FIN?',UPDATE_DATE,NOTICE_DATE':report===BAL?',NOTICE_DATE':''
  const get=page=>query(report,'SECURITY_CODE,'+key+','+fields[report]+extra,"("+key+"='"+date+"')",page)
  const first=await get(1),records=[...first.data]
  if(first.pages>25)throw Error('schema')
  for(let p=2;p<=first.pages;p+=2){
   const batch=await Promise.all(p===first.pages?[get(p)]:[get(p),get(p+1)])
   for(const {data} of batch)records.push(...data)
  }
  if(records.length!==first.count||records.length<3500)throw Error('incomplete')
  const out=new Map()
  records.sort((a,b)=>((a.UPDATE_DATE||'')+(a.NOTICE_DATE||'')).localeCompare((b.UPDATE_DATE||'')+(b.NOTICE_DATE||'')))
  for(const item of records){
   if(item[key]?.slice(0,10)!==date)throw Error('date')
   if(!/^(60|00)\d{4}$/.test(item.SECURITY_CODE)||[item.UPDATE_DATE,item.NOTICE_DATE].some(d=>d&&d.slice(0,10)>asof))continue
   out.set(item.SECURITY_CODE,fields[report].split(',').map(k=>item[k]??null))
  }
  if(out.size<2300)throw Error('coverage')
  return out
 }
 function periods(day){
  const y=+day.slice(0,4),md=day.slice(5),year=md>='05-01'?y:y-1
  const q=md>='11-01'||md<'05-01'?'-09-30':md>='09-01'?'-06-30':'-03-31'
  return [5,4,3,2,1].map(n=>(year-n)+'-12-31').concat((year-1)+q,year+q)
 }
 function advance(r,v){
  const p=r.p.slice(1),last=r.p.at(-1),price=v?.[1],change=v?.[7]
  if(!(price>0&&Number.isFinite(change)&&change>-100))return {...r,v:[],st:'n',p:[...p,null]}
  if(last>0){
   const factor=price/((1+change/100)*last)
   if(Math.abs(factor-1)>.0001)for(let i=0;i<p.length;i++)if(p[i])p[i]*=factor
  }
  return {...r,st:'n',n:v[0],p:[...p,price],v:v.slice(0,7)}
 }
 async function calendar(){

  const dates=[...new Set((await Promise.all(['600660','000333'].map(async code=>
    (await query(VAL,'TRADE_DATE','(SECURITY_CODE="'+code+'")',1,true)).data.map(x=>x.TRADE_DATE.slice(0,10))
  ))).flat())].sort().slice(-120)
  if(dates.length!==120||dates.some(d=>!/^\d{4}-\d{2}-\d{2}$/.test(d)))throw Error('calendar')
  return dates
 }
 async function pull(base,progress){
  const dates=await calendar()
  const local=new Date(Date.now()+8*3600000).toISOString()
  const today=local.slice(0,10)
  const days=dates.filter(d=>d>base.day&&(d<today||d===today&&local.slice(11,16)>='15:30'))
  if(days.length&&!dates.includes(base.day))throw Error('calendar gap')
  if(!days.length)return base
  const day=days.at(-1),target=periods(day)
  let rows=base.rows,quotes,history5=base.history5
  for(const [i,date] of days.entries()){
   progress('行情 '+(i+1)+' / '+days.length)
   quotes=await table(VAL,date,date)
   if(quotes.size<.94*base.count)throw Error('market incomplete')
   const known=new Set(rows.map(r=>r.c))
   rows=rows.concat([...quotes.keys()].filter(c=>!known.has(c)).map(c=>({c,p:Array(120).fill(null),a:Array.from({length:7},()=>[]),b:[]})))
   rows=rows.map(r=>advance(r,quotes.get(r.c)))
   if(history5)history5=LongView.extend(history5,date,quotes)
  }
  if(target.join()!==base.periods.join()){
   const tables=[]
   for(const [i,t] of target.entries()){
    progress('财报 '+(i+1)+' / 8')
    tables.push(await table(FIN,t,day))
   }
   progress('财报 8 / 8')
   const b=await table(BAL,target.at(-1),day)
   rows=rows.map(r=>({...r,a:tables.map(m=>m.get(r.c)||[]),b:b.get(r.c)||[]}))
  }
  const updated={rows,day,dates:[...base.dates,...days].slice(-120),periods:target,count:quotes.size,direct:true}
  if(history5)updated.history5=LongView.financials(history5,Lens.evaluate(updated),target)
  return updated
 }
 return {pull,periods,advance,calendar,table,VAL,FIN,BAL,load:()=>db(s=>s.get('last')),save:data=>db(s=>s.put(data,'last'))}
})()
if(typeof module!=='undefined')module.exports=Updates
