'use strict';
const Lens=(()=>{
const num=Number.isFinite, sum=x=>x.reduce((a,b)=>a+b,0),mean=x=>sum(x)/x.length
function median(x){
 const a=x.filter(num).sort((a,b)=>a-b), n=a.length
 return n?(a[(n-1)>>1]+a[n>>1])/2:null
}
const clip=(x,l,h)=>Math.min(1,Math.max(0,(x-l)/(h-l)))
const preferred=/化学|化工|材料|金属|机械|设备|汽车零部件|医疗器械|水泥|建材|玻璃|煤炭|家电|电机|油气|特钢|橡胶|塑料/
const defs={min:200,max:3000,roe:15,debt:70,pe:50,dd:null,focus:false,cash:true,liquor:true}
const labels=['企业质量','周期修复','估值空间','盈利成长','低位整理','风险韧性']
const weights=[25,25,20,10,10,10]
function factors(r){
 const [name,price,mv,ind,ttm,pb]=r.v, [debt,inv]=r.b
 const years=r.a.slice(0,5), prev=r.a[5],q=r.a[6]
 if(!/^(60|00)\d{4}$/.test(r.c)||!ind||!name||/ST|退/i.test(name)||r.st==='1'||/银行|证券|保险|多元金融/.test(ind))return
 if(![price,mv,pb].every(n=>num(n)&&n>0)||!num(debt)||debt<0||(!num(inv)&&ind!=='电力'))return
 if(!years.every(a=>[0,1,2,3,4,5].every(k=>num(a[k]))&&a[4]>0)
    ||![prev,q].every(a=>num(a[3])&&a[4]>0)||!num(q[6])||!num(prev[6]))return
 const p=r.p
 if(p.length!==120||!p.every(v=>num(v)&&v>0)||Math.abs(price-p.at(-1))>.011)return
 const col=i=>years.map(a=>a[i]),profits=col(3), base=median(profits)
 if(base<=0)return
 const cap=mv/1e8,pe=mv/base,roe=median(col(0)),gm=col(5)
 const cash=col(1).filter(v=>v>0).length,positive=profits.filter(v=>v>0).length
 const profitRate=a=>100*a[3]/a[4], margins=years.map(profitRate)
 const turn=profitRate(q)-profitRate(prev),slump=median(margins.slice(0,3))-mean(margins.slice(3))
 const sales=q[6],stockGap=num(inv)?sales-inv:null, accel=sales-prev[6]
 let peak=p[0],dd=0
 for(const x of p){peak=Math.max(peak,x);dd=Math.max(dd,(1-x/peak)*100)}
 const span=a=>Math.max(...a)/Math.min(...a)-1
 const pos=span(p)?(price-Math.min(...p))/(Math.max(...p)-Math.min(...p)):0.5
 const squeeze=1-span(p.slice(-20))/Math.max(.001,span(p.slice(-60,-20)))
 const trend=mean(p.slice(-10))/mean(p.slice(-30,-20))-1
 const chg=100*(price/p.at(-2)-1)
 const ratio=median(years.filter(a=>a[2]>0).map(a=>a[1]/a[2]))
 return {...r,name,price,cap,ind,ttm,pb,debt,inv,base,pe,roe,cash,positive,profits,turn,slump,sales,stockGap,accel,dd,pos,squeeze,trend,chg,ratio,
   gmRange:Math.max(...gm)-Math.min(...gm),net:q[3],preferred:preferred.test(ind)}
}
function evaluate(data){
 const rows=data.rows.map(factors).filter(Boolean)
 const groups=new Map
 for(const r of rows){if(!groups.has(r.ind))groups.set(r.ind,[]);groups.get(r.ind).push(r)}
 for(const r of rows){
  const peers=groups.get(r.ind),n=peers.length, ref=n>=5?peers:rows
  const rel=k=>(ref.filter(x=>x[k]<r[k]).length+ref.filter(x=>x[k]===r[k]).length/2)/ref.length
  const med=k=>median(peers.map(x=>x[k]))
  const sectorTurn=med('turn'),gap=r.ind==='电力'?med('sales'):med('stockGap'),slack=med('slump')
  const quality=8*clip(r.roe,5,22)+4*rel('roe')+4*clip(r.ratio,0,1.2)+3*r.cash/5+3*r.positive/5+3*clip(r.gmRange,15,2)
  const cycle=(n>=5?6*clip(slack,0,5)+6*clip(sectorTurn,-1,3)+5*clip(gap,-10,15):0)+5*clip(r.turn,-2,4)+3*clip(r.ind==='电力'?r.sales:r.stockGap,-10,15)
  const value=9*clip(r.pe,45,10)+7*(1-rel('pe'))+4*(1-rel('pb'))
  const growth=5*clip(r.sales,-5,20)+2*clip(r.accel,-10,15)+3*clip(r.turn,-2,4)
  const base=4*(1-r.pos)+3*clip(r.squeeze,0,.75)+3*clip(r.trend,-.08,0)
  const risk=4*clip(r.debt,80,30)+4*clip(r.dd,45,10)+(r.net>0?2:0)
  const scores=[quality,cycle,value,growth,base,risk]
  const tags=[]
  if(n>=5&&sectorTurn>0&&gap>0&&r.turn>0)tags.push('周期修复')
  if(r.roe>=15&&r.cash>=4&&r.sales>0&&r.net>0)tags.push('质量成长')
  if(r.pos<=.35&&r.squeeze>0&&r.trend>-.05)tags.push('低位整理')
  if(value>=13)tags.push('相对低估')
  Object.assign(r,{scores,score:sum(scores),tags,n,sectorTurn,gap,slack,peerPE:med('pe')})
 }
 return rows
}
function match(r,f){
 return r.cap>=f.min&&r.cap<=f.max&&r.roe>=f.roe&&r.debt<=f.debt&&r.pe<=f.pe
    &&(f.dd==null||r.dd<=f.dd)&&(!f.focus||r.preferred)&&(!f.cash||r.cash>=4)&&(!f.liquor||!/^白酒/.test(r.ind))
}
function scenario(probs,earnings,multiple,mv){
 if(![...probs,...earnings,...multiple,mv].every(num)||mv<=0||probs.some(x=>x<0)||Math.abs(sum(probs)-100)>1e-6||earnings.some(x=>x<=0)||multiple.some(x=>x<=0))return null
 const returns=earnings.map((v,i)=>100*(v*multiple[i]/mv-1))
 return {returns,ev:sum(returns.map((r,i)=>r*probs[i]/100))}
}
return {defs,labels,weights,evaluate,match,median,scenario}
})()
if(typeof module!=='undefined')module.exports=Lens
