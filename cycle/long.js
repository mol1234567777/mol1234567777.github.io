'use strict'
// Each stock stores weekly adjusted close deltas in thousandths of a yuan. Zero = no observation.
const LongView=(()=>{
 const encode=a=>{
  let prev=0,s=''
  for(const n of a){
   let x=n-prev;prev=n
   x=x<0?-2*x-1:2*x
   while(x>=128){s+=String.fromCharCode((x&127)|128);x>>>=7}
   s+=String.fromCharCode(x)
  }
  return btoa(s)
 }
 const decode=str=>{
  const a=[];let x=0,shift=0,prev=0
  for(const c of atob(str)){
   const b=c.charCodeAt(0);x|=(b&127)<<shift
   if(b&128){shift+=7;continue}
   prev+=(x&1)?-((x+1)>>>1):x>>>1;a.push(prev)
   x=shift=0
  }
  return a
 }
 const cutoff=(day,years)=>(Number(day.slice(0,4))-years)+day.slice(4)
 function first(dates,years){
  const target=cutoff(dates.at(-1),years)
  return Math.max(0,dates.findLastIndex(d=>d<=target))
 }
 const isoWeek=d=>Math.floor((Date.parse(d)/86400000+3)/7)
 function extend(history,day,quotes){
  const last=history.dates.at(-1)
  if(day===last)return history
  if(day<last)throw Error('backward weekly history')
  const same=isoWeek(day)===isoWeek(last)
  const dates=history.dates.slice()
  if(same)dates.pop()
  dates.push(day)
  const skip=first(dates,5),prices={},breaks={}
  for(const c of new Set([...Object.keys(history.prices),...quotes.keys()])){
   const seq=history.prices[c]?decode(history.prices[c]):Array(history.dates.length).fill(0)
   const quote=quotes.get(c),change=quote?.[7],anchor=seq.at(-1)
   let next=0,boundary=history.breaks?.[c]
   if(quote?.[1]>0&&Number.isFinite(change)&&change>-100){
    next=Math.round(anchor>0?anchor*(1+change/100):quote[1]*1000)
    // A missing quotation breaks the adjusted-return chain. Preserve older
    // observations but never link across the gap, even if this week is replaced.
    if(!anchor&&seq.some(x=>x>0))boundary=day
   }
   if(same){
    seq.pop()
    if(boundary===last)boundary=day
   }
   seq.push(next)
   const kept=seq.slice(skip)
   if(kept.some(x=>x>0)){
    prices[c]=encode(kept)
    if(boundary&&boundary>dates[skip])breaks[c]=boundary
   }
  }
  return {...history,dates:dates.slice(skip),prices,breaks}
 }
 function stock(h,r,years){
  if(!h?.prices[r.c])return null
  const seq=decode(h.prices[r.c]),start=first(h.dates,years)
  if(seq.length!==h.dates.length||!seq.at(-1))return null
  const boundary=h.breaks?.[r.c]
  const segment=boundary?h.dates.findIndex(d=>d>=boundary):0
  if(segment<0)return null
  const i=Math.max(start,segment,seq.findLastIndex(v=>v<=0)+1)
  if(seq.length-i<2)return null
  const factor=r.price/seq.at(-1)
  return {a:seq.slice(i).map(v=>v*factor),dates:h.dates.slice(i),full:i===start}
 }
 function basket(h,rows,name,years){
  const start=first(h.dates,years),dates=h.dates.slice(start)
  const a=Array(dates.length).fill(0)
  let count=0
  for(const r of rows){
   if(Sectors.group(r.ind)!==name)continue
   const s=stock(h,r,years)
   if(!s?.full)continue
   count++
   for(let i=0;i<a.length;i++)a[i]+=s.a[i]/s.a[0]
  }
  return {dates,count,a:count?a.map(v=>100*v/count):[]}
 }
 function trailing(rows,annual){
  const map={}
  for(const r of rows){
   const y=r.a[4],p=r.a[5],q=r.a[6]
   const value=k=>annual?y[k]:y[k]+q[k]-p[k]
   const sales=value(4),profit=value(3)
   if(!(sales>0&&Number.isFinite(profit)))continue
   const name=Sectors.group(r.ind)
   ;(map[name]??=[]).push(100*profit/sales)
  }
  return Object.fromEntries(Object.entries(map).map(([name,values])=>[name,[+Lens.median(values).toFixed(4),values.length]]))
 }
 function financials(history,scored,periods){
  const quarters=history.quarters.slice()
  for(const [date,isAnnual] of [[periods[4],true],[periods[6],false]]){
   if(date>quarters.at(-1).date)quarters.push({date,values:trailing(scored,isAnnual)})
  }
  return {...history,quarters:quarters.slice(-20)}
 }
 function drawdown(a){
  let peak=0,max=0
  for(const v of a){peak=Math.max(peak,v);max=Math.max(max,1-v/peak)}
  return max*100
 }
 return {encode,decode,first,extend,stock,basket,financials,drawdown}
})()
if(typeof module!=='undefined')module.exports=LongView
