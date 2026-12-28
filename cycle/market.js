'use strict'
;(()=>{
 const box=$('#marketView'),tab=$('#marketTab')
 let series=MarketFeed.merge(read('market',[]),window.flowSeed),span=60,days=1,filter='',busy=false,msg=''
 const num=n=>n.toLocaleString('zh-CN',{maximumFractionDigits:2,minimumFractionDigits:2})
 const yi=n=>Number.isFinite(n)?num(n/1e8):'—'
 const signedMoney=n=>Number.isFinite(n)?(n>0?'+':'')+yi(n):'—'
 const color=n=>n>0?'#ba473e':n<0?'#087859':'#647480'
 const vol=r=>num(r.vol/1e6)
 persist('market',series)
 function ranking(){
  const win=series.slice(-days)
  if(win.length!==days)return []
  return Object.entries(win.at(-1).boards).flatMap(([id,x])=>{
   const list=win.map(r=>r.boards[id])
   if(!list.every(v=>v?.name===x.name&&Number.isFinite(v.net)&&v.amount>0))return []
   const net=list.reduce((a,r)=>a+r.net,0),amount=list.reduce((a,r)=>a+r.amount,0)
   return [{name:x.name,net,amount,ratio:100*net/amount}]
  }).sort((a,b)=>b.net-a.net)
 }
 function tableFlow(){
  let list=ranking()
  const total=list.length
  const max=Math.max(1,...list.map(x=>Math.abs(x.net)))
  list=list.filter(x=>x.name.includes(filter.trim()))
  $('#flowInfo').textContent='覆盖 '+total+' / '+MarketFeed.boards.length+' 个重点行业 · '+(days===1?'当日':'近 '+days+' 个交易日累计')+'，按净额排序'
  $('#flowRows').innerHTML=list.length?list.map(x=>`<div class="mrow"><b>${esc(x.name)}</b><span class="mtrack"><i style="background:${color(x.net)};width:${49*Math.abs(x.net)/max}%;${x.net>=0?'left':'right'}:50%"></i></span><b style="color:${color(x.net)}">${signedMoney(x.net)}</b><span>${num(x.ratio)}%</span><span>${yi(x.amount)}</span></div>`).join(''):'<p>'+(total?'没有匹配的行业':'暂无连续 '+days+' 个交易日的完整行业数据。')+'</p>'
 }
 function draw(){
  const r=series.at(-1),prev=series.at(-2),mean=series.slice(-21,-1).reduce((s,x)=>s+x.vol,0)/20
  const delta=(r.vol/prev.vol-1)*100,items=series.slice(-span),top=1.1*Math.max(...items.map(x=>x.vol))
  const flow=ranking(),pos=flow.filter(x=>x.net>0),neg=flow.filter(x=>x.net<0).reverse()
  const lead=(a,label)=>'<div><small>'+label+'</small><strong style="color:'+color(a[0]?.net)+'">'+(a.length?esc(a[0].name)+' '+signedMoney(a[0].net)+' 亿':'—')+'</strong></div>'
  const card=(t,v,sub,clr='inherit')=>`<div class="panel"><small>${t}</small><strong style="color:${clr}">${v}</strong><small>${sub}</small></div>`
  const toggle=(opts,sel,kind)=>opts.map(([k,t])=>`<button class="${sel===k?'on':''}" data-${kind}="${k}">${t}</button>`).join('')
  const local=new Date(Date.now()+28800000).toISOString()
  const behind=r.day<data.day||Date.parse(local.slice(0,10))-Date.parse(r.day)>4*864e5
  box.innerHTML=`<div class="mtop"><div><h1>市场资金</h1><p>沪深两市 · 收盘日期 ${r.day} · 不含北交所</p></div><button class="btn" id="syncFlow" ${busy?'disabled':''}>${busy?'核对中…':'更新市场数据'}</button></div>
  ${msg||behind||!Number.isFinite(r.net)?'<p class="mwarning">'+(msg||'最新完整资金数据暂不可用，请核对显示日期。')+'</p>':''}
  <div class="mcards">${card('成交量 · 亿股',vol(r),'较上日 '+(delta>0?'+':'')+num(delta)+'%')}${card('成交额 · 亿元',yi(r.amount),'沪市 + 深市')}${card('相对前 20 日均量',num(r.vol/mean)+' 倍',r.vol>=mean?'高于均量':'低于均量')}${card('主力净额 · 亿元',signedMoney(r.net),'超大单 + 大单',color(r.net))}</div>
  <section class="panel mblock"><div class="mtop"><h2>两市成交量</h2><div>${toggle([20,60,120].map(x=>[x,x+' 日']),span,'span')}</div></div>
  <div id="mread"></div><div class="mbars">${items.map((x,i)=>`<button data-bar="${i}" aria-label="${x.day} 成交量 ${vol(x)} 亿股"><i style="height:${100*x.vol/top}%;background:${i===items.length-1?'#087859':'#80bbae'}"></i></button>`).join('')}</div>
  <div class="mtop"><small>${items[0].day}</small><small>${r.day}</small></div></section>
  <section class="panel mblock"><div class="mtop"><h2>行业资金方向</h2><div>${toggle([[1,'当日'],[5,'5 日'],[20,'20 日']],days,'win')}</div></div>
  <div class="mlead">${lead(pos,'净流入最多')}${lead(neg,'净流出最多')}</div>
  <div class="mtop"><small id="flowInfo"></small><input type="search" id="flowSearch" placeholder="查找行业" aria-label="查找行业"></div>
  <div class="mrow mh"><span>行业</span><span>流出　│　流入</span><span>净额（亿）</span><span>净额占比</span><span>成交额（亿）</span></div><div id="flowRows"></div></section>
  <p class="mnote">成交量取腾讯证券上证指数、深证成指对应市场的成交手数，每手折算 100 股。成交额和主力净额取东方财富收盘数据。行业采用东方财富重点行业样本，与板块周期分组口径不同。净额占比为区间主力净额除以成交额。资金方向按订单大小统计，无法据此识别具体投资者或资金去向。仅统计区间内数据完整的行业，缺失值显示为 —。</p>`
  const show=i=>{
   const x=items[i]
   $('#mread').textContent=x.day+'　'+vol(x)+' 亿股'+(Number.isFinite(x.amount)?'　成交额 '+yi(x.amount)+' 亿　主力净额 '+signedMoney(x.net)+' 亿':'')
  }
  show(items.length-1)
  for(const bar of box.querySelectorAll('[data-bar]'))bar.onpointerenter=bar.onfocus=bar.onclick=()=>show(+bar.dataset.bar)
  $('#flowSearch').value=filter
  $('#flowSearch').oninput=e=>{filter=e.target.value;tableFlow()}
  tableFlow()
 }
 async function sync(){
  if(busy)return
  busy=true;msg='';draw()
  try{
   const next=await MarketFeed.update(series)
   series=next;persist('market',series)
   const latest=series.at(-1)
   msg='已核对至 '+latest.day+'，可用行业 '+Object.keys(latest.boards).length+' / '+MarketFeed.boards.length+'。'+(!Number.isFinite(latest.net)?' 当日两市资金数据缺失。':'')
  }catch{msg='联网核对未完成，保留 '+series.at(-1).day+' 的本地记录。'}
  finally{busy=false;if(!box.hidden)draw()}
 }
 box.addEventListener('click',e=>{
  const d=e.target.dataset
  if(d.span){span=+d.span;draw()}
  if(d.win){days=+d.win;draw()}
  if(e.target.id==='syncFlow')sync()
 })
 function mode(on){
  box.hidden=!on
  document.body.classList.toggle('market-mode',on)
  tab.classList.toggle('active',on)
  if(on)draw()
 }
 tab.onclick=()=>{
  mode(true)
  if(location.hash!=='#market')history.replaceState(null,'','#market')
  const now=new Date(Date.now()+28800000).toISOString()
  if(navigator.onLine&&now.slice(11,16)>='15:30'&&series.at(-1).day<now.slice(0,10)&&![0,6].includes(new Date(now.slice(0,10)).getUTCDay()))sync()
 }
 if(location.hash==='#market')tab.click()
 for(const id of ['home','cycles','watch'])$('#'+id).addEventListener('click',()=>{mode(false);if(location.hash==='#market')history.replaceState(null,'','#home')})
})()
