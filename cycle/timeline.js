'use strict'
let horizon=5
const qlabel=d=>d.slice(0,4)+'Q'+(+d.slice(5,7)/3)
const lineColors=['#087f5d','#5576d2']
function timeline(kind,dates,pair,series,format,unit){
 const values=series.flat().filter(Number.isFinite)
 if(!values.length)return '<div class="empty">暂无足够的可比样本</div>'
 const min=Math.min(...values),max=Math.max(...values),pad=Math.max(.25,(max-min)*.07)
 const low=min-pad,high=max+pad
 const x=i=>51+i*441/(dates.length-1),y=v=>12+145*(high-v)/(high-low)
 const path=(line,k)=>{
  const d=line.map((v,i)=>Number.isFinite(v)?((i&&Number.isFinite(line[i-1])?'L':'M')+x(i).toFixed(1)+','+y(v).toFixed(1)):'').join(' ')
  const marks=line.map((v,i)=>Number.isFinite(v)&&(unit||i===line.length-1)?`<circle cx="${x(i)}" cy="${y(v)}" r="${i===line.length-1?3.6:2.5}" fill="${lineColors[k]}" stroke="white" stroke-width=".8"/>`:'').join('')
  return `<path d="${d}" stroke="${lineColors[k]}" stroke-width="2.1" stroke-linejoin="round" fill="none"/>${marks}`
 }
 const marks=Array.from({length:5},(_,i)=>Math.round((dates.length-1)*i/4))
 const axis=[0,1,2,3].map(i=>`<path d="M51 ${12+145*i/3}H492" stroke="#e2ece7"/><text x="0" y="${16+145*i/3}">${fmt(high-i*(high-low)/3)}${unit}</text>`).join('')
 return `<div class="plot" tabindex="0" data-chart="${kind}" role="group" aria-label="${kind==='margin'?'滚动净利率':'区间等权走势'}，左右方向键查看数值">
 <svg viewBox="0 0 528 192" font-size="12" fill="#63796e" role="img">
 ${axis}${marks.map(i=>`<text x="${x(i)}" y="182" text-anchor="middle">${format(dates[i])}</text>`).join('')}
 ${(!unit&&100>=low&&100<=high)||unit&&low<=0&&high>=0?`<path d="M51 ${y(unit?0:100)}H492" stroke="#819d91" stroke-dasharray="3 4"/>`:''}
 ${path(series[1],1)}${path(series[0],0)}
 <path class="cursor" d="" stroke="#789487" stroke-dasharray="3 3"/></svg>
 <output aria-live="polite" hidden></output></div>`
}
function bindPlot(el,dates,pair,series,unit,counts){
 let index=dates.length-1
 const show=i=>{
  index=Math.min(dates.length-1,Math.max(0,i))
  const x=51+441*index/(dates.length-1)
  el.querySelector('.cursor').setAttribute('d','M'+x+' 8V158')
  const out=el.querySelector('output')
  out.hidden=false;out.style.left=x<262?'52%':'5%'
  out.innerHTML=`<b>${unit?qlabel(dates[index]):dates[index]}</b>`+pair.map((g,k)=>`<div>${g.name}　${fmt(series[k][index],2)}${unit}${counts?' · '+(counts[k][index]||0)+' 家':''}</div>`).join('')
 }
 const hide=()=>{el.querySelector('output').hidden=true;el.querySelector('.cursor').setAttribute('d','')}
 el.onpointermove=el.onpointerdown=e=>{
  const rect=el.querySelector('svg').getBoundingClientRect()
  show(Math.round(((e.clientX-rect.left)/rect.width*528-51)/441*(dates.length-1)))
 }
 el.onpointerleave=e=>{if(e.pointerType!=='touch')hide()}
 el.onblur=hide
 el.onkeydown=e=>{
  if(e.key==='Escape')hide()
  if(['ArrowLeft','ArrowRight'].includes(e.key)){e.preventDefault();show(index+(e.key==='ArrowLeft'?-1:1))}
 }
}
function longPanel(pair){
 const h=data.history5
 if(!h)return
 const quarters=h.quarters,dates=quarters.map(q=>q.date)
 const margins=pair.map(g=>quarters.map(t=>t.values[g.name]?.[1]>=5?t.values[g.name][0]:null))
 const counts=pair.map(g=>quarters.map(t=>t.values[g.name]?.[1]))
 const legend=values=>`<div class="legend">${pair.map((g,k)=>`<b style="color:${lineColors[k]}">${g.name}　${values[k]}</b>`).join('')}</div>`
 const latest=margins[0].at(-1),valid=margins[0].filter(Number.isFinite)
 const rank=Number.isFinite(latest)?Math.round(100*valid.filter(v=>v<=latest).length/valid.length):null
 const left=$('#rolling')
 left.innerHTML=`<div class="row"><h3>滚动四季归母净利率</h3><small>${dates.length} 个季度</small></div>
 ${legend(margins.map(a=>fmt(a.at(-1),2)+'%'))}
 ${timeline('margin',dates,pair,margins,qlabel,'%')}
 <p>${qlabel(dates.at(-1))} · ${rank===null?'有效样本不足':pair[0].name+'处于近五年第 '+rank+' 百分位'}。每期为有效公司滚动净利率的中位数。</p>`
 if(left.querySelector('.plot'))bindPlot(left.querySelector('.plot'),dates,pair,margins,'%',counts)
 const right=$('#relative')
 const tracks=pair.map(g=>horizon===120?{a:g.series,dates:data.dates,count:g.n}:LongView.basket(h,rows,g.name,horizon))
 const weekly=horizon!==120,ds=tracks[0].dates
 const series=tracks.map(x=>x.a)
 const labels=tracks.map(t=>t.count>=5?signed(t.a.at(-1)-100)+'%':'样本不足')
 const usable=tracks.every(t=>t.count>=5)
 right.innerHTML=`<div class="ranges">${[120,1,3,5].map(n=>`<button data-span="${n}" class="${horizon===n?'active':''}">${n===120?'120 日':n+' 年'}</button>`).join('')}</div>
 ${legend(labels)}
 ${usable?timeline('price',ds,pair,series,d=>weekly?d.slice(0,7):d.slice(5),''):'<div class="empty">完整样本不足 5 家，请缩短区间</div>'}
 <p>${ds[0]} 至 ${ds.at(-1)} · ${ds.length} 个${weekly?'周线':'日线'}点 · 起点 100</p>
 <p>${pair.map((g,k)=>g.name+' '+tracks[k].count+' 家'+(tracks[k].count>=5?'，最大回撤 '+fmt(LongView.drawdown(series[k]))+'%':'')).join('　')}</p>`
 if(usable)bindPlot(right.querySelector('.plot'),ds,pair,series,'')
 right.querySelectorAll('button').forEach(btn=>btn.onclick=()=>{horizon=+btn.dataset.span;longPanel(pair)})
}
