'use strict';
const $=q=>document.querySelector(q),all=q=>[...document.querySelectorAll(q)]
const esc=x=>String(x).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;')
const paths={
grid:'M3 3h7v7H3zM14 3h7v7h-7zM3 14h7v7H3zM14 14h7v7h-7z',
star:'M12 2 15 8.4 22 9.4 17 14.4 18.2 21.4 12 18 5.8 21.4 7 14.4 2 9.4 9 8.4Z',
book:'M12 6Q7 3 2 5v14q5-2 10 1 5-3 10-1V5q-5-2-10 1v14',
refresh:'M20 5v5h-5M4 19v-5h5M20 10a8.3 8.3 0 0 0-15.5-2M4 14a8.3 8.3 0 0 0 15.5 2',
download:'M12 3v12m-5-5 5 5 5-5M4 15v5h16v-5',
tune:'M3 7h3m4 0h11M3 17h11m4 0h3M6 5h4v4H6zM14 15h4v4h-4z',
search:'M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0m-2 5 6 6',
close:'M5 5l14 14M19 5 5 19',chart:'M3 20h18M5 16V9m7 7V3m7 13v-5',
cube:'M12 3 2 8l10 5 10-5-10-5ZM2 12l10 5 10-5M2 16l10 5 10-5',
pulse:'M2 13h6l3-9 4 16 3-7h4',circle:'M12 2v10h10A10 10 0 1 1 12 2M16 2.8V8h5.2Q20 4 16 2.8Z',
sort:'M8 10l4-4 4 4M8 14l4 4 4-4',desc:'M7 9l5 6 5-6',asc:'M7 15l5-6 5 6',
left:'M15 5l-7 7 7 7',right:'M9 5l7 7-7 7'}
const icon=(id,size=18)=>`<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${paths[id]}"/></svg>`
all('[data-i]').forEach(el=>el.innerHTML=icon(el.dataset.i))
const fmt=(n,d=1)=>Number.isFinite(n)?n.toFixed(d):'—', signed=(n,d=1)=>(n>0?'+':'')+fmt(n,d)
const read=(key,fallback)=>{try{return JSON.parse(localStorage.getItem('lens-1-'+key))??fallback}catch{return fallback}}
function persist(k,v){try{localStorage.setItem('lens-1-'+k,JSON.stringify(v))}catch{toast('浏览器限制存储，当前操作仅本次有效')}}
let timer
function toast(s){clearTimeout(timer);$('#toast').textContent=s;$('#toast').className='show';timer=setTimeout(()=>$('#toast').className='',3500)}
let f={...Lens.defs,...read('rules',{})}, stars=new Set(read('stars',[])),watch=false,tab='全部候选',key='score',direction=-1,page=1,selected='',period=120,rows=[],shown=[],data=window.snapshot
const tabs=['全部候选','周期修复','质量成长','低位整理','相对低估']
function star(r){return `<button class="star ${stars.has(r.c)?'on':''}" aria-label="${stars.has(r.c)?'移出':'加入'}自选 ${esc(r.name)}" data-star="${r.c}">${icon('star',19)}</button>`}
function setData(next){
 data=next;rows=Lens.evaluate(data)
 $('#date').textContent=(data.cloud?'云端 ':'行情 ')+data.day
 $('#foot').textContent=`沪深主板 · ${data.count.toLocaleString()} 只原始样本 · 财报截至 ${data.periods.at(-1)}`
 const sel=$('#industry'), before=sel.value
 sel.innerHTML='<option value="">全部行业</option>'+[...new Set(rows.map(x=>x.ind))].sort((a,b)=>a.localeCompare(b,'zh')).map(x=>`<option>${esc(x)}</option>`).join('')
 sel.value=before
 $('#foot').textContent+=data.cloud?' · 云端默认入选 '+data.cloud.matched+' 家 · '+new Date(data.cloud.completed).toLocaleString('zh-CN',{timeZone:'Asia/Shanghai',hour12:false})+' 更新':data.direct?' · 东方财富直连':' · 内置快照'
 groups=data.cloud?.groups||Sectors.summarize(rows)
 render()
}
const pts=(a,w,h,left=1,top=2)=>{
 const lo=Math.min(...a),hi=Math.max(...a)
 return a.map((p,i)=>[left+w*i/(a.length-1),top+h*(hi===lo?.5:(hi-p)/(hi-lo))])
}
function spark(p){
 const a=p.slice(-60),color=a.at(-1)>=a[0]?'#dd645b':'#149573'
 return `<svg class="spark" viewBox="0 0 84 34" preserveAspectRatio="none"><polyline points="${pts(a,82,30).join(' ')}" fill="none" stroke="${color}" stroke-linejoin="round" stroke-width="1.55"/></svg>`
}
function histogram(a,color,title){
 if(!a.length)return ''
 const sorted=[...a].sort((a,b)=>a-b)
 const m=sorted[0],max=sorted[Math.ceil(a.length*.95)-1],bins=Array(16).fill(0)
 a.forEach(x=>bins[Math.min(15,Math.floor(16*(x-m)/(max-m||1)))]++)
 return `<svg class="mini" viewBox="0 0 112 48" preserveAspectRatio="none"><title>${title}，从低到高分组，最高 5% 并入末组</title>${bins.map((v,i)=>{const h=42*v/Math.max(...bins);return `<rect x="${i*7}" y="${46-h}" width="5" height="${h}" fill="${color}" opacity="${.4+.58*h/42}" rx="1.8"/>`}).join('')}</svg>`
}
function stats(){
 const med=k=>fmt(Lens.median(shown.map(r=>r[k])))
 const parts=[['cube',watch?'自选结果':'入选公司',shown.length,'家','cap','#068563','总市值'],['chart','匹配分中位数',med('score'),'分','score','#517dd6','匹配分'],['pulse','五年 ROE 中位数',med('roe'),'%','roe','#0d9989','五年 ROE'],['circle','正常化 PE 中位数',med('pe'),'倍','pe','#d59738','正常化 PE']]
 $('#stats').innerHTML=parts.map(([ic,title,v,unit,k,color,desc])=>`<div class="stat" style="--accent:${color}"><div><i>${icon(ic)}</i>${title}</div><b>${v}<small>${unit}</small></b>${histogram(shown.map(r=>r[k]),color,desc+'分布')}</div>`).join('')
}
const cols=[['股票','c'],['行业','ind','compact'],['匹配分','score'],['收盘价','price','extra'],['五年 ROE','roe'],['正常化 PE','pe','optional'],['近60日走势',null]]
function render(){
 $('#watchN').textContent=stars.size||''
 $('#cycles').classList.toggle('active',cycleMode)
 $('#home').classList.toggle('active',!watch&&!cycleMode);$('#watch').classList.toggle('active',watch)
 $('#title').textContent=watch?'我的自选':'周期价值选股'
 $('#tune').hidden=watch;$('#tune').style.display=watch?'none':''
 const missing=stars.size-rows.filter(r=>stars.has(r.c)).length
 $('#caption').textContent=watch?'保存在本机浏览器 · 显示自选股，忽略数值门槛'+(missing?' · '+missing+' 只当前缺少有效数据':''):
 `沪深主板 · ${rows.length.toLocaleString()} 家可评估 · 市值 ${f.min}–${f.max} 亿 · ROE ≥ ${f.roe}%${f.focus?' · 偏好行业':''}`
 drawSectors()
 const q=$('#keyword').value.trim().toUpperCase(),sector=$('#industry').value
 shown=rows.filter(r=>(watch?stars.has(r.c):cycleMode?Sectors.group(r.ind)===chosenGroup&&(!narrow||Lens.match(r,f)):Lens.match(r,f))&&(tab===tabs[0]||r.tags.includes(tab))&&(cycleMode||!sector||sector===r.ind)&&(!q||r.c.includes(q)||r.name.toUpperCase().includes(q)))
 shown.sort((a,b)=>direction*(typeof a[key]==='string'?a[key].localeCompare(b[key],'zh'):a[key]-b[key])||a.c.localeCompare(b.c))
 $('#found').textContent='共 '+shown.length+' 家'
 $('#save').disabled=!shown.length
 $('#tabs').innerHTML=tabs.map(t=>`<button class="${t===tab?'active':''}" data-tab="${t}">${t===tabs[0]&&watch?'全部自选':t}</button>`).join('')
 const pool=shown.slice(0,10)
 const sectorCount=pool.map(r=>[r.ind,pool.filter(x=>x.ind===r.ind).length]).sort((a,b)=>b[1]-a[1])[0]
 const prompt=$('#concentration')
 prompt.hidden=!(pool.length>=5&&sectorCount[1]>=pool.length/2&&!sector)
 if(!prompt.hidden)prompt.textContent='前 '+pool.length+' 家中有 '+sectorCount[1]+' 家属于'+sectorCount[0]+'，注意行业集中。'
 stats();table()
}
function table(){
 const max=Math.max(1,Math.ceil(shown.length/10))
 page=Math.min(Math.max(1,page),max)
 const list=shown.slice((page-1)*10,page*10)
 if(!list.some(x=>x.c===selected))selected=list[0]?.c
 $('#head').innerHTML='<tr><th></th>'+cols.map(([label,k,cls=''])=>`<th class="${cls}">${k?`<button class="${key===k?'sorted':''}" data-key="${k}">${label}${icon(key===k?(direction===1?'asc':'desc'):'sort',14)}</button>`:label}</th>`).join('')+'</tr>'
 $('#stocks').innerHTML=list.map(r=>`<tr data-c="${r.c}" class="${r.c===selected?'chosen':''}"><td>${star(r)}</td><td><button class="name">${esc(r.name)}</button><span class="code">${r.c}</span></td><td class="compact">${esc(r.ind)}</td><td><span class="score ${r.score<65?'mid':''}">${fmt(r.score)}</span></td><td class="extra">${fmt(r.price,2)}</td><td>${fmt(r.roe)}%</td><td class="optional">${fmt(r.pe)}</td><td>${spark(r.p)}</td></tr>`).join('')||`<tr><td colspan="8" class="empty">${watch&&!stars.size?'点击股票旁的星标，加入自选':'暂无结果，请调整筛选条件或重置'}</td></tr>`
 const first=Math.max(1,Math.min(page-2,max-4))
 $('#pages').innerHTML=`<span>第 ${page} / ${max} 页</span><div><button aria-label="上一页" data-page="${page-1}" ${page===1?'disabled':''}>${icon('left',16)}</button>${Array.from({length:Math.min(5,max)},(_,i)=>`<button data-page="${first+i}" class="${page===first+i?'active':''}">${first+i}</button>`).join('')}<button aria-label="下一页" data-page="${page+1}" ${page===max?'disabled':''}>${icon('right',16)}</button></div>`
 detail()
}
function chart(r){
 const long=period<=5?LongView.stock(data.history5,r,period):null
 if(period<=5&&!long){$('#chart').innerHTML='<p class="note">无有效周线，请切换到日线。</p>';return}
 const a=long?long.a:r.p.slice(-period),dates=long?long.dates:data.dates.slice(-period),points=pts(a,278,128,45,10)
 const lo=Math.min(...a),hi=Math.max(...a)
 $('#chart').innerHTML=`<svg viewBox="0 0 328 164" role="img" aria-label="收盘走势"><defs><linearGradient id="fade" x1="0" x2="0" y1="0" y2="1"><stop stop-color="#0ba071" stop-opacity=".23"/><stop offset="1" stop-color="#0ba071" stop-opacity=".01"/></linearGradient></defs>
 ${[0,1,2,3].map(i=>`<path d="M45 ${10+128*i/3}H323" stroke="#dce6e1" stroke-dasharray="3 3"/><text x="0" y="${14+128*i/3}" fill="#738680" font-size="11">${fmt(hi-(hi-lo)*i/3,2)}</text><text x="${45+278*i/3}" y="159" text-anchor="${['start','middle','middle','end'][i]}" font-size="11" fill="#738680">${dates[Math.round((a.length-1)*i/3)].slice(...(long?[0,7]:[5]))}</text>`).join('')}
 <polygon points="45,138 ${points.join(' ')} 323,138" fill="url(#fade)"/><polyline points="${points.join(' ')}" stroke="#088462" fill="none" stroke-width="1.9" stroke-linejoin="round"/><circle r="3.7" cx="323" cy="${points.at(-1)[1]}" fill="#098766" stroke="white" stroke-width="1.4"/><path id="cross" stroke="#568976" stroke-dasharray="3 3"/></svg><span class="tooltip" hidden></span>`
 if(long)$('#chart').insertAdjacentHTML('beforeend','<p class="weekinfo">' +({B:'Baostock',T:'腾讯证券',E:'东方财富',S:'新浪财经'}[data.history5.source?.[r.c]]||'云端')+' · '+(long.full?'周线':'历史不足，连续周线')+' · '+dates[0]+' 至 '+dates.at(-1)+'<br>区间变化 '+signed((a.at(-1)/a[0]-1)*100)+'%　最大回撤 '+fmt(LongView.drawdown(a))+'%</p>')
 const box=$('#chart'),tip=$('.tooltip')
 box.onpointermove=e=>{
  const x=(e.clientX-box.getBoundingClientRect().left)/box.clientWidth*328
  const i=Math.round(Math.max(0,Math.min(1,(x-45)/278))*(a.length-1))
  $('#cross').setAttribute('d',`M${points[i][0]} 10V138`)
  tip.hidden=false;tip.textContent=dates[i]+'  ¥'+fmt(a[i],2);tip.style.left=x>185?'10%':'45%'
 }
 box.onpointerleave=()=>{tip.hidden=true;$('#cross').removeAttribute('d')}
}
const current=()=>shown.find(r=>r.c===selected)
function detail(){
 const r=current()
 if(!r){$('#detail').innerHTML='<div class="empty">选择股票查看评分详情</div>';return}
 const brief=r.net<=0?'近期归母净利润为负，需复核亏损原因。':r.turn<0?'归母净利率同比下降 '+fmt(-r.turn)+' 个百分点，关注盈利压力。':r.ind!=='电力'&&r.stockGap<0?'存货增速快于收入，需核实库存压力。':'归母净利率同比提升 '+fmt(r.turn)+' 个百分点，仍需核实行业供需。'
 $('#detail').innerHTML=`<div class="row"><div><h2>${esc(r.name)}</h2><small>${r.c}　${esc(r.ind)} · ${fmt(r.cap,0)} 亿</small></div>${star(r)}</div>
 <div class="quote"><b>¥${fmt(r.price,2)}</b><span class="${r.chg>=0?'up':'down'}">${signed(r.chg,2)}%</span></div>
 <div class="tags">${r.tags.map(t=>`<span class="tag">${t}</span>`).join('')}</div>
 <div class="linehead">收盘走势<div class="period">${[20,60,120,1,3,5].map(n=>`<button data-period="${n}" class="${period===n?'active':''}">${n}${n<=5?'年':'日'}</button>`).join('')}</div></div><div id="chart"></div>
 <div class="sep"></div><div class="row"><h3>因子评分</h3><div><span class="total">${fmt(r.score)}</span><small> / 100</small></div></div>
 ${r.scores.map((v,i)=>`<div class="bar">${Lens.labels[i]}<div class="track"><span style="width:${100*v/Lens.weights[i]}%"></span></div><b>${fmt(v)}<small> / ${Lens.weights[i]}</small></b></div>`).join('')}
 <div class="note">${brief}近 120 日最大回撤 ${fmt(r.dd)}%。</div><button class="btn full" id="analysis">财报依据与三情景估值</button>`
 chart(r)
}
function modal(title,html){
 $('#mHead h2').textContent=title;$('#mBody').innerHTML=html
 if(!$('#modal').open)$('#modal').showModal()
 $('#modal').scrollTop=0
}
function rules(v){
 const fields=[['min','最低市值（亿）'],['max','最高市值（亿）'],['roe','五年 ROE 中位数下限（%）'],['pe','正常化 PE 上限（倍）'],['debt','资产负债率上限（%）'],['dd','120 日最大回撤上限（%）']]
 modal('筛选条件',`<form id="rules"><p>沪深主板，排除 ST、退市标记、金融及关键数据不完整的公司。</p><div class="inputs">${fields.map(([k,t])=>`<label>${t}<input name="${k}" type="number" step="any" min="${k==='roe'?-100:0}" ${k==='dd'?'max="100" placeholder="不限"':'required'} value="${v[k]??''}"></label>`).join('')}</div>
 ${[['cash','五年内至少四年每股经营现金流为正'],['liquor','排除白酒行业'],['focus','仅看偏好行业（制造、材料、资源、医疗器械等）']].map(([k,t])=>`<label class="check"><input name="${k}" type="checkbox" ${v[k]?'checked':''}>${t}</label>`).join('')}
 <div class="tools"><button type="button" class="btn" id="defaults">恢复默认值</button><button class="btn primary" id="apply">应用条件</button></div></form>`)
 const form=$('#rules')
 $('#defaults').onclick=()=>rules(Lens.defs)
 function parse(){
  const next={}
  for(const [k] of fields)next[k]=form.elements[k].value===''?null:form.elements[k].valueAsNumber
  for(const k of ['cash','liquor','focus'])next[k]=form.elements[k].checked
  form.elements.max.setCustomValidity(next.max<next.min?'最高市值须大于或等于最低市值':'')
  $('#apply').textContent='应用条件（'+rows.filter(r=>Lens.match(r,next)).length+' 家）'
  return next
 }
 form.oninput=parse;parse()
 form.onsubmit=e=>{e.preventDefault();f=parse();if(cycleMode)narrow=true;persist('rules',f);$('#modal').close();reset()}
}
function report(r){
 const header=`<h3>财务记录</h3><div class="scroll"><table><thead><tr><th>报告期</th><th>归母利润 / 亿</th><th>ROE</th><th>经营现金流 / 股</th><th>毛利率</th></tr></thead><tbody>${r.a.map((a,i)=>`<tr><td>${data.periods[i].slice(0,7)}</td><td>${fmt(a[3]/1e8,2)}</td><td>${fmt(a[0])}%</td><td>${fmt(a[1],2)}</td><td>${fmt(a[5])}%</td></tr>`).join('')}</tbody></table></div>
 <p>前五行为年报，末两行为同一报告期累计值。正常化归母利润 ${fmt(r.base/1e8,2)} 亿，正常化 PE ${fmt(r.pe)} 倍，滚动 PE ${fmt(r.ttm)} 倍，PB ${fmt(r.pb)} 倍。</p>
 <h3>周期修复证据</h3><p>营收同比 ${signed(r.sales)}%，存货同比 ${signed(r.inv)}%，归母净利率同比变动 ${signed(r.turn)} 个百分点。资产负债率 ${fmt(r.debt)}%。</p>
 <p>${esc(r.ind)}样本 ${r.n} 家，${r.n>=5?`行业归母净利率同比变动中位数 ${signed(r.sectorTurn)} 个百分点，${r.ind==='电力'?'营收增速':'营收增速减存货增速'}的中位数 ${signed(r.gap)} 个百分点。行业正常化 PE 中位数 ${fmt(r.peerPE)} 倍。`:'样本不足，行业修复项不赋分。'}</p>
 <p>收盘价处于 120 日区间的 ${fmt(r.pos*100)}%，区间最大回撤 ${fmt(r.dd)}%。技术壁垒、产品价格、供需和产能退出仍需查证。</p>
 <p><a href="https://data.eastmoney.com/stockdata/${r.c}.html" target="_blank" rel="noopener noreferrer">查看东方财富个股资料</a></p>`
 const profits=[...r.profits].sort((a,b)=>a-b)
 modal(r.name+' · 研究详情',header+`<h3>三情景估值</h3><p>利润预填五年低值、中位和高值，可修改。自行填写各情景 PE 和概率，假设股本不变，不含分红及费用。亏损情景不适用 PE 法。</p>
 <table class="ev"><thead><tr><th>情景</th><th>利润 / 亿</th><th>PE</th><th>概率 %</th><th>收益率</th></tr></thead><tbody>${['悲观','基准','乐观'].map((name,i)=>`<tr><td>${name}</td>${['利润','PE','概率'].map((t,j)=>`<td><input type="number" aria-label="${name}${t}" step="any" value="${j===0?fmt(profits[i*2]/1e8,2):''}"></td>`).join('')}<td class="out">—</td></tr>`).join('')}</tbody></table><div class="note" id="ev">填写正利润和正 PE，概率合计需为 100%。</div>`)
 $('.ev').oninput=()=>{
  const col=k=>all('.ev input').filter((x,i)=>i%3===k).map(x=>x.valueAsNumber)
  const out=Lens.scenario(col(2),col(0),col(1),r.cap)
  all('.out').forEach((x,i)=>x.textContent=out?signed(out.returns[i])+'%':'—')
  $('#ev').textContent=out?'情景加权收益率 '+signed(out.ev)+'% · 仅基于输入假设':'填写正利润和正 PE，概率合计需为 100%。'
 }
}
function help(){
 modal('模型说明',`<h3>样本和数据</h3><p>${data.day} 沪深主板 00、60 开头共 ${data.count} 家，${rows.length} 家可评分。剔除带 ST、退市标记的简称和金融业，要求五年年报、同期累计财报、资产负债表和 120 日连续行情完整，市净率和正常化利润须为正。以当日行情名称补充 ST 历史缺口，可能遗漏风险警示。</p>
 <h3>六项规则 · 合计 100 分</h3>
 <p>企业质量 25 分　五年 ROE 中位数及同业排名、每股经营现金流与正 EPS 的比值中位数、正现金流及盈利年数、毛利率波动。</p>
 <p>周期修复 25 分　比较五年中前三年与后两年的归母净利率，结合最新同期归母净利率变化、营收增速与存货增速之差。行业占 17 分，个股占 8 分。指示经营变化，供需反转仍需验证。</p>
 <p>估值空间 20 分　总市值除以五年归母净利润中位数，再参考正常化 PE 和 PB 在同业中的位置。行业少于 5 家时使用全部可评分样本排名，行业周期项不给分。</p>
 <p>盈利成长 10 分　营收同比、同比增速变化和归母净利率改善。低位整理 10 分　120 日价格位置、20 日与之前 40 日区间振幅比、短期均价企稳。风险韧性 10 分　负债率、历史最大回撤和近期盈利。</p>
 <h3>标签与图表</h3><p>周期修复要求行业与个股归母净利率回升且行业收入增速领先存货。质量成长要求 ROE 中位数至少 15%、至少四年正经营现金流、营收增长和当期盈利。低位整理要求位置不高于 35%、振幅收窄、均价跌幅小于 5%。相对低估要求估值项至少 13 分。</p>
 <p>顶部柱图依次为筛选结果的市值、评分、ROE 和正常化 PE 分布，横轴从小到大，最高 5% 并入末组。个股迷你线按 60 日首尾涨红跌绿。来源为初始前复权行情与东方财富<a href="https://data.eastmoney.com/bbsj/" target="_blank" rel="noopener">业绩报表</a>、<a href="https://data.eastmoney.com/gzfx/" target="_blank" rel="noopener">估值分析</a>。云端收盘后更新行情、默认名单和板块结果，浏览器按本机条件筛选。电力行业周期评分及修复标签用收入增速代替营收与存货增速之差。财报取完整披露季，可能包含更正，不能作为历史时点回测。</p>
 <div class="note">权重是研究假设，部分指标相关，未经样本外收益验证。历史回撤无法限定未来亏损，情景结果取决于你的输入。</div>`)
}
function reset(){
 tab=tabs[0];$('#keyword').value='';$('#industry').value='';page=1;selected='';render()
}
function csv(){
 const fields=['代码','名称','行业','收盘价','市值(亿)','匹配分','五年ROE(%)','正常化PE','资产负债率(%)','120日最大回撤(%)',...Lens.labels,'标签','行情日','财报期']
 const lines=[fields,...shown.map(r=>[r.c,r.name,r.ind,fmt(r.price,2),fmt(r.cap),fmt(r.score),fmt(r.roe),fmt(r.pe),fmt(r.debt),fmt(r.dd),...r.scores.map(x=>fmt(x)),r.tags.join('/'),data.day,data.periods.at(-1)])]
 const safe=v=>'"'+String(v).replace(/^[=+@]|^-(?![0-9])/,"'$&").replaceAll('"','""')+'"'
 const url=URL.createObjectURL(new Blob(['\ufeff'+lines.map(a=>a.map(safe).join(',')).join('\r\n')],{type:'text/csv;charset=utf-8'}))
 const a=document.createElement('a');a.href=url;a.download='知周期-'+data.day+'.csv';a.click();setTimeout(()=>URL.revokeObjectURL(url),10000)
}
$('#save').onclick=csv;$('#tune').onclick=()=>rules(f);$('#help').onclick=help
$('#home').onclick=()=>{cycleMode=false;watch=false;reset()};$('#watch').onclick=()=>{cycleMode=false;watch=true;reset()}
$('#cycles').onclick=()=>{watch=false;cycleMode=true;reset()}
$('#reset').onclick=()=>{if(cycleMode)narrow=false;else if(!watch){f={...Lens.defs};persist('rules',f)}reset()}
$('#close').onclick=()=>$('#modal').close()
$('#keyword').oninput=$('#industry').onchange=()=>{page=1;selected='';render()}
document.addEventListener('click',e=>{
 const button=e.target.closest('button'),d=button?.dataset||{}
 if(d.tab){tab=d.tab;page=1;selected='';render()}
 else if(d.key){direction=key===d.key?-direction:d.key==='pe'?1:-1;key=d.key;page=1;selected='';render()}
 else if(d.page){page=+d.page;table();$('.list').scrollIntoView({block:'start'})}
 else if(d.period){period=+d.period;detail()}
 else if(d.star){
  if(stars.has(d.star))stars.delete(d.star);else stars.add(d.star)
  persist('stars',[...stars]);render()
  toast(stars.has(d.star)?'已加入我的自选':'已从自选移除')
 }
 else if(button?.id==='analysis')report(current())
 else if(e.target.closest('tr[data-c]')){
  selected=e.target.closest('tr').dataset.c;table()
  if(innerWidth<=990)$('#detail').scrollIntoView({block:'start',behavior:'smooth'})
 }
})
function warn(msg){
 $('.led').classList.toggle('warn',!!msg);$('#notice').hidden=!msg;$('#notice').textContent=msg
}
async function refresh(manual=false){
 const btn=$('#refresh')
 btn.disabled=true;btn.classList.add('busy')
 try{
  let latest
  latest=await Updates.pull(data,msg=>$('#date').textContent=msg)
  if(latest.history5?.dates.at(-1)!==latest.day||latest.history5.quarters.length!==20)throw Error('history')
  if(latest.day>data.day||latest.day===data.day&&latest.cloud&&latest.cloud.completed!==data.cloud?.completed){
   const nextRows=Lens.evaluate(latest)
   if(nextRows.length<rows.length*.85)throw Error('coverage')
   setData(latest)
   await Updates.save(latest).catch(()=>toast('数据已更新，本机缓存不可用'))
  }else if(manual)toast('已读取最近一次完整快照')
  warn(Date.now()-Date.parse(data.day)>5*86400000?'最近行情已超过 5 天，请核对交易日和数据来源。':'')
 }catch(err){
  console.warn('行情检查未完成',err)
  warn('联网更新未完成，当前保留 '+data.day+' 的完整数据。可点右上角重试。')
 }finally{
  btn.disabled=false;btn.classList.remove('busy');btn.title='检查行情及财报更新'
  $('#date').textContent=(data.cloud?'云端 ':'行情 ')+data.day
 }
}
$('#refresh').onclick=()=>refresh(true)
setData(data)
async function start(){
 try{
  const cached=await Updates.load()
  if(cached?.day>data.day&&cached.history5?.dates.at(-1)===cached.day&&Lens.evaluate(cached).length>=rows.length*.85)setData(cached)
 }catch{}
 if(navigator.onLine)await refresh()
 else warn('离线浏览 · 行情截至 '+data.day)
}
start()
window.addEventListener('online',()=>{if(!$('#refresh').disabled)refresh()})
setInterval(()=>{
 const local=new Date(Date.now()+28800000).toISOString()
 if(!document.hidden&&navigator.onLine&&!$('#refresh').disabled&&local.slice(0,10)>data.day&&local.slice(11,16)>='15:30')refresh()
},1800000)
if(location.protocol!=='file:'){
 const link=document.createElement('a')
 link.href='./index.html'
 link.download='知周期.html'
 link.textContent='下载离线版'
 $('#foot').after(link)
}
