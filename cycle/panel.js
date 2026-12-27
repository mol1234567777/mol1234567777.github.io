'use strict'
let groups=[],cycleMode=false,chosenGroup='煤炭',compareGroup='电力',narrow=false
function drawSectors(){
 const box=$('#cycleView')
 box.hidden=!cycleMode;$('#stats').hidden=cycleMode;$('#industry').hidden=cycleMode
 if(!cycleMode)return
 const g=groups.find(x=>x.name===chosenGroup)||groups[0]
 chosenGroup=g.name
 const b=groups.find(x=>x.name===compareGroup&&x!==g)||groups.find(x=>x!==g)
 compareGroup=b.name
 $('#title').textContent='板块周期'
 $('#caption').textContent=`${groups.length} 个大类 · ${rows.length.toLocaleString()} 家可评估公司 · 财报截至 ${data.periods.at(-1)}`
 const choices=groups.filter(x=>x!==g).map(x=>`<option ${x===b?'selected':''}>${x.name}</option>`).join('')
 const note={
 '煤炭':'煤炭开采与焦炭合并观察。库存增速落后于收入可能与去库有关，需另核实煤价、港口库存和产量。',
 '电力':'发电及供热企业合并观察，电网设备另列。需分别核实煤电燃料成本、水电来水、利用小时和上网电价。'
 }

 box.innerHTML=`<div class="panel groupPicker">${groups.map(x=>`<button data-group="${x.name}" class="${g===x?'active':''}">${x.name} <small>${x.n}</small></button>`).join('')}</div>
 <div class="compare"><section class="panel"><div class="row"><h2>${g.name} <span class="tag">${g.stage}</span></h2><small>${g.n} 家 · 经营周期</small></div>
 <div class="readings">${[['营收同比',signed(g.sales)+'%'],['净利率变化',signed(g.turn,2)+' 个百分点'],['改善占比',fmt(g.breadth)+'%']].map(([label,val])=>`<div><small>${label}</small><b>${val}</b></div>`).join('')}</div>
 <div id="rolling"></div><details><summary>查看年度与同期累计值</summary><div class="history">${g.margins.map((m,i)=>`<div class="${i>=5?'ytd':''}"><span>${data.periods[i].slice(2,4)}${i>=5?'年Q'+(+data.periods[i].slice(5,7)/3):'年'}</span><b>${fmt(m)}%</b></div>`).join('')}</div>
 </details><p>${g.name==='煤炭'?'营收增速减存货增速中位数 '+signed(g.gap)+' 个百分点。':''}${note[g.name]||'包含 '+esc(g.industries.join('、'))+'。'}</p></section>
 <section class="panel"><div class="row"><h3>区间等权走势</h3><label>对比 <select id="compareGroup" aria-label="对比板块">${choices}</select></label></div>
 <div id="relative"></div><p>对比板块经营阶段为${b.stage}，归母净利率同比变化 ${signed(b.turn,2)} 个百分点。</p></section></div>
 <details><summary>五年数据范围与计算方式</summary><p>历史周线取自 Baostock、腾讯证券、东方财富和新浪财经。每家公司选用一个来源的前复权序列，历次除权处理可能有差异。后续按东方财富交易日涨跌幅衔接，未结束的本周取最近收盘。每个区间仅纳入当前可评估且该段报价完整的成分股，起点等权，不做途中再平衡。回撤依据所选频率的收盘值计算，可能低于日内回撤。切换区间后样本可能变化。</p>
 <p>滚动四季利润和收入均按上年全年加当年累计减上年同期计算，年末直接使用年报。各公司先算净利率，再取行业中位数。百分位为历史有效季度中小于或等于最新值的占比。每期不足 5 家留空。季末为报告期，实际披露较晚，可能含修订值。板块样本有幸存者偏差。</p></details>
 <details><summary>周期阶段如何判定</summary><p>使用当前可评分公司，比较最近两期同季累计财报。收入增速、归母净利率变化均取公司中位数，改善占比为归母净利率上升的公司占比。展开的财报表中末两列为同期累计值。净利率变动单位为百分点。</p>
 <p>以最近年报净利率中位数低于之前四年中位数为低位。收入增速非负、净利率改善且改善占比至少 55% 时，低位为低位修复，其余为盈利扩张。净利率下降且改善占比不超过 45% 时，低位为持续承压，其余为盈利回落。其他情况为分化观察。少于五家或未分类时不判定。当前样本有幸存者偏差，阶段仅反映财报，不能直接预测拐点。</p></details>
 <div class="row members"><h3>${g.name} · 成分公司</h3><label><input type="checkbox" id="narrow" ${narrow?'checked':''}> 仅显示符合选股条件的公司</label></div>`
 longPanel([g,b])
 const active=box.querySelector('.groupPicker .active')
 active.parentNode.scrollLeft=Math.max(0,active.offsetLeft-active.parentNode.offsetLeft-50)
 box.querySelectorAll('[data-group]').forEach(el=>el.onclick=()=>{
  if(el.dataset.group===compareGroup)compareGroup=chosenGroup
  chosenGroup=el.dataset.group;reset()
 })
 $('#compareGroup').onchange=e=>{compareGroup=e.target.value;drawSectors()}
 $('#narrow').onchange=e=>{narrow=e.target.checked;page=1;selected='';render()}
}
