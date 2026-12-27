'use strict'
const Sectors=(()=>{
 const buckets=[
  ['煤炭',/煤炭开采|焦炭/],['电力',/^电力$/],['石油与天然气',/油气|油服|炼化|燃气/],
  ['钢铁',/冶钢|普钢|特钢/],['有色金属',/工业金属|金属新材料|小金属|能源金属|贵金属/],
  ['化工与材料',/化学原料|化学制品|农化|化学纤维|电子化学|塑料|橡胶|非金属材料/],
  ['建筑建材',/水泥|玻璃|建材|建筑|装修|工程咨询|专业工程|基础建设|房屋建设/],
  ['机械设备',/通用设备|专用设备|机械|自动化|轨交|电机|环保设备/],
  ['新能源与电网',/电网|光伏|风电|电池|电源设备/],['汽车',/汽车|乘用车|商用车|摩托车/],
  ['电子与半导体',/电子|半导体|元件|照明/],['医药医疗',/药|医疗|生物制品/],
  ['家电家居',/家电|家居|厨卫/],['农林牧渔',/农业|农产品|养殖|饲料|种植|林业|渔业|动物保健/],
  ['食品饮料',/酒|饮料|食品|调味/],['交通物流',/航运|航空机场|铁路|物流/],
  ['信息与传媒',/软件|IT|通信|数字|出版|广告|游戏|电视|影视|互联网|计算机/],
  ['国防军工',/军工|航空装备|航天装备|兵装|航海装备/],['房地产',/房地产/],
  ['消费与服务',/纺织|服装|零售|用品|化妆品|旅游|饰品|酒店|教育|连锁|贸易|文娱|体育/],
  ['环保与轻工',/环境|造纸|包装/],['其他',/.*/]
 ]
 const group=ind=>ind==='军工电子'?'国防军工':buckets.find(([,re])=>re.test(ind))[0]
 const med=Lens.median
 function summarize(rows){
  const sets=new Map(buckets.map(([k])=>[k,[]]))
  for(const r of rows)sets.get(group(r.ind)).push(r)
  return [...sets].filter(([,a])=>a.length).map(([name,a])=>{
   const n=a.length,mid=k=>med(a.map(x=>x[k]))
   const margins=Array.from({length:7},(_,i)=>med(a.map(x=>100*x.a[i][3]/x.a[i][4])))
   const turn=mid('turn'),sales=mid('sales'),gap=mid('stockGap')
   const breadth=100*a.filter(x=>x.turn>0).length/n
   const low=margins[4]<med(margins.slice(0,4))
   const stage=n<5||name==='其他'?'样本受限':
     turn>0&&breadth>=55&&sales>=0?(low?'低位修复':'盈利扩张'):
     turn<0&&breadth<=45?(low?'持续承压':'盈利回落'):'分化观察'
   const series=Array.from({length:120},(_,i)=>100*a.reduce((s,x)=>s+x.p[i]/x.p[0],0)/n)
   return {name,n,stage,turn,sales,gap,breadth,margins,series,pe:mid('pe'),industries:[...new Set(a.map(x=>x.ind))],
    change:series.at(-1)-100,short:100*(series.at(-1)/series.at(-21)-1)}
  })
 }
 return {summarize,group}
})()
if(typeof module!=='undefined')module.exports=Sectors
