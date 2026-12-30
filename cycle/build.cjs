const fs=require('node:fs')
const read=name=>fs.readFileSync(__dirname+'/'+name,'utf8')
global.Lens=require('./model.js')
global.Sectors=require('./sectors.js')
global.LongView=require('./long.js')
const Updates=require('./refresh.js')
const isoDay=d=>typeof d==='string'&&/^\d{4}-\d\d-\d\d$/.test(d)&&!Number.isNaN(Date.parse(d))&&new Date(d).toISOString().slice(0,10)===d
const orderedDates=(dates,day,min,exact=false)=>Array.isArray(dates)&&dates.length>=min&&(!exact||dates.length===min)&&dates.at(-1)===day&&dates.every((d,i)=>isoDay(d)&&(!i||dates[i-1]<d))
function check(d,previousCount=0){
 const codes=Array.isArray(d.rows)?d.rows.map(r=>r.c):[]
 if(!isoDay(d.day)||!orderedDates(d.dates,d.day,120,true)||
    !orderedDates(d.history5?.dates,d.day,245)||d.history5?.quarters?.length!==20||
    !Number.isInteger(d.count)||d.count<2300||d.count<.95*previousCount||
    codes.length<d.count||new Set(codes).size!==codes.length||codes.some(c=>!(/^(60|00)\d{4}$/.test(c))))throw Error('invalid market snapshot')
 const validQuotes=d.rows.filter(r=>Number.isFinite(r.v?.[1])&&r.v[1]>0&&r.p?.at(-1)===r.v[1]).length
 if(validQuotes<.95*d.count)throw Error('market quote coverage')
 const rows=Lens.evaluate(d)
 if(rows.length<1800||rows.some(x=>!Number.isFinite(x.score)))throw Error('invalid market score coverage')
 return rows
}
async function build(){
 let data=JSON.parse(require('node:zlib').gunzipSync(fs.readFileSync(__dirname+'/seed.json.gz')))
 check(data)
 const feed=require('./market-feed.js')
 let market=JSON.parse(read('market.json'))
 const cache=process.env.CYCLE_MARKET_CACHE
 if(cache&&fs.existsSync(cache))try{
  market=feed.merge(market,JSON.parse(fs.readFileSync(cache,'utf8')))
 }catch{console.warn('Ignoring invalid market cache')}
 if(!process.argv.includes('--seed'))for(const url of ['https://mol1234567777.github.io/cycle/','https://cycle-lens-ashares-7777.surprisingsaffron32.chatgpt.site/api/latest']){
  try{
   const r=await fetch(url,{headers:{'User-Agent':'CycleLens/1.0 (+https://mol1234567777.github.io/cycle/)'},signal:AbortSignal.timeout(30000),cache:'no-store'})
   if(!r.ok)throw Error(String(r.status))
   const page=url.endsWith('/')?await r.text():''
   if(page.includes('window.flowSeed=')){
    try{market=feed.merge(market,JSON.parse(page.split('window.flowSeed=')[1].split(';</script>')[0]))}catch{console.warn('invalid market history')}
   }
   const d=page?JSON.parse(page.split('window.snapshot=')[1].split(';</script>')[0]):await r.json()
   check(d,data.count)
   if(d.day>=data.day)data=d
  }catch(e){console.warn(url,e.message)}
 }
 if(!process.argv.includes('--seed'))try{
  const next=await Updates.pull(data,console.log)
  check(next,data.count)
  data=next
 }catch(e){console.warn('::warning::保留最近完整行情 '+data.day+' '+e.message)}
 const rows=check(data)
 const groups=Sectors.summarize(rows)
 data.cloud={matched:rows.filter(r=>Lens.match(r,Lens.defs)).length,completed:new Date().toISOString(),groups}
 if(!process.argv.includes('--seed'))try{
  market=await feed.update(market)
 }catch(e){console.warn('::warning::保留市场快照 '+e.message)}
 if(cache)fs.writeFileSync(cache,JSON.stringify(market))
 console.log('Market',market.at(-1).day,Object.keys(market.at(-1).boards).length)
 const html=read('index.html').replace('<link rel="stylesheet" href="style.css">',()=>'<style>'+read('style.css')+'</style>')
 .replace(/<script src="([^"]+)"><\/script>/g,(_,file)=>{
   if(file==='long-data.js')return '<script>window.flowSeed='+JSON.stringify(market).replaceAll('<','\\u003c')+';</script>'
   const js=file==='data.js'?'window.snapshot='+JSON.stringify(data).replaceAll('<','\\u003c')+';':read(file)
   return '<script>'+js+'</script>'
 })
 const out=process.argv[2]||'site/cycle'
 fs.mkdirSync(out,{recursive:true})
 fs.writeFileSync(out+'/index.html',html)
 console.log(data.day,rows.length,data.cloud.matched,groups.length)
}
if(require.main===module)build().catch(e=>{console.error(e);process.exitCode=1})
module.exports={check}
