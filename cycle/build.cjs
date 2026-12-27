const fs=require('node:fs')
const read=name=>fs.readFileSync(__dirname+'/'+name,'utf8')
global.Lens=require('./model.js')
global.Sectors=require('./sectors.js')
global.LongView=require('./long.js')
const Updates=require('./refresh.js')
function check(d){
 const rows=Lens.evaluate(d)
 if(!/^\d{4}-\d\d-\d\d$/.test(d.day)||d.dates.length!==120||d.dates.at(-1)!==d.day||
    d.history5.dates.length<245||d.history5.dates.at(-1)!==d.day||d.history5.quarters.length!==20||
    rows.length<1800||rows.some(x=>!Number.isFinite(x.score)))throw Error('invalid market snapshot')
 return rows
}
async function build(){
 let data=JSON.parse(require('node:zlib').gunzipSync(fs.readFileSync(__dirname+'/seed.json.gz')))
 check(data)
 if(!process.argv.includes('--seed'))for(const url of ['https://mol1234567777.github.io/cycle/','https://cycle-lens-ashares-7777.surprisingsaffron32.chatgpt.site/api/latest']){
  try{
   const r=await fetch(url,{headers:{'User-Agent':'CycleLens/1.0 (+https://mol1234567777.github.io/cycle/)'},signal:AbortSignal.timeout(30000),cache:'no-store'})
   if(!r.ok)throw Error(String(r.status))
   const d=url.endsWith('/')?JSON.parse((await r.text()).split('window.snapshot=')[1].split(';</script>')[0]):await r.json()
   check(d)
   if(d.day>=data.day)data=d
  }catch(e){console.warn(url,e.message)}
 }
 if(!process.argv.includes('--seed'))try{
  const next=await Updates.pull(data,console.log)
  check(next)
  data=next
 }catch(e){console.warn('::warning::保留最近完整行情 '+data.day+' '+e.message)}
 const rows=check(data)
 const groups=Sectors.summarize(rows)
 data.cloud={matched:rows.filter(r=>Lens.match(r,Lens.defs)).length,completed:new Date().toISOString(),groups}
 const html=read('index.html').replace('<link rel="stylesheet" href="style.css">',()=>'<style>'+read('style.css')+'</style>')
 .replace(/<script src="([^"]+)"><\/script>/g,(_,file)=>{
   if(file==='long-data.js')return ''
   const js=file==='data.js'?'window.snapshot='+JSON.stringify(data).replaceAll('<','\\u003c')+';':read(file)
   return '<script>'+js+'</script>'
 })
 const out=process.argv[2]||'site/cycle'
 fs.mkdirSync(out,{recursive:true})
 fs.writeFileSync(out+'/index.html',html)
 console.log(data.day,rows.length,data.cloud.matched,groups.length)
}
build().catch(e=>{console.error(e);process.exitCode=1})
