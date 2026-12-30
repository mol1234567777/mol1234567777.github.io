const test=require('node:test')
const assert=require('node:assert/strict')
const M=require('../market-feed.js')
test('partial data cannot erase earlier verified flow or industry quote',()=>{
 const good={day:'2026-12-29',vol:10,amount:100,net:-3,boards:{BK0437:{name:'板块',amount:10,net:2}}}
 const partial={day:'2026-12-29',vol:11,amount:null,net:null,boards:{BK0437:{name:'坏值',amount:null,net:null}}}
 const row=M.merge([good],[partial])[0]
 assert.equal(row.amount,100);assert.equal(row.net,-3);assert.equal(row.vol,11)
 assert.deepEqual(row.boards,good.boards)
})

test('volume-only and incomplete boards are not complete market funds',()=>{
 const r={day:'2026-12-29',vol:10,amount:100,net:0,boards:Object.fromEntries(M.boards.map(k=>['BK'+k,{name:k,amount:10,net:0}]))}
 assert.equal(M.isComplete(r),true)
 assert.equal(M.isComplete({...r,net:null}),false)
 delete r.boards['BK'+M.boards[0]]
 delete r.boards['BK'+M.boards[1]]
 assert.equal(M.isComplete(r),false)
})
