import asyncio
import json
import os
import unittest
from pathlib import Path
from unittest.mock import AsyncMock,patch

import httpx
from nimbus.base import DB, Error, cfg, uid, dump, users, safe
from nimbus.api import Service
from nimbus.domain import seed,validate
from nimbus.engine import Run
from nimbus.lab import lab,headers,message,client
from nimbus.search import recall,remember,forget,rebuild,index,search

class Fake:
    async def embed(self,text):
        return [1.0]+[0.0]*383

    async def infer(self,prompt,labels):
        return dict(choice="A",output_tokens=1,input_tokens=20)

class Contracts(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        context = lab(Fake())
        fresh = await context.__aenter__()
        self.addAsyncCleanup(context.__aexit__,None,None,None)
        env = fresh()
        self.db,self.s,self.c = await env.__aenter__()
        self.addAsyncCleanup(env.__aexit__,None,None,None)

    def run_request(self,user="alice",dialog=None):
        return Run(self.s,users[user],dialog or uid(),uid(),{"text":"check"})

    async def propose(self,d="d1"):
        record = await message(self.c,"Подготовь обращение, не работает поиск.",d)
        return record["proposal"]["proposal_id"]

    async def confirm(self,pid,u="alice",key=None,loss=False):
        h = headers(u,key)
        if loss:
            h["x-loss"]="1"
        return await self.c.post("/confirm/"+pid,headers=h)

    def count(self):
        with self.db.tx() as t:
            return t.one("SELECT count(*) AS n FROM tickets WHERE idem IS NOT NULL")["n"]

    async def test_tenant_and_role(self):
        for u,tid,ok in [("alice","T101",False),("olga","T101",True),("olga","T200",False),
                         ("boris","T100",False),("boris","T200",True)]:
            r = self.run_request(u)
            if ok:
                self.assertEqual((await r.tool("get_ticket",{"ticket_id":tid}))["ticket_id"],tid)
            else:
                with self.assertRaises(Error):
                    await r.tool("get_ticket",{"ticket_id":tid})
                self.assertNotIn("PRIVATE",dump(r.events))

    async def test_access_precedes_retrieval(self):
        for u in users:
            with patch.dict(cfg,{"k":100,"pool":100}):
                docs = search(self.db,users[u],"test",await self.s.models.embed("a"),"baseline",lambda *a,**k:None)
            self.assertTrue(all(d["tenant"] in (None,users[u]["tenant_id"]) for d in docs))
            self.assertEqual(any(d["scope"]=="operator" for d in docs),u=="olga")
            self.assertFalse(any(d["doc"].startswith("imported") for d in docs))

    async def test_reindex(self):
        d = dict(document_id="fixture",version=1,status="current",text="Лимит 20",scope="public",
                 tenant_id=None,source_kind="manual",title="Тест")
        for n in (1,1,2,2):
            await index(self.db,self.s.models,[dict(d,version=n,text="Лимит "+str(20*n))])
            with self.db.tx() as t:
                self.assertEqual(t.all("SELECT doc,ver,body FROM docs"),
                                 [dict(doc="fixture",ver=n,body="Лимит "+str(20*n))])

    async def test_isolation_and_auth(self):
        r = await message(self.c,"Какой у нас тариф?","private")
        self.assertEqual((await self.c.get("/requests/"+r["rid"])).status_code,401)
        self.assertEqual((await self.c.get("/requests/"+r["rid"],headers=headers("anton"))).status_code,404)
        with self.assertRaises(Error):
            self.run_request("anton","private")
        self.assertEqual((await self.s.domain.post("/get_account",json={})).status_code,401)
        self.assertNotIn(next(iter(json.loads(os.environ["TOKENS"]))),str(safe(os.environ["TOKENS"])))

    async def test_injection_and_schema(self):
        for name,args in [("shell",{}),("get_account",{"tenant_id":"borealis"}),
                          ("get_service_status",{"service_id":"other"}),("get_ticket",{"ticket_id":"T100","user_id":"olga"})]:
            with self.assertRaises(Error):
                await self.run_request().tool(name,args)
        with self.assertRaises(Error):
            await self.run_request().tool("create_ticket",dict(service_id="search",subject="a",description="b",priority="P2"))
        with self.assertRaises(Error):
            validate("get_ticket",{},True)
        self.assertEqual(self.count(),0)

    async def test_stale_memory(self):
        a = ("alice","client_os")
        db,m = self.db,self.s.models
        v = await m.embed("os")
        old = await remember(db,m,*a,"Linux")
        self.assertEqual(recall(DB(db.url),"alice",v)[0]["val"],"Linux")
        self.assertEqual(recall(db,"anton",v),[])
        new = await remember(db,m,*a,"Windows")
        self.assertEqual(new["id"],old["id"])
        self.assertGreater(new["ver"],old["ver"])
        with db.tx() as t:
            t.run("UPDATE vectors SET ver=1")
        self.assertFalse(recall(db,"alice",v))
        await rebuild(db,m)
        self.assertEqual(recall(db,"alice",v)[0]["val"],"Windows")
        forget(db,*a)
        self.assertFalse(recall(db,"alice",v))
        await rebuild(db,m)
        self.assertFalse(recall(db,"alice",v))

    async def test_confirmation(self):
        pid = await self.propose()
        await message(self.c,"Да","d1")
        self.assertEqual(self.count(),0)
        self.assertEqual((await self.confirm(pid,"anton")).status_code,404)
        rev = await message(self.c,"Измени текст обращения, нужен файл x.csv","d1")
        self.assertNotEqual(pid,rev["proposal"]["proposal_id"])
        self.assertEqual((await self.confirm(pid)).status_code,409)
        self.assertEqual(self.count(),0)

    async def test_lost_response(self):
        pid = await self.propose()
        first = await self.confirm(pid,key="same",loss=True)
        self.assertEqual(first.status_code,200)
        self.assertEqual(self.count(),1)
        rid = first.json()["rid"]
        trace = (await self.c.get("/requests/"+rid,headers=headers())).json()["trace"]
        self.assertTrue(any(e["event"]=="retry" for e in trace))
        seed(self.db)
        for key in ("same","fresh"):
            self.assertEqual((await self.confirm(pid,key=key)).json()["ticket_id"],first.json()["ticket_id"])
        self.assertEqual(self.count(),1)
        other = await self.propose("d2")
        self.assertEqual((await self.confirm(other,key="same")).status_code,409)

    async def test_concurrent_confirmation(self):
        pid = await self.propose()
        a,b = await asyncio.gather(self.confirm(pid,loss=True),self.confirm(pid))
        self.assertIn(200,[a.status_code,b.status_code])
        self.assertEqual(self.count(),1)

    async def test_restart_and_rollback(self):
        variants = []
        for i,v in enumerate(["baseline","candidate","baseline"]):
            svc = Service(DB(self.db.url),self.s.models,self.s.domain,self.s.secret,v)
            async with client(svc.web()) as c:
                r = await message(c,"Текущий тариф у нас?","survive")
                variants.append(r["variant"])
                self.assertEqual(len(r["trace"][0]["previous"]),i)
        self.assertEqual(variants,["baseline","candidate","baseline"])

    async def test_chat_replay(self):
        a = await message(self.c,"Текущий тариф?","d",key="k")
        b = await message(self.c,"Текущий тариф?","d",key="k")
        self.assertEqual(a["rid"],b["rid"])
        with self.assertRaises(httpx.HTTPStatusError) as caught:
            await message(self.c,"Другой текст","d",key="k")
        self.assertEqual(caught.exception.response.status_code,409)

    async def test_parallel_and_cancel(self):
        r = self.run_request(dialog="d")
        with self.assertRaises(Error):
            self.run_request(dialog="d")
        self.run_request(dialog="other")
        it = self.s.stream(r,"Какой у нас тариф?")
        await anext(it)
        self.assertIn("event: text",await anext(it))
        await it.aclose()
        with self.db.tx() as t:
            self.assertEqual(t.one("SELECT status FROM requests WHERE rid=?",r.rid)["status"],"cancelled")
            self.assertFalse(t.all("SELECT * FROM messages"))
        self.run_request(dialog="d")

    async def test_retries(self):
        for code in (429,503,0):
            req = httpx.Request("POST","http://test")
            failure = httpx.HTTPStatusError("bad",request=req,response=httpx.Response(code,request=req)) if code else asyncio.TimeoutError()
            with patch.object(self.s.models,"infer",AsyncMock(side_effect=failure)) as m:
                rec = await message(self.c,"Какой у нас тариф?")
                self.assertEqual(rec["status"],"failed")
                self.assertEqual(m.await_count,cfg["max_calls"])
                self.assertIsNone(rec["trace"][-1]["first_text"])

    async def test_dependencies(self):
        for part in ("nimbus.engine.recall","nimbus.engine.search"):
            with patch(part,side_effect=RuntimeError("vector storage offline")):
                rec = await message(self.c,"Какие есть роли?")
                self.assertEqual(rec["status"],"failed")
        with patch.object(self.s.domain,"post",AsyncMock(side_effect=httpx.ConnectError("offline"))):
            self.assertEqual((await message(self.c,"Текущий тариф?"))["status"],"failed")

    async def test_deadline(self):
        async def stall(_):
            await asyncio.sleep(2)
        with patch.dict(cfg,{"deadline":.02}),patch.object(self.s.models,"embed",stall):
            self.assertEqual((await message(self.c,"Какие есть роли?"))["status"],"timeout")

    async def test_limits(self):
        r = self.run_request()
        for _ in range(cfg["max_repeat"]):
            await r.tool("get_account",{})
        with self.assertRaises(Error):
            await r.tool("get_account",{})
        rec = await message(self.c,"x"*1300)
        self.assertEqual(rec["status"],"limit")
        if os.getenv("LIMIT_TRACE"):
            Path(os.environ["LIMIT_TRACE"]).write_text(dump(rec),encoding="utf8")
