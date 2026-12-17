import asyncio
import json
import os
import re
import time
import httpx
from starlette.applications import Starlette
from starlette.responses import JSONResponse, StreamingResponse, HTMLResponse
from starlette.routing import Route
from .base import cfg, uid, dump, auth, Error, DB, build, safe
from .domain import fail
from .engine import Run, clock
from .search import Models, remember, recall, forget

def event(kind,**fields):
    return "event: "+kind+"\ndata: "+dump(dict(kind=kind,**fields))+"\n\n"

class Service:
    def __init__(self,db,models,domain,secret,variant="baseline",faults=False):
        if variant not in ("baseline","candidate"):
            raise ValueError("variant")
        self.db,self.models,self.domain,self.secret = db,models,domain,secret
        self.variant,self.faults = variant,faults
        self.slots = asyncio.Semaphore(cfg["parallel"])

    async def chat(self,req):
        user = auth(req)
        data = await req.json()
        if not isinstance(data,dict) or set(data)!={"dialog","text"} or not isinstance(data["text"],str) or not (
                isinstance(data["dialog"],str) and re.fullmatch(r"[\w-]{1,80}",data["dialog"])):
            raise Error("invalid message")
        if self.slots.locked():
            raise Error("overloaded",429)
        run = Run(self,user,data["dialog"],req.headers.get("idempotency-key"),data)
        return StreamingResponse(self.stream(run,data["text"]),media_type="text/event-stream",
                                 headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no"})

    async def stream(self,r,q):
        result,status = {},"cancelled"
        try:
            yield event("start",rid=r.rid,variant=self.variant,replay=bool(r.replay))
            async def task():
                async with self.slots:
                    return await r.answer(q)
            result = r.replay or await asyncio.wait_for(task(),cfg["deadline"])
            if "proposal" in result:
                yield event("proposal",**result["proposal"])
            for pos in range(0,len(result["answer"]),48):
                if clock()-r.start>cfg["deadline"]:
                    raise asyncio.TimeoutError()
                part = result["answer"][pos:pos+48]
                if part.strip() and r.first is None:
                    r.first = clock()-r.start
                    r.log("stream",first=r.first)
                yield event("text",text=part)
                await asyncio.sleep(0)
            status = "completed"
        except (asyncio.TimeoutError,httpx.TimeoutException):
            status,result = "timeout",{"error":"deadline exceeded"}
        except Exception as e:
            status = "limit" if isinstance(e,Error) and e.code==422 else "failed"
            result = {"error":str(e) if isinstance(e,Error) else type(e).__name__}
        finally:
            if not r.replay:
                r.finish(status,result if status!="cancelled" else {},q)
        yield event("finish",rid=r.rid,status=status,error=result.get("error"))

    async def confirm(self,req):
        user = auth(req)
        pid = req.path_params["pid"]
        with self.db.tx() as t:
            if not t.one("SELECT id FROM proposals WHERE id=? AND owner=?",pid,user["user_id"]):
                raise Error("unknown proposal",404)
        r = Run(self,user,"confirm:"+pid,req.headers.get("idempotency-key"),{"pid":pid})
        if r.replay:
            return JSONResponse(dict(r.replay,rid=r.rid,replay=True))
        status,out = "cancelled",{}
        try:
            out = await asyncio.wait_for(r.confirm(pid,self.faults and req.headers.get("x-loss")=="1"),cfg["deadline"])
            status = "completed"
            return JSONResponse(dict(out,rid=r.rid))
        except Exception as exc:
            status = "timeout" if isinstance(exc,asyncio.TimeoutError) else "failed"
            out = {"error":str(exc) if isinstance(exc,Error) else type(exc).__name__}
            return JSONResponse(dict(out,rid=r.rid),status_code=getattr(exc,"code",502))
        finally:
            r.finish(status,out)

    async def memory(self,req):
        u = auth(req)["user_id"]
        name = req.path_params["name"]
        if req.method=="DELETE":
            forget(self.db,u,name)
            return JSONResponse({"deleted":name})
        if req.method=="GET":
            return JSONResponse(recall(self.db,u,await self.models.embed(name)))
        data = await req.json()
        if set(data)!={"value"} or not isinstance(data["value"],str):
            raise Error("invalid memory")
        return JSONResponse(await remember(self.db,self.models,u,name,data["value"]))

    async def traces(self,req):
        u = auth(req)["user_id"]
        with self.db.tx() as t:
            result = t.one("SELECT rid,status,trace,variant,build FROM requests WHERE owner=? AND rid=?",
                           u,req.path_params["rid"])
        if not result:
            raise Error("not found",404)
        result["trace"] = json.loads(result["trace"])
        return JSONResponse(result)

    async def health(self,req):
        with self.db.tx() as t:
            n = t.one("SELECT count(*) AS n FROM docs")["n"]
        other = await self.domain.get("/health")
        other.raise_for_status()
        try:
            model = (await self.models.client.get("/health")).raise_for_status().json() if self.models.client else "embedded"
        except httpx.HTTPError:
            model = "unavailable"
        return JSONResponse(dict(db="ok",chunks=n,domain=other.json(),llm=model,build=build,variant=self.variant))

    def web(self):
        async def viewer(req):
            return HTMLResponse("""<!doctype html><meta charset=utf-8><title>NimbusDesk · Трассы</title>
            <style>body{max-width:960px;margin:4em auto;font:17px system-ui;color:#152c40}
            input,button{padding:10px;margin:5px}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#eef5f6;padding:20px}
            summary{cursor:pointer;padding:12px;border-bottom:1px solid #ddd}</style>
            <h1>Трасса запроса</h1><input type=password id=tok placeholder="Bearer token">
            <input id=rid size=35 placeholder="Request ID"><button id=btn>Открыть</button><div id=out></div>
            <script>btn.onclick=async()=>{let r=await fetch('/requests/'+encodeURIComponent(rid.value),
            {headers:{Authorization:'Bearer '+tok.value}});let d=await r.json();out.textContent=d.error||d.variant+' · '+d.status;
            for(let e of d.trace||[]){let a=document.createElement('details'),b=document.createElement('summary'),
            p=document.createElement('pre');b.textContent=(e.at*1000).toFixed(1)+' ms · '+e.event;
            p.textContent=JSON.stringify(e,null,2);a.append(b,p);out.append(a)}}</script>""")
        return Starlette(routes=[Route("/",viewer),Route("/health",self.health),Route("/chat",self.chat,methods=["POST"]),
            Route("/confirm/{pid}",self.confirm,methods=["POST"]),Route("/requests/{rid}",self.traces),
            Route("/memory/{name}",self.memory,methods=["GET","PUT","DELETE"])],exception_handlers={Error:fail})

def factory():
    db = DB()
    db.init()
    with db.tx() as t:
        t.run("UPDATE requests SET status='cancelled' WHERE status='running'")
    client = lambda k:httpx.AsyncClient(base_url=os.environ[k],timeout=cfg["timeout"])
    return Service(db,Models(client("MODEL_URL")),client("DOMAIN_URL"),os.environ["DOMAIN_SECRET"],
                   os.getenv("CONFIG","baseline"),os.getenv("FAULTS")=="1").web()
