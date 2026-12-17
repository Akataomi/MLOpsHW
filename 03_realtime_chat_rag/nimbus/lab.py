"""Isolated ASGI clients for tests and local GPU experiments."""
import json
import os
import shutil
import tempfile
from pathlib import Path
from contextlib import asynccontextmanager
import httpx
from . import domain
from .base import DB, uid, cfg, users, dump
from .api import Service
from .search import index

def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url="http://lab")

def headers(user="alice",key=None):
    return {"Authorization":"Bearer "+next(t for t,v in json.loads(os.environ["TOKENS"]).items() if v==user),
            "Idempotency-Key":key or uid()}

@asynccontextmanager
async def lab(models):
    prev = os.environ.get("TOKENS")
    os.environ["TOKENS"] = dump({uid():u for u in users})
    try:
        with tempfile.TemporaryDirectory() as temp:
            seed = DB(str(Path(temp)/"initial.db"))
            seed.init()
            domain.seed(seed)
            await index(seed,models)
            @asynccontextmanager
            async def fresh(variant="baseline"):
                p = Path(temp)/(uid()+".db")
                shutil.copyfile(seed.url,p)
                db = DB(str(p))
                secret = uid()
                async with client(domain.app(db,secret,True)) as dc:
                    service = Service(db,models,dc,secret,variant,True)
                    async with client(service.web()) as c:
                        yield db,service,c
                p.unlink()
            yield fresh
    finally:
        if prev is None:
            os.environ.pop("TOKENS",None)
        else:
            os.environ["TOKENS"]=prev

async def message(c,q,dialog=None,user="alice",key=None):
    res = await c.post("/chat",headers=headers(user,key),json={"text":q,"dialog":dialog or uid()})
    res.raise_for_status()
    ev = [json.loads(line[6:]) for line in res.text.splitlines() if line.startswith("data: ")]
    record = (await c.get("/requests/"+ev[0]["rid"],headers=headers(user))).json()
    record["answer"] = "".join(e["text"] for e in ev if e["kind"]=="text")
    record["proposal"] = next((e for e in ev if e["kind"]=="proposal"),None)
    return record
