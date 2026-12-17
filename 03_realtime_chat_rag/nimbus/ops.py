import argparse
import asyncio
import json
import os
import httpx
from .base import DB, cfg, uid, dump
from .search import Models,index,rebuild
from .domain import seed

async def main():
    p = argparse.ArgumentParser()
    p.add_argument("command",choices=["health","chat","confirm","remember","forget","recall","trace","seed","rebuild"])
    p.add_argument("value",nargs="?",default="")
    p.add_argument("--dialog",default="demo")
    p.add_argument("--key",default=None)
    p.add_argument("--name",default="preference")
    p.add_argument("--user",default="alice")
    p.add_argument("--loss",action="store_true")
    a = p.parse_args()
    if a.command in ("seed","rebuild"):
        db = DB()
        db.init()
        async with httpx.AsyncClient(base_url=os.environ["MODEL_URL"],timeout=30) as c:
            if a.command=="seed":
                seed(db)
                await index(db,Models(c))
            else:
                await rebuild(db,Models(c))
        print("OK")
        return
    token = os.getenv("TOKEN") or next((t for t,u in json.loads(os.getenv("TOKENS","{}")).items() if u==a.user),"")
    headers = {"Authorization":"Bearer "+token,"Idempotency-Key":a.key or uid()}
    if a.loss:
        headers["x-loss"]="1"
    async with httpx.AsyncClient(base_url=os.getenv("AGENT_URL","http://localhost:8000"),headers=headers,timeout=60) as c:
        if a.command=="chat":
            async with c.stream("POST","/chat",json={"text":a.value,"dialog":a.dialog}) as r:
                r.raise_for_status()
                async for line in r.aiter_lines():
                    if line.startswith("data: "):
                        data = json.loads(line[6:])
                        print(data["text"] if data["kind"]=="text" else "\n"+dump(data)+"\n",end="",flush=True)
            return
        routes = {"health":("GET","/health"),"confirm":("POST","/confirm/"+a.value),
                  "remember":("PUT","/memory/"+a.name),"forget":("DELETE","/memory/"+a.name),
                  "recall":("GET","/memory/"+a.name),"trace":("GET","/requests/"+a.value)}
        method,path = routes[a.command]
        r = await c.request(method,path,json={"value":a.value} if method=="PUT" else None)
        print(r.status_code,r.text)
        r.raise_for_status()

if __name__=="__main__":
    asyncio.run(main())
