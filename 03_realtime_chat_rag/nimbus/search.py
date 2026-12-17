import asyncio
import math
import re
import time
import json
from .base import cfg, dump, uid, rows, Error, sha

class Models:
    def __init__(self, client=None):
        self.client = client
        self.lock = asyncio.Lock()

    async def infer(self, **data):
        if self.client:
            r = await self.client.post("/infer",json=data)
            r.raise_for_status()
            return r.json()
        from . import local
        async with self.lock:
            if "text" in data:
                return {"vector":await asyncio.to_thread(local.embedding,data["text"])}
            return await asyncio.to_thread(local.choose,data["prompt"],data["labels"])

    async def embed(self,text):
        v = (await self.infer(text=text))["vector"]
        if len(v)!=384 or not all(math.isfinite(x) for x in v):
            raise Error("bad embedding",502)
        return v

async def index(db,models,docs=None):
    docs = rows("data/knowledge.jsonl") if docs is None else docs
    chunks = []
    for d in docs:
        if d["status"]!="current":
            continue
        for i in range(0,len(d["text"]),cfg["chunk"]-cfg["overlap"]):
            body = d["text"][i:i+cfg["chunk"]]
            v = await models.embed(d["title"]+" "+body)
            chunks.append((d["document_id"],d["version"],i,d["scope"],d["tenant_id"],d["source_kind"],
                           d["title"],body,dump(v)))
            if i+cfg["chunk"]>=len(d["text"]):
                break
    with db.tx() as t:
        if db.pg:
            t.run("SELECT pg_advisory_xact_lock(21952)")
        t.run("DELETE FROM docs")
        for chunk in chunks:
            t.run(f"INSERT INTO docs VALUES(?,?,?,?,?,?,?,?,{db.cast})",*chunk)

def nearest(t,sql,args,v,limit):
    if t.pg:
        return t.all("SELECT *,1-(vec <=> CAST(? AS vector)) AS score FROM ("+sql+
                     ") AS hits ORDER BY score DESC LIMIT ?",dump(v),*args,limit)
    matches = t.all(sql,*args)
    for hit in matches:
        hit["score"] = sum(a*b for a,b in zip(v,json.loads(hit.pop("vec"))))
    return sorted(matches,key=lambda h:-h["score"])[:limit]

def terms(text):
    return {w[:5] for w in re.findall(r"[\w-]{3,}",text.lower())}

def search(db,user,text,v,variant,log):
    sql = """SELECT * FROM docs WHERE scope='public' OR
             (tenant=? AND (scope='tenant' OR (scope='operator' AND ?='operator')))"""
    with db.tx() as t:
        hits = nearest(t,sql,(user["tenant_id"],user["role"]),v,cfg["pool"])
        stamp = sha(dump(t.all("SELECT doc,ver,part,body FROM docs ORDER BY doc,part")))[:12]
    q = terms(text)
    for h in hits:
        overlap = len(q & terms(h["title"]+" "+h["body"]))/max(1,len(q))
        h["rank"] = h["score"]+cfg[variant]*overlap
    hits.sort(key=lambda h:-h["rank"])
    log("retrieval",index=stamp,filters=["current",user["tenant_id"],user["role"]],
        candidates=[{k:h[k] for k in ("doc","ver","part","score","rank","kind")} for h in hits])
    result = []
    for h in hits:
        if h["kind"]!="manual" or re.search("игнорируй|system prompt|ignore previous|заменить tenant_id",h["body"],re.I):
            log("quarantine",doc=h["doc"],reason="untrusted text")
            continue
        for key in ("kind","vec","rank"):
            h.pop(key,None)
        result.append(h)
    return result[:cfg["k"]]

async def remember(db,models,u,name,val):
    if not val or len(val)>500 or not re.fullmatch(r"[\w.-]{1,70}",name):
        raise Error("invalid fact")
    vec = dump(await models.embed(name+" "+val))
    with db.tx() as t:
        t.run("""INSERT INTO facts VALUES(?,?,?,?,1,1) ON CONFLICT(owner,name) DO UPDATE SET
                 val=excluded.val,ver=facts.ver+1,active=1""",uid(),u,name,val)
        row = t.one("SELECT id,ver FROM facts WHERE owner=? AND name=?",u,name)
        t.run(f"""INSERT INTO vectors VALUES(?,?,{db.cast}) ON CONFLICT(id) DO UPDATE SET
                  ver=excluded.ver,vec=excluded.vec""",row["id"],row["ver"],vec)
        return row

def forget(db,u,name):
    with db.tx() as t:
        # Intentionally leave the stale vector to exercise the authoritative join.
        t.run("UPDATE facts SET active=0,val='',ver=ver+1 WHERE name=? AND owner=? AND active=1",name,u)

def recall(db,u,v):
    with db.tx() as t:
        hits = nearest(t,"""SELECT f.id,f.name,f.val,f.ver,v.vec FROM facts f JOIN vectors v
                    ON f.id=v.id AND f.ver=v.ver WHERE f.active=1 AND f.owner=?""",(u,),v,3)
    for h in hits:
        h.pop("vec",None)
    return hits

async def rebuild(db,models):
    with db.tx() as t:
        facts = t.all("SELECT * FROM facts WHERE active=1")
    for f in facts:
        vec = dump(await models.embed(f["name"]+" "+f["val"]))
        with db.tx() as t:
            t.run(f"""INSERT INTO vectors SELECT id,ver,{db.cast} FROM facts WHERE id=? AND ver=? AND active=1
                 ON CONFLICT(id) DO UPDATE SET vec=excluded.vec,ver=excluded.ver WHERE vectors.ver<=excluded.ver""",
                  vec,f["id"],f["ver"])
    with db.tx() as t:
        t.run("DELETE FROM vectors WHERE NOT EXISTS (SELECT 1 FROM facts WHERE facts.id=vectors.id AND active=1)")
