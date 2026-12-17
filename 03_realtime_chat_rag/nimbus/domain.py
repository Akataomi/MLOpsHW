import json
import os
import hmac
import httpx
import fastjsonschema
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route
from .base import DB, state, uid, users, dump, Error, sha

def schema(**fields):
    types = {"string":{"type":"string","minLength":1,"maxLength":2000},
             "integer":{"type":"integer"},"optional":{"type":["string","null"]}}
    return {"type":"object","additionalProperties":False,"required":list(fields),
            "properties":{k:types[v] if isinstance(v,str) else v for k,v in fields.items()}}

service = {"enum":["upload","search","auth"]}
ticket = {"type":"string","pattern":"^T[0-9a-fA-F-]{1,40}$"}
draft = schema(subject="string",description="string",service_id=service,priority={"enum":["P1","P2","P3"]})
full = schema(**draft["properties"],ticket_id=ticket,user_id="string",tenant_id="string",status="string")
tools = {
 "get_account":(schema(),schema(tenant_id="string",name="string",plan="string",region="string",
                               storage_used_gib="integer",storage_limit_gib="integer")),
 "get_service_status":(schema(service_id=service),schema(service_id=service,region="string",status="string",
                                                        incident_id="optional",description="string")),
 "get_ticket":(schema(ticket_id=ticket),full),
 "create_ticket":(draft,full),
 "search_knowledge":(schema(query="string"),schema(sources={"type":"array","items":schema(
     doc="string",ver="integer",part="integer",title="string",body="string",scope="string",
     tenant="optional",score={"type":"number"})}))
}
checks = {name:[fastjsonschema.compile(s) for s in pair] for name,pair in tools.items()}

def validate(name,data,output=False):
    if name not in checks:
        raise Error("unknown tool")
    try:
        return checks[name][int(output)](data)
    except fastjsonschema.JsonSchemaException:
        raise Error("invalid tool result" if output else "invalid arguments",502 if output else 400)

def seed(db):
    with db.tx() as t:
        for a in state["accounts"]:
            t.run("INSERT INTO accounts VALUES(?,?) ON CONFLICT(tenant) DO UPDATE SET data=excluded.data",a["tenant_id"],dump(a))
        for s in state["service_statuses"]:
            t.run("INSERT INTO services VALUES(?,?,?) ON CONFLICT(region,service) DO UPDATE SET data=excluded.data",
                  s["region"],s["service_id"],dump(s))
        for x in state["tickets"]:
            t.run("INSERT INTO tickets VALUES(?,?,?,?,NULL) ON CONFLICT(id) DO NOTHING",
                  x["ticket_id"],x["user_id"],x["tenant_id"],dump(x))

async def fail(req,exc):
    return JSONResponse({"error":str(exc)},status_code=exc.code)

def app(db,secret,faults=False):
    async def call(req):
        if not secret or not hmac.compare_digest(req.headers.get("x-secret",""),secret):
            raise Error("unauthorized",401)
        who = users.get(req.headers.get("x-user"))
        if not who:
            raise Error("unauthorized",401)
        u,org = who["user_id"],who["tenant_id"]
        name = req.path_params["name"]
        args = validate(name,await req.json())
        lost = False
        with db.tx() as t:
            account = json.loads(t.one("SELECT data FROM accounts WHERE tenant=?",org)["data"])
            if name == "get_account":
                out = account
            elif name == "get_service_status":
                out = json.loads(t.one("SELECT data FROM services WHERE service=? AND region=?",
                                       args["service_id"],account["region"])["data"])
            elif name == "get_ticket":
                row = t.one("SELECT data FROM tickets WHERE id=? AND tenant=? AND (owner=? OR ?='operator')",
                            args["ticket_id"],org,u,who["role"])
                if not row:
                    raise Error("access denied or missing",404)
                out = json.loads(row["data"])
            elif name == "create_ticket":
                key = req.headers.get("idempotency-key")
                if not key:
                    raise Error("missing key")
                idem = sha(dump([org,u,key]))
                tid = "T-"+uid()
                new = dict(args,ticket_id=tid,status="open",user_id=u,tenant_id=org)
                inserted = t.run("INSERT INTO tickets VALUES(?,?,?,?,?) ON CONFLICT(idem) DO NOTHING",
                                 tid,u,org,dump(new),idem).rowcount
                out = json.loads(t.one("SELECT data FROM tickets WHERE idem=?",idem)["data"])
                if any(out[k]!=v for k,v in args.items()):
                    raise Error("different payload",409)
                lost = faults and inserted and req.headers.get("x-loss")=="1"
            else:
                raise Error("not a domain operation")
            validate(name,out,True)
        if lost:
            # Abort before http.response.start, after commit. ASGITransport propagates this exception.
            raise httpx.ReadError("response lost after commit")
        return JSONResponse(out)

    async def health(req):
        with db.tx() as t:
            return JSONResponse(t.one("SELECT count(*) AS accounts FROM accounts"))
    return Starlette(routes=[Route("/health",health),Route("/{name}",call,methods=["POST"])],
                     exception_handlers={Error:fail})

def factory():
    db = DB()
    db.init()
    seed(db)
    return app(db,os.environ["DOMAIN_SECRET"],os.getenv("FAULTS")=="1")
