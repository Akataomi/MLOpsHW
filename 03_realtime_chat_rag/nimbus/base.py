import hashlib
import json
import os
import re
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
def read(path):
    return (ROOT/path).read_text(encoding="utf8")

def rows(path):
    return [json.loads(s) for s in read(path).splitlines() if s.strip()]

def dump(obj):
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",",":"))

def sha(s):
    return hashlib.sha256(s.encode()).hexdigest()

def uid():
    return uuid4().hex

cfg = json.loads(read("conf/settings.json"))
state = json.loads(read("data/service_state.json"))
users = {u["user_id"]:u for u in state["identities"]}
prompt = read("prompts/choice.txt")
version = {p.relative_to(ROOT).as_posix():sha(p.read_text(encoding="utf8"))
           for folder in ("nimbus","conf","prompts","data") for p in sorted((ROOT/folder).glob("*"))
           if p.is_file() and p.suffix in (".py",".txt",".json",".jsonl")}
build = sha(dump(version))[:16]

class Error(Exception):
    def __init__(self, message, code=400):
        super().__init__(message)
        self.code = code

def auth(req):
    value = req.headers.get("authorization","")
    accounts = json.loads(os.environ.get("TOKENS","{}"))
    user = accounts.get(value[7:]) if value.startswith("Bearer ") and value[7:] else None
    if user not in users:
        raise Error("unauthorized",401)
    return users[user]

def safe(obj):
    s = dump(obj)
    for key in json.loads(os.getenv("TOKENS","{}")):
        if key:
            s = s.replace(dump(key)[1:-1],"[secret]")
    s = re.sub(r'(?i)(?:bearer\s+|sk-|api[_-]?key[=: ]+)[\w.-]+', '[secret]',s)
    return json.loads(re.sub(r'[\w.+-]+@[\w.-]+\.\w+', '[mail]', s))

SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (tenant TEXT PRIMARY KEY, data TEXT);
CREATE TABLE IF NOT EXISTS services (region TEXT, service TEXT, data TEXT, PRIMARY KEY(region,service));
CREATE TABLE IF NOT EXISTS tickets (id TEXT PRIMARY KEY, owner TEXT, tenant TEXT, data TEXT, idem TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS docs (doc TEXT, ver INT, part INT, scope TEXT, tenant TEXT, kind TEXT,
 title TEXT, body TEXT, vec VECTOR_TYPE, PRIMARY KEY(doc,ver,part));
CREATE TABLE IF NOT EXISTS facts (id TEXT PRIMARY KEY, owner TEXT, name TEXT, val TEXT, ver INT, active INT, UNIQUE(owner,name));
CREATE TABLE IF NOT EXISTS vectors (id TEXT PRIMARY KEY, ver INT, vec VECTOR_TYPE);
CREATE TABLE IF NOT EXISTS dialogs (id TEXT PRIMARY KEY, owner TEXT);
CREATE TABLE IF NOT EXISTS messages (rid TEXT PRIMARY KEY, dialog TEXT, question TEXT, answer TEXT, created DOUBLE PRECISION);
CREATE TABLE IF NOT EXISTS requests (rid TEXT PRIMARY KEY, owner TEXT, dialog TEXT, idem TEXT, digest TEXT,
 status TEXT, variant TEXT, build TEXT, trace TEXT, result TEXT, UNIQUE(owner,idem));
CREATE UNIQUE INDEX IF NOT EXISTS busy ON requests(dialog) WHERE status='running';
CREATE TABLE IF NOT EXISTS proposals (id TEXT PRIMARY KEY, owner TEXT, dialog TEXT, data TEXT, status TEXT, ticket TEXT);
"""

class Tx:
    def __init__(self, conn, pg):
        self.conn,self.pg = conn,pg

    def run(self,sql,*args):
        return self.conn.execute(sql.replace("?","%s") if self.pg else sql,args)

    def all(self,sql,*args):
        return [dict(r) for r in self.run(sql,*args).fetchall()]

    def one(self,sql,*args):
        r = self.run(sql,*args).fetchone()
        return dict(r) if r else None

class DB:
    def __init__(self,url=None):
        self.url = url or os.environ["DATABASE_URL"]
        self.pg = self.url.startswith("postgresql://")
        self.cast = "CAST(? AS vector)" if self.pg else "?"

    @contextmanager
    def tx(self):
        if self.pg:
            import psycopg
            from psycopg.rows import dict_row
            c = psycopg.connect(self.url,row_factory=dict_row,connect_timeout=4,options="-c statement_timeout=5000")
        else:
            c = sqlite3.connect(self.url)
            c.row_factory = sqlite3.Row
        try:
            yield Tx(c,self.pg)
            c.commit()
        except BaseException:
            c.rollback()
            raise
        finally:
            c.close()

    def init(self):
        with self.tx() as t:
            if self.pg:
                t.run("SELECT pg_advisory_xact_lock(21951)")
                t.run("CREATE EXTENSION IF NOT EXISTS vector")
            for sql in SCHEMA.replace("VECTOR_TYPE","vector(384)" if self.pg else "TEXT").split(";"):
                if sql.strip():
                    t.run(sql)
