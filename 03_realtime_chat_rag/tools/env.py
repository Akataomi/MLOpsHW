import json
import secrets
from pathlib import Path

p = Path(".env")
if not p.exists():
    state = json.loads(Path("data/service_state.json").read_text(encoding="utf8"))
    keys = {secrets.token_hex(24):x["user_id"] for x in state["identities"]}
    with p.open("x",encoding="utf8") as f:
        print("DB_PASS="+secrets.token_hex(24),file=f)
        print("DOMAIN_SECRET="+secrets.token_hex(32),file=f)
        print("TOKENS='"+json.dumps(keys,separators=(",",":"))+"'",file=f)
        print("FAULTS=0",file=f)
