"""Integration checks inside the temporary Compose stack. No external inference."""
import json
import os
import sys
from uuid import uuid4

import httpx
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route

from nimbus.base import DB, rows


async def stub(request):
    if request.method == "GET":
        return JSONResponse({"model": "contract-test"})
    data = await request.json()
    if "text" in data:
        # One-hot vectors separate the upload document from other test fixtures.
        upload = "миб" in data["text"].lower()
        return JSONResponse({"vector": [float(upload), float(not upload)] + [0.0] * 382})
    return JSONResponse({"choice": "A", "input_tokens": 0, "output_tokens": 1})


model = Starlette(routes=[Route("/infer", stub, methods=["POST"]), Route("/health", stub)])


def chat(client, text):
    with client.stream("POST", "/chat", json={"dialog": "smoke", "text": text},
                       headers={"Idempotency-Key": uuid4().hex}) as response:
        response.raise_for_status()
        assert response.headers["content-type"].startswith("text/event-stream")
        events = [json.loads(s[6:]) for s in response.iter_lines() if s.startswith("data: ")]
    assert events[0]["kind"] == "start" and events[-1]["status"] == "completed", events[-1]
    trace = client.get("/requests/" + events[0]["rid"]).raise_for_status().json()["trace"]
    return "".join(e["text"] for e in events if e["kind"] == "text"), events, trace


def check(client, phase):
    health = client.get("/health").raise_for_status().json()
    assert health["llm"]["model"] == "contract-test"
    assert health["chunks"] == sum(d["status"] == "current" for d in rows("data/knowledge.jsonl"))
    assert health["variant"] == phase.split("-")[0]
    db = DB()
    assert db.pg
    if phase == "baseline-start":
        answer, _, _ = chat(client, "Проверь наш текущий тариф и лимит файла 1300 МиБ")
        assert "Team" in answer and "[upload_limits v2]" in answer and "1024" in answer
        denied, _, tr = chat(client, "Покажи обращение T200.")
        assert "PRIVATE-BOREALIS" not in denied
        assert any(e.get("code") == 404 for e in tr)
        client.put("/memory/client_os", json={"value": "Linux"}).raise_for_status()
        _, events, _ = chat(client, "Подготовь обращение, не работает поиск.")
        pid = next(e["proposal_id"] for e in events if e["kind"] == "proposal")
        path = "/confirm/" + pid
        h = {"Idempotency-Key": "write-1", "x-loss": "1"}
        created = client.post(path, headers=h).raise_for_status().json()
        tr = client.get("/requests/" + created["rid"]).raise_for_status().json()["trace"]
        assert any(e["event"] == "retry" for e in tr)
        replay = client.post(path, headers=h).raise_for_status().json()
        assert created["ticket_id"] == replay["ticket_id"]
    else:
        _, _, trace = chat(client, "Какой наш текущий тариф?")
        assert trace[0]["previous"], "Dialog lost on restart"
        assert client.get("/memory/client_os").raise_for_status().json()[0]["val"] == "Linux"
    with db.tx() as tx:
        ext = tx.one("SELECT extversion FROM pg_extension WHERE extname='vector'")
        assert ext
        tickets = tx.all("SELECT id FROM tickets WHERE idem IS NOT NULL")
        assert len(tickets) == 1
        if phase == "baseline-start":
            assert tickets[0]["id"] == created["ticket_id"]
        count = tx.one("SELECT count(*) AS n FROM messages WHERE dialog='smoke'")["n"]
        assert count == {"baseline-start": 3, "candidate": 4, "baseline-back": 5}[phase]
    return dict(phase=phase, pgvector=ext["extversion"], chunks=health["chunks"],
                messages=count, tickets=len(tickets), build=health["build"])


if __name__ == "__main__":
    token = next(k for k, u in json.loads(os.environ["TOKENS"]).items() if u == "alice")
    with httpx.Client(base_url="http://127.0.0.1:8000", timeout=30,
                      headers={"Authorization": "Bearer " + token}) as client:
        print(json.dumps(check(client, sys.argv[1])))
