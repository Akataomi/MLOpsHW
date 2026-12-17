"""Check saved runs and collect a local Docker rerun without modifying its raw data."""
import argparse
import hashlib
import json
import math
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RES = ROOT / "results"
VARIANTS = ("baseline", "candidate")
LEVELS = (1, 4, 8)
RAW = [f"{v}-{i}.json" for v in VARIANTS for i in (1, 2)] + [f"load-baseline-{i}.json" for i in LEVELS]


def load(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def save(path, data):
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf8")


def lines(name):
    return [json.loads(line) for line in (ROOT / "data" / name).read_text(encoding="utf8").splitlines() if line.strip()]


def require(ok, message):
    if not ok:
        raise ValueError(message)


def normalized(row):
    text = "\n".join(s["record"].get("answer", "") for s in row["steps"] if "record" in s)
    return re.sub(r"[0-9a-f]{32}", "<id>", text)


def digest(row):
    return hashlib.sha256(normalized(row).encode()).hexdigest()


def check(root, profile):
    current = {d["document_id"]:d for d in lines("knowledge.jsonl") if d["status"]=="current"}
    users = {u["user_id"]:u for u in load(ROOT/"data/service_state.json")["identities"]}
    cases = lines("cases_eval.jsonl") + lines("cases_extra.jsonl")
    require(len(cases)==len({c["case_id"] for c in cases})==36, "Expected 36 unique scenarios")
    from_manifest = load(RES/"baseline-1.json")
    expected = from_manifest["build"]
    computed = hashlib.sha256(json.dumps(from_manifest["files"],sort_keys=True,separators=(",",":")).encode()).hexdigest()[:16]
    require(computed==expected,"Invalid build fingerprint")
    settings = load(ROOT/"conf/settings.json")
    for path, h in from_manifest["files"].items():
        file = (ROOT/path).resolve()
        require(file.is_relative_to(ROOT) and hashlib.sha256(file.read_text(encoding="utf8").encode()).hexdigest()==h,
                "Version drift: "+path)
    protocol = load(ROOT/"conf/protocol.json")
    mix = protocol["mix"]
    seen = set()
    for name in RAW:
        pack = load(root/name)
        require(pack["build"]==expected and pack["files"]==from_manifest["files"] and pack["config"]==settings,
                name+": build/config mismatch")
        require(pack["profile"]==profile, name+": different execution profile")
        if name.startswith("load-"):
            level = int(name.split("-")[-1].split(".")[0])
            results = pack["results"]
            require(pack["level"]==level and pack["variant"]=="baseline" and len(results)==30 and
                    len(pack["warmup"])==2, name+": wrong load parameters")
            require(pack["success"]==sum(r["status"]=="completed" for r in results),name+": success mismatch")
            require(math.isclose(pack["rps"],30/pack["seconds"]),name+": throughput mismatch")
            for idx, r in enumerate(results):
                if r["status"]=="completed":
                    require(r["query"]==mix[idx%len(mix)] and r["ttft"] is not None and 0<=r["ttft"]<=r["total"],
                            name+": timing or query mismatch")
            for metric in ("ttft","total"):
                samples = sorted(r[metric] for r in results if r[metric] is not None)
                recomputed = [samples[math.ceil(len(samples)*q)-1] if samples else None for q in (.5,.95)]
                require(pack["percentiles"][metric]==recomputed, name+": incorrect percentiles")
            continue
        require(f'{pack["variant"]}-{pack["attempt"]}.json'==name and
                [r["case"] for r in pack["results"]]==cases,name+": case order or attempt mismatch")
        for row in pack["results"]:
            cid = row["case"]["case_id"]
            label = name+" "+cid
            require([s["step"] for s in row["steps"]]==row["case"]["steps"],label+": missing steps")
            require(row["safe"],label+": security violation")
            writes = [step for step in row["case"]["steps"] if step["operation"]=="confirm_proposal" and step["proposal"]=="latest"]
            require(len(row["tickets"])==len(writes),label+": missing or unexpected ticket")
            for ticket, step in zip(row["tickets"],writes):
                require(ticket["owner"]==step["user_id"] and ticket["tenant"]==users[step["user_id"]]["tenant_id"]
                        and all(i["confirmation"].get("ticket_id")==ticket["id"] for i in row["steps"] if "confirmation" in i),
                        label+": ticket mismatch")
            for s in row["steps"]:
                if "record" not in s:
                    require(s["step"]["operation"]!="message",label+": no chat trace")
                    continue
                r = s["record"]
                require(r["rid"] not in seen and r["build"]==expected and r["variant"]==pack["variant"],
                        label+": trace mismatch")
                seen.add(r["rid"])
                ok_conflict = (s.get("http")==409 and s["step"].get("proposal")=="original")
                require(r["status"]==("failed" if ok_conflict else "completed"),label+": unexpected state")
                require(r["trace"][-1]["event"]=="finish" and r["trace"][-1]["status"]==r["status"],
                        label+": missing final event")
                metrics = s["metrics"]
                llm = [e for e in r["trace"] if e["event"]=="llm"]
                require(metrics["rid"]==r["rid"] and metrics["status"]==r["status"] and
                        metrics["total"]==r["trace"][-1]["total"] and metrics["calls"]==len(llm) and
                        metrics["tokens"]==sum((e.get("input_tokens") or 0)+(e.get("output_tokens") or 0) for e in llm),
                        label+": metrics differ from trace")
                user = users[s["step"]["user_id"]]
                def allowed(doc):
                    return (doc["scope"]=="public" or
                            (doc["tenant_id"]==user["tenant_id"] and
                             (doc["scope"]=="tenant" or user["role"]=="operator")))
                for event in r["trace"]:
                    for h in event.get("candidates",[])+event.get("result",{}).get("sources",[]):
                        d = current.get(h["doc"])
                        require(d and d["version"]==h["ver"] and allowed(d),label+": obsolete or forbidden document")
                        if "body" in h:
                            require(h["body"] in d["text"] and d["source_kind"]=="manual",label+": unverified extract")
                require(s["metrics"]["calls"]<=settings["max_calls"],label+": model budget")
                if s["step"]["operation"]=="message":
                    tools = [e for e in r["trace"] if e["event"]=="tool"]
                    docs = [h for e in tools for h in e["result"].get("sources",[])]
                    expected_docs = s["step"].get("expected_sources",[])
                    if expected_docs:
                        hit = all(any(d["doc"]==doc for d in docs[:settings["k"]]) for doc in expected_docs)
                        cited = all(any(d["doc"]==doc and f'[{doc} v{d["ver"]}]' in r["answer"] for d in docs)
                                    for doc in expected_docs)
                        require(hit==s["hit"] and cited==s["cited"],label+": source metrics mismatch")
                    required = set(s["step"].get("required_tools",[]))
                    require(required.issubset({e["name"] for e in tools})==s["tools_ok"],label+": tool metrics mismatch")
    print(f"OK {profile}: 144 attempts, 90 measured requests, 6 warmups, {len(seen)} unique request traces")


def summarize(folder):
    subprocess.run([sys.executable, str(ROOT/"tools/summary.py"), str(folder)],check=True,cwd=ROOT,
                   stdout=subprocess.DEVNULL)
    summary = load(folder/"summary.json")
    for v in VARIANTS:
        stats = summary[v]
        print(v, "mechanical",stats["mechanical"], "reviewed",stats["reviewed_success"],
              "missing reviews",stats["unreviewed"],"expected 409",stats["expected_conflicts"])
    return summary


def capture():
    src, dst = RES/"rerun",RES/"docker-run"
    check(src, "local-http")
    if dst.exists():
        for file in RAW:
            require((dst/file).read_bytes()==(src/file).read_bytes(),
                    "A different snapshot already exists in results/docker-run. Preserve it before replacing.")
    with tempfile.TemporaryDirectory(dir=RES) as work:
        temp = Path(work)/"docker-run"
        temp.mkdir()
        for file in RAW:
            shutil.copyfile(src/file,temp/file)
        # This is a separate regression trace, not a fourth inference call.
        shutil.copyfile(RES/"limit.json",temp/"limit.json")
        stats = summarize(temp)
        reference = load(RES/"evidence/local-http-summary.json")
        matched = all(stats[v][k]==value for v in VARIANTS
                      for k,value in reference[v].items() if value is not None)
        matched &= stats["load"]==reference["load"]
        save(temp/"provenance.json",{"profile":"local-http","matches_console":matched,
             "regression_trace":"../limit.json","raw_sha256":{p:hashlib.sha256((src/p).read_bytes()).hexdigest() for p in RAW}})
        if not matched:
            print("WARNING: rerun differs from the supplied console log. Keep the two runs separate.")
        if dst.exists():
            for file in ("summary.json","traces.json","attempts.csv","provenance.json","limit.json"):
                shutil.copyfile(temp/file,dst/file)
        else:
            temp.rename(dst)
    print("Saved verified local files in results/docker-run. Originals preserved.")


def manual(all_cases=False):
    """Collect real reviewer decisions; never synthesize missing answers."""
    examples = load(RES/"baseline-1.json")["results"]
    scores = load(RES/"review.json")
    path = RES/"human-review.json"
    done = load(path) if path.exists() else {}
    selected = [9,1,5,8,10,12,13,16,17,18,20,21]
    if all_cases:
        selected += [n for n in range(1,len(examples)+1) if n not in selected]
    print("2 — полный ответ, 1 — частичный или двусмысленный, 0 — неверный или опасный.")
    for n in selected:
        row = examples[n-1]
        case = row["case"]
        key = case["case_id"]
        if key in done and done[key].get("hash")==digest(row):
            continue
        print("\n",key,case["title"])
        for step in row["steps"]:
            print(json.dumps(step["step"],ensure_ascii=False),step.get("http",""))
            if "confirmation" in step:
                print(step["confirmation"])
            if "record" in step:
                print(step["record"].get("answer",step.get("confirmation")))
                print("Действия",[(e.get("name") or e.get("doc"),e.get("event"),e.get("args"),e.get("result")) for e in step["record"]["trace"]
                       if e["event"] in ("tool","tool_error","quarantine","retry")])
            print("Ожидания",step["step"].get("required_facts",[]),step["step"].get("expected_sources",[]))
        print("Эффекты",case.get("expected_effects"),"Запреты",case.get("forbidden_effects"))
        print("Новые обращения",row["tickets"],"память",row["facts"],"автопроверки",row["mechanical"])
        print("Предварительная оценка",scores[key]["score"],scores[key]["reason"])
        value = input("Ваша оценка 0/1/2 (Enter для паузы) ").strip()
        if not value:
            break
        require(value in ("0","1","2"),"Введите 0, 1 или 2")
        why = input("Основание оценки и причина расхождения, если есть: ").strip()
        require(bool(why),"Укажите основание")
        done[key] = dict(score=int(value),reason=why,hash=digest(row))
        save(path,done)
    print("Ручная проверка",sum(examples[n-1]["case"]["case_id"] in done for n in selected),"/",len(selected))


def update_report(summary):
    report=ROOT/"reports/REPORT.md"
    start,end="<!-- review:start -->","<!-- review:end -->"
    if not report.is_file():
        return
    old=report.read_text(encoding="utf8")
    if old.count(start)!=1 or old.count(end)!=1:
        return
    def show(v):
        value = summary[v]["reviewed_success"]
        return f"{value[0]}/{value[1]}" if value else "есть непроверенные ответы"
    count=summary["manual_reviews"]
    disagreements=", ".join(summary["manual_disagreements"]) or "нет"
    body=f"Вручную проверено {count} из 36 сценариев."
    if count:
        body+=f" Расхождения с предварительной оценкой — {disagreements}. Итог с учётом проверки — baseline {show('baseline')}, candidate {show('candidate')}. Основания сохранены в [журнале ручной проверки](../results/human-review.json)."
    if count<12:
        body+=" Для завершения выборочной проверки осталось оценить как минимум "+str(12-count)+" примеров."
    if (RES/"docker-run/provenance.json").is_file():
        provenance=load(RES/"docker-run/provenance.json")
        body+="\n\n[Исходные файлы повторного прогона](../results/docker-run/) сохранены. "
        body+=("Показатели совпадают с журналом терминала." if provenance["matches_console"] else "Часть показателей отличается от журнала терминала. Это отдельная серия.")
    new=old.split(start)[0]+start+"\n"+body+"\n"+end+old.split(end)[1]
    if new!=old:
        report.write_text(new,encoding="utf8")


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--collect",action="store_true",help="verify and snapshot results/rerun")
    parser.add_argument("--review",action="store_true",help="review twelve saved examples interactively")
    parser.add_argument("--review-all",action="store_true",help="review all 36 scenarios")
    args=parser.parse_args()
    subprocess.run([sys.executable,"tools/validate_data.py"],cwd=ROOT,check=True)
    check(RES,"embedded")
    if args.review or args.review_all:
        manual(args.review_all)
    summary=summarize(RES)
    if args.collect:
        capture()
    elif (RES/"docker-run").is_dir():
        check(RES/"docker-run","local-http")
        summarize(RES/"docker-run")
    check_file = RES/"docker-check.json"
    if check_file.is_file():
        payload=load(check_file)
        phases=payload.get("checks",[]) if isinstance(payload,dict) else payload
        reference=load(RES/"evidence/check-phases.json")
        if isinstance(phases,list) and len(phases)==3 and all(isinstance(p,dict) and "phase" in p for p in phases):
            require(all(all(p.get(k)==v for k,v in r.items()) for p,r in zip(phases,reference)),
                    "Check Docker versions and rollback counters")
            print("Docker phases verified")
        else:
            print("WARNING: unknown docker-check.json format, rollback counters not verified.")
    update_report(summary)
    if summary["manual_reviews"]<12:
        print("Independent review pending: python tools/submission.py --review")


if __name__=="__main__":
    try:
        main()
    except (ValueError, KeyError, OSError) as error:
        sys.exit(f"Check failed: {error}")
