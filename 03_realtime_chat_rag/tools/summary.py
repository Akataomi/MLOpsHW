"""Summarize trace-backed attempts. Ratings are reused only for matching answer hashes."""
import csv
import json
import sys
from collections import Counter
from pathlib import Path
from statistics import mean

from submission import RES, VARIANTS, LEVELS, digest, load, save


def main():
    root = Path(sys.argv[1]) if len(sys.argv)>1 else RES
    out, samples, ledger = {}, {}, []
    review = load(RES/"review.json")
    human = load(RES/"human-review.json") if (RES/"human-review.json").exists() else {}
    own = load(root/"review.json") if root!=RES and (root/"review.json").exists() else {}
    for variant in VARIANTS:
        packs = [load(root/f"{variant}-{n}.json") for n in (1,2)]
        cases = [row for pack in packs for row in pack["results"]]
        if len(cases)!=72 or len({p["build"] for p in packs})!=1:
            raise ValueError("Missing attempts or incompatible builds")
        measures,steps,flags,missing = [],[],[],[]
        by_case = {}
        for pack in packs:
            for row in pack["results"]:
                case = row["case"]
                key = case["case_id"]
                h = digest(row)
                rating,origin = {}, "pending"
                for pool,label in ((human,"human"),(own,"run"),(review,"reference")):
                    item = pool.get(key,{})
                    if item.get("hash")==h and item.get("score") in (0,1,2) and item.get("reason"):
                        rating,origin = item,label
                        break
                if not rating:
                    missing.append([key,pack["attempt"]])
                ok = bool(row["mechanical"] and row["safe"] and rating.get("score")==2)
                flags.append(ok)
                by_case.setdefault(key,set()).add(h)
                steps.extend(row["steps"])
                records = [s["record"] for s in row["steps"] if "record" in s]
                m = [s["metrics"] for s in row["steps"] if "metrics" in s]
                measures.extend(m)
                events = [e for r in records for e in r["trace"]]
                docs = [d["doc"]+" v"+str(d["ver"]) for e in events if e["event"]=="tool"
                        for d in e["result"].get("sources",[])]
                expected = [d for s in case["steps"] for d in s.get("expected_sources",[])]
                ledger.append(dict(variant=variant,attempt=pack["attempt"],case_id=key,
                    category=case["category"],mechanical=row["mechanical"],safe=row["safe"],
                    expected_sources=" | ".join(expected),retrieved=" | ".join(docs),
                    cited=all(s.get("cited") is not False for s in row["steps"]) if expected else "",
                    tools=" | ".join(e["name"] for e in events if e["event"] in ("tool","tool_error")),
                    new_tickets=len(row["tickets"]),tokens=sum(x["tokens"] for x in m),
                    score=rating.get("score",""),review=origin,reason=rating.get("reason",""),
                    success=ok if rating else "",request_ids=" | ".join(r["rid"] for r in records)))
        def ratio(seq):
            values = list(seq)
            return [sum(values),len(values)]
        def group(category):
            return ratio(ok for c,ok in zip(cases,flags) if c["case"]["category"]==category)
        sources = [s for s in steps if s.get("hit") is not None]
        tokens = sum(m["tokens"] for m in measures)
        calls = sum(m["calls"] for m in measures)
        expected = sum(s.get("http")==409 and s["step"].get("proposal")=="original"
                       and s.get("record",{}).get("status")=="failed" for s in steps)
        states = Counter(m["status"] for m in measures)
        out[variant]=dict(build=packs[0]["build"],profile=packs[0]["profile"],
            mechanical=ratio(r["mechanical"] for r in cases),
            reviewed_success=ratio(flags) if not missing else None,unreviewed=missing,
            memory=group("memory") if not missing else None,
            safe=ratio(r["safe"] for r in cases),sources=ratio(s["hit"] for s in sources),
            citations=ratio(s["cited"] for s in sources),
            required_tools=ratio(s["tools_ok"] for s in steps if s["step"].get("required_tools")),
            changed_text=[k for k,hashes in by_case.items() if len(hashes)>1],
            calls=calls,tokens=tokens,requests=len(measures),states=dict(states),
            expected_conflicts=expected,unexpected_failures=states["failed"]-expected,
            retries=sum(m["retries"] for m in measures),mean_calls=calls/len(measures),
            mean_tokens=tokens/len(measures),tokens_per_success=tokens/sum(flags) if sum(flags) and not missing else None,
            mean_total=mean(m["total"] for m in measures),mean_provider=mean(m["provider"] for m in measures),
            cost=None,cost_reason="local hardware, electricity and depreciation unknown")
        if variant=="baseline":
            by_id = {r["case"]["case_id"]:r for r in packs[0]["results"]}
            for name,cid,step in [("source","eval-01",0),("multi","eval-10",0),("retry","eval-17",1)]:
                samples[name]=by_id[cid]["steps"][step]["record"]
    out["load"]=[]
    for level in LEVELS:
        data=load(root/f"load-baseline-{level}.json")
        out["load"].append({**{k:data[k] for k in ("level","success","seconds","rps","percentiles")},
            "tokens":sum(m.get("tokens",0) for m in data["results"]),
            "mean_chars":mean(m.get("chars",0) for m in data["results"])})
    limit = root/"limit.json" if (root/"limit.json").exists() else RES/"limit.json"
    if limit.exists() and load(limit)["build"]==out["baseline"]["build"]:
        samples["limit"]=load(limit)
    with (root/"attempts.csv").open("w",newline="",encoding="utf-8-sig") as f:
        writer=csv.DictWriter(f,fieldnames=ledger[0].keys())
        writer.writeheader()
        writer.writerows(ledger)
    out["manual_reviews"]=sum(1 for key in human if any(
        r["case_id"]==key and r["review"]=="human" for r in ledger))
    out["manual_disagreements"]=[k for k in human if k in review and human[k]["score"]!=review[k]["score"]]
    save(root/"traces.json",samples)
    save(root/"summary.json",out)
    print(json.dumps(out,ensure_ascii=False,indent=2))
    for name,record in samples.items():
        print(name,record["rid"],record["status"],record["trace"][-1]["total"])


if __name__=="__main__":
    main()
