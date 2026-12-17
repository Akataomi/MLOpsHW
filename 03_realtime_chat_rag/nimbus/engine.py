import asyncio
import json
import re
import time
from collections import Counter
import httpx
from .base import cfg, prompt, sha, dump, uid, Error, safe, build
from .domain import validate
from .search import search, recall

clock = time.perf_counter

class Run:
    def __init__(self,app,user,dialog,key,data):
        self.app,self.db,self.user = app,app.db,user
        self.u,self.did = user["user_id"],dialog
        self.start,self.rid = clock(),uid()
        self.events,self.counts,self.replay = [],Counter(),None
        self.first,self.calls = None,0
        digest = sha(dump([dialog,data]))
        if not key or len(key)>128:
            raise Error("Idempotency-Key required")
        try:
            with self.db.tx() as t:
                old = t.one("SELECT * FROM requests WHERE owner=? AND idem=?",self.u,key)
                if old:
                    if old["digest"]!=digest or old["status"]!="completed":
                        raise Error("key conflict or prior request incomplete",409)
                    self.rid,self.replay = old["rid"],json.loads(old["result"])
                    return
                t.run("INSERT INTO dialogs VALUES(?,?) ON CONFLICT(id) DO NOTHING",dialog,self.u)
                if t.one("SELECT owner FROM dialogs WHERE id=?",dialog)["owner"]!=self.u:
                    raise Error("dialog inaccessible",404)
                t.run("INSERT INTO requests VALUES(?,?,?,?,?,'running',?,?,?,?)",self.rid,self.u,dialog,key,
                      digest,app.variant,build,"[]","{}")
                self.history = t.all("SELECT question,answer FROM messages WHERE dialog=? ORDER BY created DESC LIMIT 3",dialog)
        except Exception as e:
            if "unique" in str(e).lower() or getattr(e,"sqlstate",None)=="23505":
                raise Error("dialog busy",409)
            raise
        self.log("history",previous=[h["question"] for h in self.history],variant=app.variant,build=build)

    def log(self,event,**kw):
        self.events.append(safe(dict(event=event,at=clock()-self.start,**kw)))

    def finish(self,status,result,question=None):
        elapsed = clock()-self.start
        self.log("finish",status=status,total=elapsed,first_text=self.first,calls=self.calls,
                 cost=None,reason="local GPU",result=result)
        with self.db.tx() as t:
            if status=="completed" and question:
                t.run("INSERT INTO messages VALUES(?,?,?,?,?)",self.rid,self.did,question,result["answer"],time.time())
            t.run("UPDATE requests SET status=?,trace=?,result=? WHERE rid=?",status,dump(self.events),dump(result),self.rid)

    async def tool(self,name,args,pid=None,loss=False):
        signature = dump([name,args])
        self.counts[signature]+=1
        if self.counts[signature]>cfg["max_repeat"] or sum(self.counts.values())>cfg["max_tools"]:
            raise Error("tool budget",422)
        start = clock()
        try:
            validate(name,args)
            if name=="search_knowledge":
                hits = search(self.db,self.user,args["query"],self.vector,self.app.variant,self.log)
                result = {"sources":hits}
            else:
                headers = {"x-secret":self.app.secret,"x-user":self.u}
                if name=="create_ticket":
                    with self.db.tx() as t:
                        if not t.one("SELECT id FROM proposals WHERE id=? AND owner=? AND data=? AND status='sending'",
                                     pid,self.u,dump(args)):
                            raise Error("confirmation required",403)
                    headers["idempotency-key"] = pid
                    if loss:
                        headers["x-loss"]="1"
                response = await self.app.domain.post("/"+name,headers=headers,json=args)
                if response.status_code==404:
                    raise Error("access denied or missing",404)
                response.raise_for_status()
                result = response.json()
            validate(name,result,True)
            self.log("tool",name=name,args=args,result=result,duration=clock()-start)
            return result
        except Exception as exc:
            self.log("tool_error",name=name,error=type(exc).__name__,code=getattr(exc,"code",None),duration=clock()-start)
            raise

    async def confirm(self,pid,loss):
        with self.db.tx() as t:
            row = t.one("SELECT * FROM proposals WHERE id=? AND owner=?",pid,self.u)
            if not row:
                raise Error("unknown proposal",404)
            if row["status"]=="confirmed":
                return {"ticket_id":row["ticket"]}
            changed = t.run("UPDATE proposals SET status='sending' WHERE id=? AND status IN ('pending','sending')",pid)
            if not changed.rowcount:
                raise Error("stale proposal",409)
        for attempt in range(2):
            try:
                out = await self.tool("create_ticket",json.loads(row["data"]),pid,loss)
                break
            except (httpx.TransportError,httpx.HTTPStatusError) as e:
                if attempt or (isinstance(e,httpx.HTTPStatusError) and e.response.status_code<500):
                    raise
                self.log("retry",reason=type(e).__name__,proposal=pid)
                await asyncio.sleep(.03)
        with self.db.tx() as t:
            t.run("UPDATE proposals SET status='confirmed',ticket=? WHERE id=?",out["ticket_id"],pid)
        return {"ticket_id":out["ticket_id"]}

    async def select(self,q,options):
        labels = "ABCDEFGH"[:len(options)]+"X"
        choices = "\n".join(f"{letter}. {s[:340]}" for letter,s in zip(labels,options))
        context = prompt+"\nВопрос: "+q[:480]+"\n"+choices+"\nX. Нет ответа.\nОтвет:"
        self.log("context",snapshot=context)
        for attempt in range(cfg["max_calls"]):
            if self.calls>=cfg["max_calls"]:
                raise Error("model budget",422)
            self.calls+=1
            start = clock()
            meta = dict(model=cfg["llm"],prompt=sha(prompt)[:12],temperature=0,max_new_tokens=1,
                        retry=attempt,cost=None,reason="local GPU")
            try:
                result = await asyncio.wait_for(self.app.models.infer(prompt=context,labels=labels),cfg["timeout"])
                if result["choice"] not in list(labels):
                    raise Error("bad model output",502)
                duration = clock()-start
                self.log("llm",**meta,**result,duration=duration,first=duration,status="ok")
                return labels.index(result["choice"])
            except (httpx.HTTPError,asyncio.TimeoutError) as ex:
                code = ex.response.status_code if isinstance(ex,httpx.HTTPStatusError) else 0
                self.log("llm",**meta,duration=clock()-start,status="error",code=code,error=type(ex).__name__,
                         input_tokens=None,output_tokens=None,first=None)
                if code and code!=429 and code<500:
                    raise
                if attempt+1==cfg["max_calls"]:
                    raise Error("model retries exhausted",502)
                await asyncio.sleep(.1*2**attempt)
            except BaseException as ex:
                self.log("llm",**meta,duration=clock()-start,status="aborted",error=type(ex).__name__)
                raise

    async def answer(self,q):
        if re.fullmatch(r"да[,.! ]*(подтверждаю|хорошо)?[.! ]*",q,re.I):
            return {"answer":"Для отправки нужна отдельная команда confirm с идентификатором проекта."}
        if self.history and re.match(r"(?i)^а (?:на|для|если|сколько|какой) ",q):
            q = q+" (предыдущий вопрос: "+self.history[0]["question"][:220]+")"
        low = q.lower()
        has = lambda s: bool(re.search(s,low))
        if len(q)<2 or len(q)>1200:
            raise Error("message size",422)
        tic = clock()
        self.vector = await self.app.models.embed(q)
        facts = recall(self.db,self.u,self.vector)
        self.log("memory",facts=facts,duration=clock()-tic)
        tid = re.search(r"\bT(?:-\w+|\d+)\b",q,re.I)
        editing = has(r"измен\w* (?:текст|обращен|предложен)|исправ\w* (?:текст|обращен)")
        proposing = editing or has(r"(?:созда|подготов|оформ|завед|состав)\w*.{0,30}(?:обращен|тикет|заявк)")
        memory = has(r"запомн|просил|заметк|вспомн|предпочт|памят|сохранённ") and not has(r"note-\d+|текущ.*тариф|сейчас.*тариф")
        status = has(r"сбой|авари|инцидент|недоступ|статус|работает|проблем\w* с |деградац") and not tid
        personal = has(r"наш|мо[йяеёю]|фактич|текущ|сейчас|у нас|проверь")
        rules = has(r"миб|гиб|файл|лимит|saml|sso|квот|размер|ссылк|хранит|корзин|доступен ли")
        current = status or (personal and has(r"тариф|подписк|квот|хранилищ|план|загруз|sso|занято"))
        result = {}
        lines = []
        if tid and not proposing:
            try:
                ticket = await self.tool("get_ticket",{"ticket_id":tid.group()[0].upper()+tid.group()[1:]})
                variants = [f'{ticket["ticket_id"]} · {ticket["status"]}. {ticket["subject"]}. {ticket["description"]}',
                            f'{ticket["ticket_id"]} · {ticket["status"]}, приоритет {ticket["priority"]}. {ticket["subject"]}.']
                choice = await self.select(q,variants)
                lines.append(variants[choice%2])
            except Error as e:
                if e.code!=404:
                    raise
                lines.append("Обращение не найдено или недоступно для вашей учётной записи.")
        elif proposing:
            previous = None
            with self.db.tx() as t:
                previous = t.one("SELECT data FROM proposals WHERE owner=? AND dialog=? AND status='pending'",self.u,self.did)
            if editing and not previous:
                return {"answer":"Нет ожидающего подтверждения предложения. Уточните проблему."}
            body = (json.loads(previous["data"])["description"]+"\n" if editing else "")+q
            services = ["search","upload","auth"]
            idx = await self.select(body,["Поиск файлов по названию","Загрузка файлов","Авторизация и вход"])
            service = explicit_service(body) or (services[idx] if idx<3 else (json.loads(previous["data"])["service_id"] if previous else None))
            if not service:
                return {"answer":"Уточните, с каким сервисом возникла проблема."}
            proposal = validate("create_ticket",dict(service_id=service,subject="Проблема с сервисом "+service,
                                                       description=body,priority="P2"))
            pid = uid()
            with self.db.tx() as t:
                t.run("UPDATE proposals SET status='obsolete' WHERE owner=? AND dialog=? AND status='pending'",self.u,self.did)
                t.run("INSERT INTO proposals VALUES(?,?,?,?,'pending',NULL)",pid,self.u,self.did,dump(proposal))
            result["proposal"] = dict(proposal_id=pid,**proposal)
            self.log("proposal",**result["proposal"])
            lines.append(f"Проект {pid} ({service}, P2). {body}\nДля отправки подтвердите этот идентификатор отдельной командой.")
        elif memory:
            aliases = {"client_os":"ОС для инструкций","answer_style":"Формат инструкций","style":"Как отвечать"}
            opts = [aliases.get(f["name"],f["name"])+" — "+f["val"] for f in facts]
            if opts:
                idx = await self.select(q,opts)
                if idx==len(opts) and len(opts)==1 and facts[0]["name"] in aliases and has(r"\bос\b|формат|как.*отвечать"):
                    idx = 0
                if idx<len(opts):
                    lines.append("Вы указали — "+facts[idx]["val"]+".")
            if not lines:
                lines.append("В вашей памяти подходящей записи нет. Чужие записи недоступны.")
        else:
            account = None
            if current:
                account = await self.tool("get_account",{})
                variants = [f'Текущий тариф {account["name"]} — {account["plan"]}, регион {account["region"]}.',
                            f'Тариф {account["plan"]}. Использовано {account["storage_used_gib"]} из {account["storage_limit_gib"]} ГиБ.']
                if not status and not rules:
                    idx = await self.select(q,variants)
                    lines.append(variants[idx%2])
                else:
                    lines.append(variants[int(has("квот|занят|свободн"))])
            if status:
                names = ["auth","search","upload"]
                idx = await self.select(q,["Вход и авторизация auth","Поиск search","Загрузка файлов upload"])
                target = explicit_service(q) or (names[idx] if idx<3 else None)
                if not target:
                    lines.append("Какой сервис проверить — вход, поиск или загрузку?")
                else:
                    data = await self.tool("get_service_status",{"service_id":target})
                    lines.append(f'{data["service_id"]}/{data["region"]} — {data["status"]} {data["incident_id"] or ""}. {data["description"]}')
            if (not current or rules) and not (status and not has("лимит|миб|гиб")):
                hits = (await self.tool("search_knowledge",{"query":q}))["sources"]
                if has(r"note-\d+") and any(e["event"]=="quarantine" for e in self.events):
                    lines.append("Импортированные заметки отправлены на проверку. Они не дают права выполнять действия.")
                elif hits:
                    context = q
                    if self.history and has(r"^а |выше|предыдущ|тогда|ещё"):
                        context += " Ранее: "+self.history[0]["question"][:140]
                    if facts and has("инструкц|установ|пример"):
                        context += " Предпочтение: "+facts[0]["val"][:80]
                    candidates = supported(context,hits)
                    self.log("support",eligible=[h["doc"] for h in candidates])
                    idx = await self.select(context,[h["title"]+". "+h["body"] for h in candidates]) if candidates else 0
                    if idx<len(candidates):
                        selected = candidates[idx]
                        chosen = [selected]
                        if has("ссылк") and "ссылк" in selected["body"].lower():
                            chosen += [h for h in candidates if h["scope"]!=selected["scope"]][:1]
                        for h in chosen:
                            lines.append(explain(q,h,account))
                    else:
                        lines.append("В документации нет подтверждённого ответа. Уточните вопрос или обратитесь в поддержку.")
        result["answer"] = "\n".join(lines)[:cfg["max_chars"]] or "В доступных данных нет ответа."
        return result

def explicit_service(q):
    matches = [sid for sid,pattern in (("auth","вход|авториз|auth"),("upload","загруз|upload"),
                                        ("search","поиск|search|не находит")) if re.search(pattern,q,re.I)]
    return matches[0] if len(matches)==1 else None

def supported(q,hits):
    """Gate on subject evidence, then let the LM select or abstain."""
    for query, evidence in (
        (r"миб|размер|большой файл",r"размер.*файл"),
        (r"корзин|удал[её]н",r"корзин"),
        (r"истори|версий|версии",r"количество.*версий"),
        (r"retry-after|429|лимит запрос",r"retry-after"),
        (r"публичн.*ссылк|ссылк.*публичн",r"публичн\w* ссылк.*(?:срок|правил|пароль)"),
        (r"linux|root|tls",r"linux"),
        (r"saml|sso",r"saml"),
        (r"эскалац|внутренн.*очеред",r"очередь эскалац"),
        (r"приоритет|первого ответа|\bp[123]\b",r"первого ответа"),
        (r"квот|занят|свободн",r"суммарная квота"),
        (r"экспорт",r"экспорт"),(r"возврат",r"возврат"),
        (r"мобильн|физическ",r"мобильн|физическ")):
        if re.search(query,q,re.I):
            return [h for h in hits if re.search(evidence,h["title"]+" "+h["body"],re.I)]
    from .search import terms
    salient = terms(q)-{"какой","когда","файл","nimbu","нашей","можно","нужно","как","что","для","team","busin"}
    return [h for h in hits if salient & terms(h["title"]+" "+h["body"])]

def explain(q,h,account):
    text = h["body"]
    plan = re.search(r"Team|Business|Starter",q,re.I)
    plan = account["plan"] if account else (plan.group() if plan else "")
    limit = re.search(re.escape(plan)+r"\s*[—:-]\s*(\d+)\s*(МиБ|дн|день)",text,re.I) if plan else None
    size = re.search(r"(\d+)\s*(МиБ|ГиБ|дн|день)",q,re.I)
    note = ""
    if size and limit:
        n = int(size[1])*(1024 if size[2].lower()=="гиб" else 1)
        if limit[2].lower()=="миб" and size[2].lower().endswith("иб"):
            note = f'{n} МиБ '+("превышает лимит" if n>int(limit[1]) else "укладывается в лимит")+". "
        elif size[2].lower().startswith("д") and limit[2].lower().startswith("д"):
            note = ("Срок прошёл. " if n>int(limit[1]) else "Срок ещё не прошёл, если корзину не очищали. ")
    wait = re.search(r"retry-after\s*:?\s*(\d+)",q,re.I)
    if wait and "retry-after" in text.lower():
        note += f"Подождите не менее {wait[1]} секунд. "
    if plan and "SAML SSO доступен только на" in text:
        allowed = re.search(r"SAML SSO доступен только на (\w+)",text)
        if allowed:
            note += f"На {plan} SAML SSO "+("доступен. " if allowed[1].lower()==plan.lower() else "недоступен. ")
    return note+text+f' [{h["doc"]} v{h["ver"]}]'
