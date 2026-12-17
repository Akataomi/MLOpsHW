"""One GPU worker. Run separately on the host, no user data persistence."""
import asyncio
import json
import os
from functools import lru_cache
from pathlib import Path

import torch
from aiohttp import web
from transformers import AutoModelForCausalLM, AutoTokenizer, AutoModel

cfg = json.loads(Path("conf/settings.json").read_text())
offline = os.getenv("HF_HUB_OFFLINE") == "1"
device = "cuda:0"


def load():
    global tokenizer, model, encoder, words
    args = dict(revision=cfg["revision"], local_files_only=offline)
    tokenizer = AutoTokenizer.from_pretrained(cfg["llm"], use_fast=False, **args)
    model = AutoModelForCausalLM.from_pretrained(cfg["llm"], torch_dtype=torch.float16,
        device_map={"":device}, weights_only=True, **args).eval()
    args = dict(revision=cfg["encoder_revision"], local_files_only=offline)
    words = AutoTokenizer.from_pretrained(cfg["encoder"], **args)
    encoder = AutoModel.from_pretrained(cfg["encoder"], **args).eval()
    torch.set_num_threads(3)
    print("ready", torch.cuda.get_device_name(), torch.cuda.memory_allocated(), flush=True)


@torch.inference_mode()
def embedding(text):
    batch = words(text, return_tensors="pt", truncation=True, max_length=256)
    pooled = encoder(**batch).last_hidden_state.mean(dim=1)
    return torch.nn.functional.normalize(pooled)[0].tolist()


@torch.inference_mode()
def choose(prompt, labels):
    ids = tokenizer.encode(prompt)
    if len(ids) > cfg["max_tokens"] or not labels or len(labels)>9 or any(s not in "ABCDEFGHX" for s in labels):
        raise ValueError("context limit")
    options = [tokenizer.encode(x, add_special_tokens=False)[-1] for x in labels]
    assert len(set(options)) == len(labels)
    inp = torch.tensor([ids], device=device)
    logits = model(input_ids=inp, use_cache=False, num_logits_to_keep=1).logits[0,-1,options]
    probs = logits.float().softmax(0).tolist()
    return dict(choice=labels[probs.index(max(probs))], probabilities=dict(zip(labels,probs)),
                input_tokens=len(ids), output_tokens=1, gpu_peak_bytes=torch.cuda.max_memory_allocated())


def server():
    load()
    app = web.Application(client_max_size=65536)
    lock = asyncio.Lock()

    async def handle(req):
        if req.method == "GET":
            return web.json_response({"model":cfg["llm"],"revision":cfg["revision"],"encoder":cfg["encoder"]})
        payload = await req.json()
        async with lock:
            try:
                if "text" in payload:
                    result = {"vector":await asyncio.to_thread(embedding, payload["text"])}
                else:
                    result = await asyncio.to_thread(choose,payload["prompt"],payload["labels"])
            except ValueError as exc:
                raise web.HTTPBadRequest(text=str(exc))
        return web.json_response(result)

    app.router.add_get("/health",handle)
    app.router.add_post("/infer",handle)
    return app


if __name__ == "__main__":
    web.run_app(server(),host=os.getenv("BIND","127.0.0.1"),port=8097)
