"""Run from the homework directory: python tools/check_docker.py"""
import json
import os
import secrets
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main():
    project = "nimbus-check-" + secrets.token_hex(6)
    env = dict(os.environ, DB_PASS=secrets.token_hex(20), DOMAIN_SECRET=secrets.token_hex(24),
               TOKENS=json.dumps({secrets.token_hex(24): "alice"}), CONFIG="baseline")
    cmd = ["docker", "compose", "-p", project, "-f", "compose.yaml", "-f", "compose.check.yaml"]

    def run(*params, capture=False):
        return subprocess.run(cmd + list(params), check=True, cwd=ROOT, env=env,
                              text=True, stdout=subprocess.PIPE if capture else None).stdout

    def inside(*params, capture=False):
        return run("exec", "-T", "agent", "python", *params, capture=capture)

    run("config", "--quiet")
    if "--config-only" in sys.argv:
        print("Compose config OK")
        return
    subprocess.run(["docker", "version", "--format", "{{.Server.Version}}"], check=True)
    evidence = []
    try:
        run("up", "--build", "--wait", "-d", "agent")
        inside("tools/validate_data.py")
        inside("-m", "unittest", "discover", "-s", "tests", "-v")
        for phase in ("baseline-start", "candidate", "baseline-back"):
            env["CONFIG"] = phase.split("-")[0]
            if phase != "baseline-start":
                run("up", "--no-deps", "--force-recreate", "--wait", "-d", "agent")
            inside("-m", "nimbus.ops", "seed")
            if phase == "candidate":
                inside("-m", "nimbus.ops", "rebuild")
            result = json.loads(inside("-m", "tools.check_http", phase, capture=True))
            print(result, flush=True)
            evidence.append(result)
    finally:
        # The project name is generated for this run and never reused.
        run("down", "--volumes")
    target = ROOT / "results" / "docker-check.json"
    target.parent.mkdir(exist_ok=True)
    target.write_text(json.dumps({"model": "contract-test", "checks": evidence}, indent=2)+"\n",
                      encoding="utf8")
    print("Docker checks passed:", target)


if __name__ == "__main__":
    try:
        main()
    except (FileNotFoundError, subprocess.CalledProcessError) as error:
        sys.exit(f"Docker check failed: {error}")
