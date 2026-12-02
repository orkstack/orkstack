"""The Python provider fixture (docs/PROVIDER_CONTRACT.md).

test/fixtures/provider-bash/entry.sh's ordinary operations, written with the
standard library and nothing of OrkStack's: one operation, files in, files
out, an exit.
"""
import base64
import json
import os
import secrets

ASK = "/orkstack/service/ask/lanes/0"
ANSWER = "/orkstack/service/answer"
STATE = "/orkstack/service/state"
INPUT = "/orkstack/input"


def read_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def put(name, body):
    """Stage one file of the answer, then rename it into place."""
    tmp = os.path.join(ANSWER, "tmp", name)
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(body)
    os.rename(tmp, os.path.join(ANSWER, "lanes", "0", name))


def result(doc):
    """result.json last: it closes the exchange."""
    put("result.json", json.dumps(doc))


def subject():
    with open(os.path.join(ASK, "token"), encoding="utf-8") as f:
        payload = f.read().strip().split(".")[1]
    payload += "=" * (-len(payload) % 4)
    return json.loads(base64.urlsafe_b64decode(payload))["sub"]


def main():
    for d in (os.path.join(ANSWER, "tmp"), os.path.join(ANSWER, "lanes", "0")):
        os.makedirs(d, exist_ok=True)
    req = read_json(os.path.join(ASK, "request.json"))
    config = read_json(os.path.join(INPUT, "config.json"))
    lifetime = config.get("lifetimeSeconds", 3600)
    op = req.get("op")
    if op == "secret":
        value = config.get("secrets", {}).get(subject(), {}).get(req.get("locator"))
        if value is None:
            result({"schemaVersion": 1, "seq": 1, "ok": False, "error": {"class": "not_found", "code": "NO_SUCH_SECRET"}})
            return
        put("file-01", value)
        result({"schemaVersion": 1, "seq": 1, "ok": True, "files": [{"name": "value"}]})
    elif op in ("credential", "renew"):
        ns_path = os.path.join(STATE, "namespace")
        if op == "credential":
            with open(ns_path, "w", encoding="utf-8") as f:
                f.write(read_json(os.path.join(INPUT, "service.json"))["namespace"])
        if not os.path.exists(ns_path):
            result({"schemaVersion": 1, "seq": 1, "ok": False, "error": {"class": "invalid", "code": "NO_SESSION_STATE"}})
            return
        with open(ns_path, encoding="utf-8") as f:
            namespace = f.read()
        put("file-01", secrets.token_urlsafe(18))
        put("file-02", namespace)
        result({"schemaVersion": 1, "seq": 1, "ok": True, "lifetimeSeconds": lifetime,
                "files": [{"name": "password", "secret": True}, {"name": "namespace", "plain": True}]})
    elif op == "close":
        result({"schemaVersion": 1, "seq": 1, "ok": True})
    else:
        result({"schemaVersion": 1, "seq": 1, "ok": False, "error": {"class": "invalid", "code": "UNKNOWN_OPERATION"}})


if __name__ == "__main__":
    main()
