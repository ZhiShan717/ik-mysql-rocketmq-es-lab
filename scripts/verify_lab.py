#!/usr/bin/env python3
"""Real HTTP verification phases; never change ES settings or resend in retry.

Run create -> update; enable the real ES write block externally -> fail;
remove the block externally -> retry. Use the same --run-id for all phases.
"""

import argparse
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError
from urllib.request import Request, ProxyHandler, build_opener


V1 = {"name": "宫保鸡丁", "category": "川菜", "price": 28.5, "sales": 100, "status": "可售"}
V2 = {"name": "香辣鸡丁", "category": "川菜", "price": 32, "sales": 120, "status": "可售"}
BLOCKED = {"name": "青椒鸡丁", "category": "川菜", "price": 26, "sales": 30, "status": "可售"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


class Verification:
    def __init__(self, args):
        self.args = args
        self.opener = build_opener(ProxyHandler({}))
        self.records = []
        self.checks = {}

    def call(self, method, path, body=None, expected=200):
        raw = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        url = self.args.base_url.rstrip("/") + path
        request = Request(url, data=raw, method=method, headers={"Content-Type": "application/json"})
        try:
            with self.opener.open(request, timeout=20) as response:
                status, text = response.status, response.read().decode("utf-8")
        except HTTPError as error:
            status, text = error.code, error.read().decode("utf-8", errors="replace")
        response = json.loads(text) if text else None
        self.records.append({"method": method, "url": url, "request": body,
                             "status": status, "response": response,
                             "atMillis": int(time.time() * 1000)})
        require(status == expected, f"{method} {path}: expected HTTP {expected}, got {status}: {response}")
        return response

    def state(self, dish_id):
        return self.call("GET", f"/api/dishes/{dish_id}/state")

    def wait(self, dish_id, predicate):
        deadline = time.monotonic() + self.args.timeout
        state = None
        while time.monotonic() < deadline:
            state = self.state(dish_id)
            if predicate(state):
                return state
            time.sleep(0.5)
        raise ValueError(f"Timed out waiting for actual MQ/ES result for {dish_id}; final state={state}")

    def applied(self, state, event_id, version):
        rows = [row for row in state["outbox"] if row["eventId"] == event_id and row["status"] == "SENT"]
        return bool(rows) and any(
            attempt["source"] == "MQ" and attempt["eventId"] == event_id
            and attempt["msgId"] == rows[0]["msgId"] and attempt["outcome"] == "APPLIED"
            and attempt["dbVersion"] == version and attempt["esHttpStatus"] in (200, 201)
            for attempt in state["attempts"]
        ) and state["es"]["httpStatus"] == 200 and state["es"]["body"].get("_version") == version

    def exact_document(self, state, dish_id, values, version):
        expected = dict(values, id=dish_id, version=version)
        require(state["dish"] == expected, "MySQL dish does not match the submitted write/version")
        require(state["es"]["httpStatus"] == 200, "ES document is not available")
        require(state["es"]["body"]["_version"] == version, "ES external version differs from MySQL")
        require(state["es"]["body"]["_source"] == expected, "ES full source differs from MySQL")

    def create_or_update(self, dish_id, update):
        values, version, method = (V2, 2, "PUT") if update else (V1, 1, "POST")
        previous = self.state(dish_id)
        if update:
            self.exact_document(previous, dish_id, V1, 1)
        else:
            require(previous["dish"] is None and not previous["outbox"] and
                    previous["es"]["httpStatus"] == 404, "Use a fresh run-id for create")
        receipt = self.call(method, f"/api/dishes/{dish_id}", values, 200 if update else 201)
        require(receipt["dish"]["version"] == version, "Write response returned an unexpected version")
        event_id = receipt["eventId"]
        final = self.wait(dish_id, lambda state: self.applied(state, event_id, version))
        self.exact_document(final, dish_id, values, version)
        require(len(final["outbox"]) == version and
                all(row["status"] == "SENT" for row in final["outbox"]), "Outbox history is incomplete")
        self.checks = {"dishId": dish_id, "eventId": event_id, "version": version,
                       "state": final, "writeRequestCount": 1}
        print(f"MYSQL COMMIT + OUTBOX PASS dishId={dish_id} version={version} eventId={event_id}")
        attempts = [a for a in final["attempts"] if a["eventId"] == event_id and a["outcome"] == "APPLIED"]
        print(f"REAL MQ -> ES PASS msgId={attempts[-1]['msgId']} esVersion={version} name={values['name']}")

    def failure(self, dish_id):
        previous = self.state(dish_id)
        require(previous["dish"] is None and not previous["outbox"] and
                previous["es"]["httpStatus"] == 404, "Use a fresh failure dish/run-id")
        receipt = self.call("POST", f"/api/dishes/{dish_id}", BLOCKED, 201)
        event_id = receipt["eventId"]

        def failed(state):
            return any(row["eventId"] == event_id and row["status"] == "SENT" for row in state["outbox"]) and any(
                a["eventId"] == event_id and a["source"] == "MQ" and a["outcome"] == "FAILED"
                and a["esHttpStatus"] == 403 for a in state["attempts"])

        final = self.wait(dish_id, failed)
        require(final["dish"] == dict(BLOCKED, id=dish_id, version=1), "Failure did not retain the committed MySQL dish")
        require(len(final["outbox"]) == 1 and final["outbox"][0]["attempts"] == 1,
                "Failure experiment must publish one committed event once")
        row = final["outbox"][0]
        failures = [a for a in final["attempts"] if a["outcome"] == "FAILED" and a["esHttpStatus"] == 403]
        require(all(a["msgId"] == row["msgId"] for a in failures), "Failed callbacks do not match the sent MQ message")
        require(any(a["reconsumeTimes"] == 0 and "cluster_block_exception" in (a["error"] or "")
                    for a in failures), "Missing real initial ES write-block callback")
        require(final["es"]["httpStatus"] == 404 and final["es"]["body"].get("found") is False,
                "ES should have no document while the real index write block is enabled")
        self.checks = {"dishId": dish_id, "eventId": event_id, "state": final,
                       "writeRequestCount": 1, "initialFailure": failures[0]}
        print(f"REAL FAILURE PASS source=MQ msgId={row['msgId']} ES=403 outcome=FAILED")
        print("MYSQL retained; outbox=SENT; ES document absent; no second send. Remove the ES block externally.")

    def retry(self, dish_id):
        def retried(state):
            failures = [a for a in state["attempts"] if a["source"] == "MQ" and a["outcome"] == "FAILED"
                        and a["esHttpStatus"] == 403]
            return any(success["source"] == "MQ" and success["outcome"] == "APPLIED"
                       and success["msgId"] == failure["msgId"]
                       and success["eventId"] == failure["eventId"]
                       and success["reconsumeTimes"] > failure["reconsumeTimes"]
                       for failure in failures for success in state["attempts"])

        final = self.wait(dish_id, retried)
        self.exact_document(final, dish_id, BLOCKED, 1)
        require(len(final["outbox"]) == 1 and final["outbox"][0]["status"] == "SENT"
                and final["outbox"][0]["attempts"] == 1, "Outbox must not resend to fake broker retry")
        row = final["outbox"][0]
        failures = [a for a in final["attempts"] if a["source"] == "MQ" and a["outcome"] == "FAILED"
                    and a["esHttpStatus"] == 403 and a["msgId"] == row["msgId"]]
        successes = [a for a in final["attempts"] if a["source"] == "MQ" and a["outcome"] == "APPLIED"
                     and a["msgId"] == row["msgId"] and a["eventId"] == row["eventId"]
                     and a["reconsumeTimes"] > 0 and a["esHttpStatus"] in (200, 201)]
        require(failures and successes, "Missing same-msgId failure and actual broker redelivery success")
        require(successes[-1]["atMillis"] > failures[0]["atMillis"], "Retry evidence is not chronological")
        require(all(record["method"] == "GET" for record in self.records), "Retry phase must issue only reads")
        self.checks = {"dishId": dish_id, "state": final, "matchedFailure": failures[0],
                       "matchedSuccess": successes[-1], "writeRequestCount": 0}
        print(f"BROKER RETRY PASS same msgId={row['msgId']} reconsumeTimes={successes[-1]['reconsumeTimes']}")
        print("source=MQ; ES APPLIED; only GET requests in this phase; outbox send attempts still 1")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["create", "update", "fail", "retry"])
    parser.add_argument("--base-url", default=os.environ.get("APP_URL", "http://127.0.0.1:18086"))
    parser.add_argument("--run-id", default="20261211_R1")
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--output", required=True, help="save actual HTTP evidence, including on failure")
    args = parser.parse_args()
    verification = Verification(args)
    result = {"phase": args.phase, "runId": args.run_id, "baseUrl": args.base_url, "status": "failed"}
    exit_code = 1
    try:
        require(re.fullmatch(r"[A-Za-z0-9_-]{1,40}", args.run_id), "Invalid run-id")
        require(args.timeout > 0, "timeout must be positive")
        health = verification.call("GET", "/api/health")
        require(health["status"] == "UP" and health["mysqlSelect1"] == 1, "Application/MySQL health failed")
        dish_id = ("RETRY-" if args.phase in ("fail", "retry") else "SYNC-") + args.run_id
        if args.phase in ("create", "update"):
            verification.create_or_update(dish_id, args.phase == "update")
        elif args.phase == "fail":
            verification.failure(dish_id)
        else:
            verification.retry(dish_id)
        result["status"] = "passed"
        exit_code = 0
        print(f"PHASE {args.phase.upper()} PASSED")
    except Exception as failure:
        result["error"] = str(failure)
        print(f"FAIL: {failure}", file=sys.stderr)
    result["checks"] = verification.checks
    result["httpRecords"] = verification.records
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Saved actual HTTP evidence: {output}")
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
