"""保存真实IK分词结果；在扩展词典安装前后分别执行。仅使用Python标准库。"""
import argparse
import json
from pathlib import Path
import urllib.request


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["baseline", "custom"])
    parser.add_argument("--url", default="http://127.0.0.1:19200")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    records = []
    for analyzer in ("ik_smart", "ik_max_word"):
        for text in ("宫保鸡丁", "螺蛳粉"):
            body = {"analyzer": analyzer, "text": text}
            request = urllib.request.Request(args.url.rstrip("/") + "/_analyze",
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers={"Content-Type": "application/json"}, method="POST")
            with opener.open(request, timeout=30) as response:
                result = json.load(response)
                records.append({"request": body, "httpStatus": response.status, "response": result})
            tokens = [item["token"] for item in result["tokens"]]
            print(f"{args.phase} {analyzer} {text}: {tokens}")
            if args.phase == "custom" and text == "螺蛳粉":
                assert "螺蛳粉" in tokens, "自定义整词未被识别"
                if analyzer == "ik_smart":
                    assert tokens == ["螺蛳粉"], "智能模式仍将目标词拆开"
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps({"phase": args.phase, "records": records},
                                ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print("Actual responses saved:", output)


if __name__ == "__main__":
    main()
