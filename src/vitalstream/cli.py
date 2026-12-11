"""vitalstream CLI: feed | produce | stream | bench | serve | reset."""

from __future__ import annotations

import argparse
import json


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="vitalstream")
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("feed", help="PhysioNet 2012 -> clean + faulty device streams (data/feed)")
    f.add_argument("--raw", default="data/raw")
    sub.add_parser("produce", help="(re)create the topic and send the faulty stream to Kafka")
    s = sub.add_parser("stream", help="run the Spark job over everything in the topic")
    s.add_argument("--watermark", type=int, default=60, help="minutes")
    s.add_argument("--sink", choices=["exactly_once", "naive"], default="exactly_once")
    s.add_argument("--crash-after-batch", type=int)
    s.add_argument("--resume", action="store_true", help="keep the existing checkpoint")
    sub.add_parser("bench", help="watermark sweep + exactly-once experiments -> reports/bench.json")
    sub.add_parser("reset", help="drop and recreate the Postgres tables")
    v = sub.add_parser("serve")
    v.add_argument("--port", type=int, default=8600)
    a = p.parse_args(argv)

    if a.cmd == "feed":
        from .feed import build

        print(json.dumps(build(a.raw), indent=2))
    elif a.cmd == "produce":
        import pandas as pd

        from .kafka_io import produce, recreate_topic

        recreate_topic()
        print(produce(pd.read_parquet("data/feed/stream.parquet")))
    elif a.cmd == "stream":
        from .stream import StreamConfig, run

        cfg = StreamConfig(watermark_min=a.watermark, sink_mode=a.sink, crash_after_batch=a.crash_after_batch,
                           reset_checkpoint=not a.resume)
        print(json.dumps(run(cfg), indent=2))
    elif a.cmd == "bench":
        from .bench import main as bench

        r = bench()
        print(json.dumps({"sweep": [{k: s[k] for k in ("watermark_min", "late_readings_dropped", "vs_truth")}
                                    for s in r["watermark_sweep"]], "exactly_once": r["exactly_once"]}, indent=2))
    elif a.cmd == "reset":
        from .sink import reset

        reset()
    elif a.cmd == "serve":
        import uvicorn

        uvicorn.run("vitalstream.api:app", host="0.0.0.0", port=a.port)


if __name__ == "__main__":
    main()
