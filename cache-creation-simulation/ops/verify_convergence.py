#!/usr/bin/env python3
"""Verify PostgreSQL + Redis 4-point convergence for openai_simulate_cache_creation.

Safety guarantees:
  - Read-only inspection across PostgreSQL and Redis.
  - Never prints or logs account `credentials`, API keys, or secrets.
  - Handles PascalCase Go JSON keys inside Redis (`Extra`, `Status`, `Schedulable`).
"""

import argparse
import json
import subprocess
import sys
import time


def psql(pg_container: str, sql: str) -> str:
    cmd = [
        "docker",
        "exec",
        "-i",
        pg_container,
        "sh",
        "-c",
        'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -F "\t" -v ON_ERROR_STOP=1',
    ]
    return subprocess.check_output(cmd, input=sql, text=True).strip()


def rget(redis_container: str, key: str) -> str:
    return subprocess.check_output(
        ["docker", "exec", redis_container, "redis-cli", "GET", key],
        text=True,
    ).strip()


def parse_id_list(raw: str) -> list[int]:
    if not raw.strip():
        return []
    return [int(x.strip()) for x in raw.split(",") if x.strip()]


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify PG + Redis cache-creation convergence")
    parser.add_argument("--accounts", required=True, help="Comma-separated enabled account IDs (e.g. 1001,1002)")
    parser.add_argument("--exclude-accounts", default="", help="Comma-separated excluded account IDs that must remain unset")
    parser.add_argument("--pg-container", default="sub2api-postgres", help="PostgreSQL container name")
    parser.add_argument("--redis-container", default="sub2api-redis", help="Redis container name")
    parser.add_argument("--outbox-id", type=int, default=0, help="Minimum expected sched:outbox:watermark")
    parser.add_argument("--rev-before", default="", help="Previous sched:meta:rev:openai value to confirm change")
    parser.add_argument("--timeout", type=float, default=20.0, help="Polling timeout in seconds")
    args = parser.parse_args()

    enabled_ids = parse_id_list(args.accounts)
    excluded_ids = parse_id_list(args.exclude_accounts)
    all_ids = sorted(set(enabled_ids + excluded_ids))
    if not enabled_ids:
        print("ERROR: --accounts must contain at least one ID", file=sys.stderr)
        return 2

    deadline = time.time() + args.timeout
    converged = False
    rev_now = ""
    wm_now = -1

    while time.time() <= deadline:
        rev_now = rget(args.redis_container, "sched:meta:rev:openai")
        wm_raw = rget(args.redis_container, "sched:outbox:watermark")
        wm_now = int(wm_raw) if wm_raw.isdigit() else -1

        all_ok = True
        for aid in enabled_ids:
            for prefix in ("sched:acc", "sched:meta"):
                raw = rget(args.redis_container, f"{prefix}:{aid}")
                obj = json.loads(raw) if raw else {}
                extra = obj.get("Extra") or {}
                if extra.get("openai_simulate_cache_creation") is not True:
                    all_ok = False
                    break
        rev_ok = True if not args.rev_before else (bool(rev_now) and rev_now != args.rev_before)
        wm_ok = wm_now >= args.outbox_id
        if all_ok and rev_ok and wm_ok:
            converged = True
            break
        time.sleep(0.25)

    if not converged:
        print(
            f"ERROR: Redis convergence timed out (rev={rev_now}, watermark={wm_now}, target_outbox={args.outbox_id})",
            file=sys.stderr,
        )
        return 3

    id_csv = ",".join(str(i) for i in all_ids)
    pg_rows = psql(
        args.pg_container,
        f"""
        SELECT a.id, a.status, a.schedulable,
               a.extra->'openai_simulate_cache_creation' AS sim_cc,
               a.extra->'openai_simulate_cache_creation_keep_input' AS keep_in
        FROM accounts a
        WHERE a.id IN ({id_csv}) AND a.deleted_at IS NULL
        ORDER BY a.id;
        """,
    )

    print(f"REDIS_META_REV_OPENAI={rev_now}")
    print(f"REDIS_OUTBOX_WATERMARK={wm_now}")
    mismatch = False
    for line in pg_rows.splitlines():
        if not line.strip():
            continue
        aid_s, status, sched_s, pg_sim_s, pg_keep_s = line.split("\t", 4)
        aid = int(aid_s)
        pg_sched = sched_s == "t"
        pg_sim = json.loads(pg_sim_s) if pg_sim_s else None
        pg_keep = json.loads(pg_keep_s) if pg_keep_s else None

        acc_obj = json.loads(rget(args.redis_container, f"sched:acc:{aid}") or "{}")
        meta_obj = json.loads(rget(args.redis_container, f"sched:meta:{aid}") or "{}")
        acc_ex = acc_obj.get("Extra") or {}
        meta_ex = meta_obj.get("Extra") or {}

        expected_sim = None if aid in excluded_ids else True
        report = {
            "id": aid,
            "pg": {"status": status, "schedulable": pg_sched, "sim": pg_sim, "keep": pg_keep},
            "sched:acc": {
                "status": acc_obj.get("Status"),
                "schedulable": acc_obj.get("Schedulable"),
                "sim": acc_ex.get("openai_simulate_cache_creation"),
                "keep": acc_ex.get("openai_simulate_cache_creation_keep_input"),
            },
            "sched:meta": {
                "status": meta_obj.get("Status"),
                "schedulable": meta_obj.get("Schedulable"),
                "sim": meta_ex.get("openai_simulate_cache_creation"),
                "keep": meta_ex.get("openai_simulate_cache_creation_keep_input"),
            },
        }
        print(json.dumps(report, ensure_ascii=False))

        if (
            pg_sim != expected_sim
            or report["sched:acc"]["sim"] != expected_sim
            or report["sched:meta"]["sim"] != expected_sim
            or report["sched:acc"]["schedulable"] != pg_sched
            or report["sched:meta"]["schedulable"] != pg_sched
        ):
            mismatch = True

    if mismatch:
        print("ERROR: PG/Redis state mismatch detected", file=sys.stderr)
        return 4

    print("CONVERGENCE_AND_COCHECK_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
