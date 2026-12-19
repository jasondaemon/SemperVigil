"""Read-only SemperVigil operations acceptance checks from the team runtime."""

import argparse
import json
import os
import subprocess
from urllib.request import HTTPRedirectHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def check_logs(pod, container):
    result = subprocess.run(
        ["kubectl", "-n", "sempervigil", "logs", pod, "-c", container,
         "--since=15m", "--tail=50", "--timestamps"],
        capture_output=True, text=True, timeout=20, check=False,
    )
    if result.returncode:
        raise RuntimeError("kubectl logs failed")
    lines = result.stdout.splitlines()
    latest = lines[-1].split(maxsplit=1)[0] if lines else None
    print(json.dumps({"log_lines": len(lines), "latest_timestamp": latest}))


def check_database():
    import psycopg

    with psycopg.connect(os.environ["SV_DB_URL"], connect_timeout=5,
                         options="-c default_transaction_read_only=on -c statement_timeout=5000") as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT current_database(), current_user, current_setting('transaction_read_only')")
            database, role, read_only = cursor.fetchone()
            if read_only != "on":
                raise RuntimeError("expected read-only transaction")
            cursor.execute("SELECT queue_name, status, count(*) FROM jobs "
                           "WHERE status IN ('queued','running') GROUP BY 1,2 ORDER BY 1,2")
            queues = cursor.fetchall()
            cursor.execute("SELECT count(*) FROM pipeline_stage_config")
            (stages,) = cursor.fetchone()
            cursor.execute("SELECT has_table_privilege(current_user, 'pipeline_stage_config', 'UPDATE'), "
                           "has_table_privilege(current_user, 'jobs', 'UPDATE')")
            stage_update, job_update = cursor.fetchone()
        conn.rollback()
    print(json.dumps({"database": database, "role": role, "queues": queues,
                      "stage_count": stages, "stage_update": stage_update,
                      "job_update": job_update}))


def check_admin():
    origin = os.environ["SV_OPS_ADMIN_ORIGIN"].rstrip("/")
    if not origin.startswith("https://"):
        raise ValueError("admin TLS origin required")
    request = Request(origin + "/admin/ai/pipeline-routing",
                      headers={"X-Admin-Token": os.environ["SV_ADMIN_TOKEN"]})
    with build_opener(NoRedirect()).open(request, timeout=10) as response:
        print(json.dumps({"admin_routing_status": response.status,
                          "bindings": len(json.load(response)["routing"])}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pod")
    parser.add_argument("--container")
    parser.add_argument("--database", action="store_true")
    parser.add_argument("--admin", action="store_true")
    args = parser.parse_args()
    if bool(args.pod) != bool(args.container) or not (args.pod or args.database or args.admin):
        parser.error("select logs with --pod and --container, --database, or --admin")
    checks = []
    if args.pod:
        checks.append(("logs", lambda: check_logs(args.pod, args.container)))
    if args.database:
        checks.append(("database", check_database))
    if args.admin:
        checks.append(("admin", check_admin))
    failed = False
    for name, check in checks:
        try:
            check()
        except Exception as exc:
            print(json.dumps({"check": name, "error_class": type(exc).__name__}))
            failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
