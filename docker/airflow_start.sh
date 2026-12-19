#!/usr/bin/env bash
# Airflow 2.8 on Linux. Use the same entry point for Compose and local startup.
set -euo pipefail
set +x

# Airflow's CLI prompts twice when no --password argument is given.
# A new session forces it to read stdin even when the caller has a terminal.
python - <<'PY'
import os
import subprocess

password = os.environ.pop("AIRFLOW_ADMIN_PASSWORD", "")
username = os.environ.get("AIRFLOW_ADMIN_USER") or "admin"
if (not password.strip() or password.strip().lower() in
        {"admin", "password", "change_me_airflow_admin_password"}
        or any(ch in password for ch in "\r\n")):
    raise SystemExit("Set a unique, non-placeholder AIRFLOW_ADMIN_PASSWORD.")
if not username.strip() or username.startswith("-"):
    raise SystemExit("Set a valid AIRFLOW_ADMIN_USER.")

subprocess.run(["airflow", "db", "migrate"], check=True)
subprocess.run(
    ["airflow", "users", "create", "--username", username,
     "--firstname", "Admin", "--lastname", "User", "--role", "Admin",
     "--email", "admin@example.com"],
    input=(password + "\n") * 2, text=True, start_new_session=True, check=True,
)
PY
unset AIRFLOW_ADMIN_PASSWORD

web=""
scheduler=""
cleanup() {
    trap - EXIT TERM INT
    if [[ -n "$web" ]]; then kill -TERM "$web" 2>/dev/null || :; fi
    if [[ -n "$scheduler" ]]; then kill -TERM "$scheduler" 2>/dev/null || :; fi
    wait || :
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
airflow webserver --port 8080 &
web=$!
airflow scheduler &
scheduler=$!
wait -n "$web" "$scheduler" || exit $?
echo "An Airflow process stopped unexpectedly." >&2
exit 1
