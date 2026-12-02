# VM push: raw archive → Databricks volume

The production pipeline (not in this repo) archives each night's raw files as
`/srv/raw_archive/<YYYY-MM-DD>/<dataset>.csv.gz`. This service copies them to
`/Volumes/workspace/raw/ecda/<date>/` at 04:00 SGT, 75 minutes after the
production load. It is a separate systemd unit, so a Databricks problem can
never affect production.

See `push.sh` for the ordering and `_DONE` marker rules.

## Install (on the VM, as root)

```bash
# 1. Code
git clone https://github.com/GavinSin/ecda-lakehouse.git /opt/ecda-lakehouse
chmod +x /opt/ecda-lakehouse/vm/push.sh

# 2. Credentials: a token with scopes files:read + files:write only, 90-day lifetime
install -m 600 -o root -g root /dev/null /etc/ecda-databricks.env
cat > /etc/ecda-databricks.env <<'EOF'
DATABRICKS_HOST=https://<your-workspace>.cloud.databricks.com
DATABRICKS_TOKEN=<token>
EOF

# 3. Units
ln -sf /opt/ecda-lakehouse/vm/ecda-databricks-push.service /etc/systemd/system/
ln -sf /opt/ecda-lakehouse/vm/ecda-databricks-push.timer   /etc/systemd/system/
systemctl daemon-reload

# 4. First run by hand (pushes the whole archive), then enable the timer
systemctl start ecda-databricks-push.service
journalctl -u ecda-databricks-push -n 50 --no-pager
systemctl enable --now ecda-databricks-push.timer
systemctl list-timers ecda-databricks-push.timer
```

The `databricks` CLI must be on the default PATH (e.g. `/usr/local/bin/databricks`).

## Token renewal

Create a new token, update `/etc/ecda-databricks.env`, run the service once by
hand to check it, then revoke the old token.

## Re-push a date

`rm /var/lib/ecda-databricks-push/<date>` and start the service. Files are
overwritten in place. Auto Loader does not re-read a file it has already
ingested unless `cloudFiles.allowOverwrites` is set, so re-pushing only helps
for dates bronze has not loaded yet.
