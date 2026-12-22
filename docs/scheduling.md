# Scheduling AirSense Daily

`src/run_pipeline.py` runs Bronze → Silver → Gold → SQL Reconciliation in order, logs duration and row counts, writes `data/pipeline_last_run.json`, and exits non-zero if any step fails.

## Option 1: macOS `cron` (simplest)

1. Create a logs directory:

   ```bash
   mkdir -p /Users/harshit/airsense/data/logs
   ```

2. Open your crontab editor:

   ```bash
   crontab -e
   ```

3. Add this line to run daily at **07:00 IST** (uses absolute paths so cron finds `.venv` and Homebrew Java):

   ```cron
   0 7 * * * JAVA_HOME=/opt/homebrew/opt/openjdk /Users/harshit/airsense/.venv/bin/python /Users/harshit/airsense/src/run_pipeline.py >> /Users/harshit/airsense/data/logs/pipeline.log 2>&1
   ```

4. Confirm it is saved:

   ```bash
   crontab -l
   ```

5. Check logs after a run:

   ```bash
   tail -n 50 /Users/harshit/airsense/data/logs/pipeline.log
   ```

> **Note:** On macOS, `cron` skips jobs if your MacBook is asleep at 07:00.

## Option 2: macOS `launchd` (handles sleep/wake better)

Save a plist file at `~/Library/LaunchAgents/com.airsense.pipeline.plist`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN"
  "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>com.airsense.pipeline</string>
  <key>ProgramArguments</key>
  <array>
    <string>/Users/harshit/airsense/.venv/bin/python</string>
    <string>/Users/harshit/airsense/src/run_pipeline.py</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict>
    <key>JAVA_HOME</key>
    <string>/opt/homebrew/opt/openjdk</string>
  </dict>
  <key>StartCalendarInterval</key>
  <dict>
    <key>Hour</key><integer>7</integer>
    <key>Minute</key><integer>0</integer>
  </dict>
  <key>StandardOutPath</key>
  <string>/Users/harshit/airsense/data/logs/pipeline.log</string>
  <key>StandardErrorPath</key>
  <string>/Users/harshit/airsense/data/logs/pipeline.log</string>
</dict>
</plist>
```

Load it:

```bash
launchctl load ~/Library/LaunchAgents/com.airsense.pipeline.plist
```

## Production Alternative (for interviews)
In production teams, this same script (`run_pipeline.py`) or its individual layer functions would be scheduled with **Airflow**, **Prefect**, **Dagster**, or **GitHub Actions** (`on: schedule: cron: '30 1 * * *'` UTC = 07:00 IST) for retries, alerting, and run history UIs.
