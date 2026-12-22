# AirSense

An air quality data pipeline for **Kolkata, Delhi, Mumbai, Bengaluru, and Chennai**, built step by step with PySpark and Delta Lake.

## Project Environment (Verified)

| Component | Version / Location |
| --- | --- |
| OS | macOS 26.2 (Darwin 25.2.0, `arm64`) |
| Python | 3.13.7 (`/opt/homebrew/bin/python3`) |
| Java | OpenJDK 25.0.2 (`/opt/homebrew/opt/openjdk`) |
| PySpark | `4.3.0` |
| Delta Lake (`delta-spark`) | `4.5.0` (`io.delta:delta-spark_4.3_2.13:4.5.0`) |
| Git | 2.49.0 |

> **Why these versions?** Spark 4.3 supports Python 3.10–3.13 and Java 17/21/25, and `delta-spark 4.5.0` targets Spark 4.3 directly (with Scala 2.13).

## Folder Structure

```text
airsense/
├── config/        # City coordinates and pipeline configuration (upcoming)
├── dashboard/     # Streamlit dashboard (upcoming)
├── data/          # Local Delta tables (ignored by Git)
├── docs/          # Diagrams and notes (upcoming)
├── sql/           # Spark SQL analytics queries (upcoming)
├── src/           # Pipeline source code
│   └── verify_delta.py
├── tests/         # Unit and data-quality tests (upcoming)
├── .gitignore
├── README.md
└── requirements.txt
```

## Setup

1. Create and activate the virtual environment:

   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   ```

2. Install dependencies:

   ```bash
   pip install -r requirements.txt
   ```

3. Set `JAVA_HOME` (Homebrew's OpenJDK is not auto-detected by macOS's `java_home`):

   ```bash
   export JAVA_HOME="/opt/homebrew/opt/openjdk"
   export PATH="$JAVA_HOME/bin:$PATH"
   ```

   (`src/verify_delta.py` also falls back to `/opt/homebrew/opt/openjdk` automatically if `JAVA_HOME` is unset.)

## Verify Spark + Delta Lake

```bash
python src/verify_delta.py
```

This creates a temporary Delta table containing the five cities, checks that `_delta_log/` is written, reads the data back, verifies the rows match, and cleans up the temp folder.
