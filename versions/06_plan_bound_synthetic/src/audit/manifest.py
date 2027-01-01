import json, hashlib, platform
from datetime import datetime, timezone
from pathlib import Path
import pyspark, importlib.metadata

def build_environment_manifest() -> dict:
    return {"created_at_utc": datetime.now(timezone.utc).isoformat(), "python": platform.python_version(),
            "pyspark": pyspark.__version__, "delta_spark": importlib.metadata.version("delta-spark"),
            "platform": platform.platform()}

def write_manifest(path: str) -> str:
    data = build_environment_manifest(); payload = json.dumps(data, indent=2, sort_keys=True)
    Path(path).write_text(payload + "\n", encoding="utf-8")
    return hashlib.sha256(payload.encode()).hexdigest()
