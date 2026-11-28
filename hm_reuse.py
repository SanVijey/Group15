"""Reuse validated upstream layers from completed, immutable run directories."""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import shutil
import sys
from pathlib import Path

import pyspark

from hm_common import _source_fingerprint
from hm_medallion_pipeline import HMMedallionPipeline

LOGGER = logging.getLogger("hm_medallion_pipeline")
CODE_DIR = Path(__file__).resolve().parent


def _digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode("utf-8")).hexdigest()


def _keys(pipeline: HMMedallionPipeline) -> tuple[str, str]:
    sources = {}
    for stem in ("transactions_train", "articles", "customers"):
        path = pipeline._find_source(stem)
        sources[stem] = {"name": path.name, "sha256": _source_fingerprint(path)}
    runtime = {
        "pyspark": pyspark.__version__,
        "python": sys.version,
        "master": pipeline.master,
        "settings": {
            key: os.environ.get(key)
            for key in ("SPARK_HOME", "JAVA_HOME", "SPARK_DRIVER_MEMORY",
                        "SPARK_EXECUTOR_MEMORY", "SPARK_SHUFFLE_PARTITIONS",
                        "PYSPARK_SUBMIT_ARGS", "DAT535_CACHE_RUNTIME_VERSION")
        },
    }
    bronze = _digest({
        "version": 1,
        "sources": sources,
        "limit_rows": pipeline.limit_rows,
        "runtime": runtime,
        "code": {
            name: _source_fingerprint(CODE_DIR / name)
            for name in ("hm_common.py", "hm_bronze.py", "hm_medallion_pipeline.py",
                         "hm_reuse.py", "run_pipeline.py")
        },
    })
    silver = _digest({"bronze": bronze, "code": _source_fingerprint(CODE_DIR / "hm_silver.py")})
    return bronze, silver


def _candidate(path: Path, bronze_key: str, silver_key: str) -> tuple[int, str] | None:
    manifest_path = path / "_reuse.json"
    ready_path = path / "_READY.json"
    if not manifest_path.is_file() or not ready_path.is_file():
        return None
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        ready = json.loads(ready_path.read_text(encoding="utf-8"))
        if manifest["version"] != 1 or manifest["bronze_key"] != bronze_key:
            return None
        quality_name = manifest["quality_report"]
        if (not isinstance(quality_name, str) or Path(quality_name).parent != Path("quality")
                or ready["quality_report"] != quality_name):
            raise ValueError("Invalid quality report reference")
        quality = json.loads((path / quality_name).read_text(encoding="utf-8"))
        if quality.get("quality_passed") is not True:
            raise ValueError("Silver quality gate did not pass")
        for table in ("transactions", "articles", "customers"):
            versions = list((path / "bronze" / table).glob("source_version=*/_SUCCESS"))
            if not versions:
                raise ValueError(f"Missing completed Bronze {table}")
        if not (path / "_ingestion_config.json").is_file() or not (path / "raw").is_dir():
            raise ValueError("Missing Bronze metadata or archived inputs")
        if manifest["silver_key"] == silver_key:
            for table in ("master_transactions", "rejected_transactions"):
                if not (path / "silver" / table / "_SUCCESS").is_file():
                    raise ValueError(f"Missing completed Silver {table}")
            return 2, quality_name
        return 1, quality_name
    except (OSError, ValueError, KeyError, TypeError) as exc:
        LOGGER.warning("Skipping unusable reuse candidate %s: %s", path, exc)
        return None


def run_with_reuse(pipeline: HMMedallionPipeline) -> None:
    output = pipeline.output_dir
    if output.exists():
        raise FileExistsError(f"Reuse requires a new output directory: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    bronze_key, silver_key = _keys(pipeline)
    selected = None
    for path in sorted(output.parent.iterdir(), reverse=True):
        if path.is_dir() and path != output:
            candidate = _candidate(path, bronze_key, silver_key)
            if candidate and (selected is None or candidate[0] > selected[1][0]):
                selected = (path, candidate)
                if candidate[0] == 2:
                    break

    stages = ("bronze", "silver", "gold")
    quality_report = f"quality/{pipeline.batch_id}.json"
    if selected:
        source, (level, old_quality) = selected
        with (source / "_run.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if _candidate(source, bronze_key, silver_key) != (level, old_quality):
                raise RuntimeError(f"Reuse candidate changed during selection: {source}")
            output.mkdir()
            for name in ("bronze", "raw"):
                shutil.copytree(source / name, output / name)
            shutil.copy2(source / "_ingestion_config.json", output / "_ingestion_config.json")
            if level == 2:
                shutil.copytree(source / "silver", output / "silver")
                (output / "quality").mkdir()
                shutil.copy2(source / old_quality, output / old_quality)
                quality_report = old_quality
                stages = ("gold",)
            else:
                stages = ("silver", "gold")
        LOGGER.info("Reusing %s from %s; running %s", "Bronze and Silver" if level == 2 else "Bronze", source, stages)
    else:
        LOGGER.info("No compatible completed upstream layers; running all stages")

    def publish_reuse_metadata() -> None:
        if _keys(pipeline) != (bronze_key, silver_key):
            raise RuntimeError("Inputs or upstream code changed during the run; output not published")
        manifest = {
            "version": 1, "bronze_key": bronze_key, "silver_key": silver_key,
            "quality_report": quality_report,
            "reused_from": str(selected[0]) if selected else None,
            "stages_run": list(stages),
        }
        temporary = output / "_reuse.partial"
        temporary.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        temporary.replace(output / "_reuse.json")

    pipeline.run(stages=stages, quality_report=quality_report, on_success=publish_reuse_metadata)
