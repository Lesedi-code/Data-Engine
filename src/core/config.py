import os
import yaml
import logging


DEFAULT_CONFIG = {
    "directories": {
        "raw": "Data/raw",
        "silver_staging": "Data/silver_staging",
        "quarantine": "Data/quarantine",
        "gold": "Data/gold",
        "delta": "Data/delta_lake",
    },
    "engine": {
        "zero_copy_arrow": True,
        "batch_auto_approve": True,
        "duckdb_path": "data_engine.duckdb",
    },
    "ai_gate": {
        "default_model": "gemma4:e4b",
        "max_retries": 2,
        "timeout_seconds": 60,
    },
    "ingestion": {
        "chunk_size_mb": 50,
        "auto_sniff_sample_size": 100000,
    },
}


def load_config(path: str = "config/pipeline.yaml") -> dict:
    """Loads declarative YAML pipeline matrix with robust path resolution and defaults."""
    if not os.path.exists(path):
        alt_path = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))), path)
        if os.path.exists(alt_path):
            path = alt_path
        else:
            logging.warning(f"Configuration file not found at {path}. Using default configuration.")
            return {k: (dict(v) if isinstance(v, dict) else v) for k, v in DEFAULT_CONFIG.items()}

    try:
        with open(path, "r", encoding="utf-8") as f:
            cfg = yaml.safe_load(f) or {}
        for section, defaults in DEFAULT_CONFIG.items():
            if section not in cfg or not isinstance(cfg[section], dict):
                cfg.setdefault(section, dict(defaults))
            else:
                for key, val in defaults.items():
                    cfg[section].setdefault(key, val)
        return cfg
    except Exception as e:
        logging.error(f"Error parsing configuration YAML at {path}: {e}")
        return {k: (dict(v) if isinstance(v, dict) else v) for k, v in DEFAULT_CONFIG.items()}
