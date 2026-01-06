import logging
import datetime
from pathlib import Path
from ..config.settings import Config

def make_logger(cfg: Config) -> logging.Logger:
    cfg.log_root.mkdir(parents=True, exist_ok=True)
    run_stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = cfg.log_root / f"etl_pipeline_{run_stamp}.log"

    logger = logging.getLogger("StrategicETL")
    logger.setLevel(logging.INFO)
    
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    return logger
