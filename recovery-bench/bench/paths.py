"""Every filesystem path used by the benchmark is declared here.

Workloads never build paths themselves: the controller passes them a ledger path.
The layout is frozen before the real matrix runs (resume relies on verify.json).
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

BENCH_ROOT = Path(__file__).resolve().parent.parent          # recovery-bench/
REPO_ROOT = BENCH_ROOT.parent                                 # dbms_lab/
RESULTS_ROOT = BENCH_ROOT / "results"
COMPOSE_FILE = BENCH_ROOT / "docker" / "compose.yml"
SQL_DIR = BENCH_ROOT / "sql"
CONFIGS_DIR = BENCH_ROOT / "configs"

DUMP_FILES = {
    "pg": REPO_ROOT / "ecommerce_database" / "ecommerce-postgres.sql",
    "mysql": REPO_ROOT / "ecommerce_database" / "ecommerce-mysql.sql",
}
SCHEMA_EXTENSION_FILES = {
    "pg": REPO_ROOT / "ecommerce-recovery-lab-schema" / "postgresql" / "01_schema_setup.sql",
    "mysql": REPO_ROOT / "ecommerce-recovery-lab-schema" / "mysql" / "01_schema_setup.sql",
}
BENCH_SETUP_FILES = {
    "pg": SQL_DIR / "postgres" / "bench_setup.sql",
    "mysql": SQL_DIR / "mysql" / "bench_setup.sql",
}


def matrix_dir(matrix_id: str) -> Path:
    return RESULTS_ROOT / matrix_id


@dataclass(frozen=True)
class RunPaths:
    matrix_id: str
    run_id: str

    @property
    def dir(self) -> Path:
        return matrix_dir(self.matrix_id) / "runs" / self.run_id

    @property
    def meta(self) -> Path:
        return self.dir / "meta.json"

    @property
    def ledger_dir(self) -> Path:
        return self.dir / "ledger"

    def ledger_file(self, proc: int) -> Path:
        return self.ledger_dir / f"worker-{proc:02d}.jsonl"

    @property
    def warmup_ledger(self) -> Path:
        return self.ledger_dir / "warmup.jsonl"

    @property
    def timeline(self) -> Path:
        return self.dir / "timeline.json"

    @property
    def db_log(self) -> Path:
        return self.dir / "db.log"

    @property
    def stats(self) -> Path:
        return self.dir / "stats.csv"

    @property
    def check_basic(self) -> Path:
        return self.dir / "check_basic.json"

    @property
    def verify(self) -> Path:
        return self.dir / "verify.json"

    def ensure(self) -> "RunPaths":
        self.ledger_dir.mkdir(parents=True, exist_ok=True)
        return self
