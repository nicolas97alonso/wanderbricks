"""Run configuration shared by every generator, release and validation step."""

import random
import re
from dataclasses import dataclass

DEFAULT_SOURCE_ROOT = "/Volumes/wanderbricks_dev/landing/source_files"

# Student-sized limits. Every child table is bounded by the sampled bookings/users.
SIZES = {
    "small": {"bookings": 400, "extra_users": 40, "events": 3000, "tickets": 150},
    "medium": {"bookings": 2000, "extra_users": 200, "events": 15000, "tickets": 600},
    "large": {"bookings": 10000, "extra_users": 1000, "events": 60000, "tickets": 3000},
}

RUN_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9_-]{2,40}$")


@dataclass(frozen=True)
class GenConfig:
    run_id: str
    seed: int = 42
    size: str = "small"
    catalog: str = "wanderbricks_dev"
    source_schema: str = "samples.wanderbricks"
    source_root: str = DEFAULT_SOURCE_ROOT

    def __post_init__(self):
        if not RUN_ID_PATTERN.match(self.run_id):
            raise ValueError(f"run_id {self.run_id!r} must match {RUN_ID_PATTERN.pattern}")
        if self.size not in SIZES:
            raise ValueError(f"size {self.size!r} must be one of {sorted(SIZES)}")

    @property
    def limits(self) -> dict:
        return SIZES[self.size]

    @property
    def staging_dir(self) -> str:
        return f"{self.source_root}/_staged/{self.run_id}"

    @property
    def inbox_dir(self) -> str:
        return f"{self.source_root}/inbox/{self.run_id}"

    @property
    def manifest_dir(self) -> str:
        return f"{self.source_root}/_manifests/{self.run_id}"

    def rng(self, *scope: str) -> random.Random:
        # run_id is deliberately excluded: same seed + size gives byte-identical data in any run.
        return random.Random("|".join([str(self.seed), self.size, *scope]))
