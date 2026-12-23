from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class SplitPaths:
    train_path: Path
    canary_path: Path
    stream_path: Path


def build_chronological_splits(source_path: Path, output_dir: Path) -> SplitPaths:
    _ = (source_path, output_dir)
    raise NotImplementedError
