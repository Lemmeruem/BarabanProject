"""Download the Steam reviews dataset from Hugging Face and save repository metadata."""

from __future__ import annotations

import inspect
import json
from datetime import datetime
from pathlib import Path
from typing import Any

from huggingface_hub import HfApi, snapshot_download

REPO_ID = "adde023/steam-reviews"
REPO_TYPE = "dataset"

PROJECT_ROOT = Path(__file__).resolve().parent.parent
REVIEWS_DIR = PROJECT_ROOT / "data" / "raw" / "reviews"
METADATA_PATH = PROJECT_ROOT / "docs" / "hf_repo_metadata.json"


def _json_default(obj: Any) -> Any:
    if isinstance(obj, datetime):
        return obj.isoformat()
    if hasattr(obj, "to_dict"):
        return obj.to_dict()
    if hasattr(obj, "__dict__"):
        return obj.__dict__
    return str(obj)


def save_repo_metadata(api: HfApi, output_path: Path) -> dict[str, Any]:
    """Fetch repository metadata from Hugging Face and write it to JSON."""
    info = api.dataset_info(repo_id=REPO_ID, files_metadata=True)

    card_data = None
    if getattr(info, "card_data", None) is not None:
        if hasattr(info.card_data, "to_dict"):
            card_data = info.card_data.to_dict()
        else:
            card_data = dict(info.card_data)

    tags = list(getattr(info, "tags", None) or [])
    license_tags = [t for t in tags if t.startswith("license:")]
    license_value = (card_data or {}).get("license") or (
        license_tags[0].split(":", 1)[1] if license_tags else None
    )

    files = []
    total_size = 0
    for sibling in getattr(info, "siblings", None) or []:
        size = getattr(sibling, "size", None)
        if isinstance(size, int):
            total_size += size
        lfs_info = getattr(sibling, "lfs", None)
        files.append(
            {
                "rfilename": sibling.rfilename,
                "size": size,
                "blob_id": getattr(sibling, "blob_id", None),
                "lfs": {
                    "sha256": getattr(lfs_info, "sha256", None),
                    "size": getattr(lfs_info, "size", None),
                }
                if lfs_info is not None
                else None,
            }
        )

    metadata = {
        "repo_id": REPO_ID,
        "repo_type": REPO_TYPE,
        "id": getattr(info, "id", REPO_ID),
        "sha": getattr(info, "sha", None),
        "created_at": getattr(info, "created_at", None),
        "last_modified": getattr(info, "last_modified", None),
        "private": getattr(info, "private", None),
        "gated": getattr(info, "gated", None),
        "downloads": getattr(info, "downloads", None),
        "likes": getattr(info, "likes", None),
        "license": license_value,
        "tags": tags,
        "card_data": card_data,
        "file_count": len(files),
        "total_size_bytes": total_size,
        "files": files,
    }

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(metadata, ensure_ascii=False, indent=2, default=_json_default),
        encoding="utf-8",
    )
    return metadata


def download_dataset(local_dir: Path) -> str:
    """Download the Hugging Face dataset snapshot with resume support."""
    local_dir.mkdir(parents=True, exist_ok=True)
    sig = inspect.signature(snapshot_download)
    kwargs: dict[str, Any] = {
        "repo_id": REPO_ID,
        "repo_type": REPO_TYPE,
        "local_dir": str(local_dir),
    }
    if "resume_download" in sig.parameters:
        kwargs["resume_download"] = True
    if "max_workers" in sig.parameters:
        kwargs["max_workers"] = 4
    return snapshot_download(**kwargs)


def main() -> None:
    api = HfApi()
    metadata = save_repo_metadata(api, METADATA_PATH)
    print(
        f"Saved metadata to {METADATA_PATH} "
        f"(sha={metadata['sha']}, files={metadata['file_count']}, "
        f"total_size_bytes={metadata['total_size_bytes']})"
    )
    path = download_dataset(REVIEWS_DIR)
    print(f"Downloaded dataset to {path}")


if __name__ == "__main__":
    main()
