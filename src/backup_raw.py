"""Бэкап raw из MinIO: один tar.gz на каждый законченный день (UTC) и папку.

Идемпотентен: архивы, которые уже есть в месте назначения, пропускаются.
MinIO читается через rclone по S3 API, подключение задаётся переменными окружения.
"""
import argparse
import os
import subprocess
import sys
import tarfile
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from pipeline_connections import BUCKET, MINIO_ENDPOINT, MINIO_PASSWORD, MINIO_USER

FOLDERS = ["streams", "games", "followers", "user_information"]
# Для локальной проверки можно задать обычную папку, например /tmp/backup_test
REMOTE = os.getenv("BACKUP_REMOTE", "gdrive:twitch-backup")

RCLONE_ENV = {
    **os.environ,
    "RCLONE_CONFIG_MINIO_TYPE": "s3",
    "RCLONE_CONFIG_MINIO_PROVIDER": "Minio",
    "RCLONE_CONFIG_MINIO_ENDPOINT": MINIO_ENDPOINT,
    "RCLONE_CONFIG_MINIO_ACCESS_KEY_ID": MINIO_USER,
    "RCLONE_CONFIG_MINIO_SECRET_ACCESS_KEY": MINIO_PASSWORD,
}


def rclone(*args: str) -> str:
    result = subprocess.run(
        ["rclone", *args], env=RCLONE_ENV, check=True, stdout=subprocess.PIPE, text=True
    )
    return result.stdout


def finished_days(folder: str) -> list[str]:
    """Папки dt=YYYY-MM-DD с датой раньше сегодняшней по UTC."""
    today = f"dt={datetime.now(timezone.utc):%Y-%m-%d}"
    out = rclone("lsf", f"minio:{BUCKET}/raw/{folder}", "--dirs-only")
    days = (line.rstrip("/") for line in out.splitlines())
    return sorted(d for d in days if d.startswith("dt=") and d < today)


def backup_day(folder: str, day: str, name: str) -> None:
    with tempfile.TemporaryDirectory() as tmp:
        relative = f"raw/{folder}/{day}"
        rclone("copy", f"minio:{BUCKET}/{relative}", f"{tmp}/{relative}")

        out_dir = Path(tmp) / "out"
        out_dir.mkdir()
        with tarfile.open(out_dir / name, "w:gz") as tar:
            tar.add(f"{tmp}/{relative}", arcname=relative)

        target = f"{REMOTE}/{folder}"
        rclone("copy", str(out_dir), target)
        rclone("check", str(out_dir), target, "--one-way")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="только показать, что будет загружено")
    args = parser.parse_args()

    failed = 0
    for folder in FOLDERS:
        days = finished_days(folder)
        if not args.dry_run:
            rclone("mkdir", f"{REMOTE}/{folder}")
        try:
            existing = set(rclone("lsf", f"{REMOTE}/{folder}", "--files-only").splitlines())
        except subprocess.CalledProcessError as e:
            # код 3: папки ещё нет; это нормально только при --dry-run
            if not (args.dry_run and e.returncode == 3):
                raise
            existing = set()

        missing = [d for d in days if f"{folder}_{d}.tar.gz" not in existing]
        print(f"{folder}: finished days {len(days)}, to upload {len(missing)}", flush=True)

        for day in missing:
            name = f"{folder}_{day}.tar.gz"
            if args.dry_run:
                print(f"  would upload {name}")
                continue
            try:
                backup_day(folder, day, name)
                print(f"  uploaded {name}", flush=True)
            except (subprocess.CalledProcessError, OSError) as e:
                failed += 1
                print(f"  FAILED {name}: {e}", flush=True)

    print(f"done, failed: {failed}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())