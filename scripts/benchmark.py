"""Run on a disposable stack. All three runs intentionally add Kafka records."""

from pathlib import Path
import tempfile, sys, subprocess, time, shutil


def size():
    return int(
        subprocess.check_output(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "kafka",
                "sh",
                "-c",
                "du -sk /tmp/kraft-combined-logs/ott.player.events-* | awk '{s+=$1} END{print s}'",
            ]
        )
    )


def bench():
    for linger, codec in [(0, "none"), (20, "lz4"), (50, "gzip")]:
        with tempfile.TemporaryDirectory() as folder:
            for p in Path("producers").glob("*.py"):
                shutil.copy(p, folder)
            engine = Path(folder) / "replay_engine.py"
            engine.write_text(
                engine.read_text()
                .replace('"linger.ms": 20', f'"linger.ms": {linger}')
                .replace('"compression.type": "lz4"', f'"compression.type": "{codec}"')
            )
            before = size()
            start = time.monotonic()
            subprocess.run(
                [
                    sys.executable,
                    str(Path(folder) / "replay.py"),
                    "--from",
                    "2026-10-01",
                    "--to",
                    "2026-10-03",
                    "--sources",
                    "player",
                    "--speed",
                    "0",
                    "--bootstrap",
                    "localhost:9094",
                ],
                check=True,
            )
            print(
                linger,
                codec,
                round(time.monotonic() - start, 2),
                size() - before,
                "KiB",
            )


if __name__ == "__main__":
    bench()
