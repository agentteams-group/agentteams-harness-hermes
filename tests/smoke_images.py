"""Prepare external fixtures before starting a smoke test's containers."""
import subprocess
import time


def ensure_image(image: str) -> None:
    if subprocess.run(["docker", "image", "inspect", image],
                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
        return
    for delay in (5, 15, 0):
        try:
            subprocess.run(["docker", "pull", image], check=True, timeout=180)
            return
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            if not delay:
                raise
            print(f"Could not pull {image}, retrying in {delay}s", flush=True)
            time.sleep(delay)
