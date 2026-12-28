import subprocess
from unittest.mock import patch

import pytest

from smoke_images import ensure_image


def test_use_local_smoke_fixture():
    with patch("smoke_images.subprocess.run") as run:
        run.return_value.returncode = 0
        ensure_image("local:fixture")
        assert run.call_count == 1
        assert run.call_args.args[0] == ["docker", "image", "inspect", "local:fixture"]


@pytest.mark.parametrize("persistent", [False, True])
def test_only_retry_pulling_the_same_fixture(persistent):
    missing = subprocess.CompletedProcess([], 1)
    failure = subprocess.CalledProcessError(1, "docker pull")
    with patch("smoke_images.subprocess.run") as run, patch("smoke_images.time.sleep") as sleep:
        run.side_effect = [missing, failure, subprocess.TimeoutExpired("docker pull", 180),
                           failure if persistent else subprocess.CompletedProcess([], 0)]
        if persistent:
            with pytest.raises(subprocess.CalledProcessError):
                ensure_image("test:v1")
        else:
            ensure_image("test:v1")
        assert [call.args[0] for call in run.call_args_list[1:]] == [["docker", "pull", "test:v1"]] * 3
        assert sleep.call_count == 2
