import asyncio
import importlib
import sys
from types import SimpleNamespace
from unittest.mock import Mock

from hermes_worker.worker import Worker


def test_model_sdk_is_loaded_before_accepting_matrix_input(monkeypatch, tmp_path):
    order = []
    original = importlib.import_module

    def load(name, *args, **kwargs):
        if name == "openai":
            order.append("sdk")
            return Mock()
        return original(name, *args, **kwargs)

    async def start(*args, **kwargs):
        order.append("gateway")

    monkeypatch.setattr(importlib, "import_module", load)
    monkeypatch.setitem(sys.modules, "gateway.config", SimpleNamespace(
        Platform=SimpleNamespace(MATRIX="matrix"), load_gateway_config=lambda: SimpleNamespace(platforms={})))
    monkeypatch.setitem(sys.modules, "gateway.run", SimpleNamespace(start_gateway=start))
    worker = Worker.__new__(Worker)
    worker._hermes_home = tmp_path
    asyncio.run(worker._run_hermes_gateway())
    assert order == ["sdk", "gateway"]
