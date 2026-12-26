import builtins

import pytest

from src.ship import desktop_update_shared as du_shared


@pytest.fixture(autouse=True)
def _reset_psutil_resolution(monkeypatch) -> None:
    monkeypatch.setattr(du_shared, "psutil", du_shared._UNSET)


def test_desktop_update_optional_psutil_import_failure_falls_back(monkeypatch) -> None:
    real_import = builtins.__import__

    def fake_import(name, globals_=None, locals_=None, fromlist=(), level=0):  # noqa: ANN001
        if name == "psutil":
            raise ModuleNotFoundError("No module named 'psutil'")
        return real_import(name, globals_, locals_, fromlist, level)

    with monkeypatch.context() as context:
        context.setattr(builtins, "__import__", fake_import)
        assert du_shared._psutil_module() is None
        assert du_shared.psutil is None


def test_desktop_update_optional_psutil_import_does_not_hide_unexpected_failures(
    monkeypatch,
) -> None:
    real_import = builtins.__import__

    def fake_import(name, globals_=None, locals_=None, fromlist=(), level=0):  # noqa: ANN001
        if name == "psutil":
            raise RuntimeError("unexpected psutil import bug")
        return real_import(name, globals_, locals_, fromlist, level)

    with monkeypatch.context() as context:
        context.setattr(builtins, "__import__", fake_import)
        with pytest.raises(RuntimeError, match="unexpected psutil import bug"):
            du_shared._psutil_module()
        assert du_shared.psutil is du_shared._UNSET
