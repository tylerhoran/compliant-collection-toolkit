from __future__ import annotations

import os
from pathlib import Path

import pytest

from cct.secrets import load_dotenv


def test_load_dotenv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = tmp_path / ".env"
    env.write_text(
        "# comment\nCCT_A=one\nexport CCT_B='two words'\nCCT_C=three # note\nCCT_D=keep\nbad line\n"
    )
    monkeypatch.setenv("CCT_D", "shell")
    for v in ("CCT_A", "CCT_B", "CCT_C"):
        monkeypatch.delenv(v, raising=False)
    loaded = load_dotenv(env)
    assert sorted(loaded) == ["CCT_A", "CCT_B", "CCT_C"]
    assert os.environ["CCT_A"] == "one" and os.environ["CCT_B"] == "two words"
    assert os.environ["CCT_C"] == "three" and os.environ["CCT_D"] == "shell"
    for v in loaded:
        monkeypatch.delenv(v)


def test_missing_file_is_fine(tmp_path: Path) -> None:
    assert load_dotenv(tmp_path / "nope") == []


def test_empty_shell_value_does_not_block_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = tmp_path / ".env"
    env.write_text("CCT_T_EMPTY=fromfile\nCCT_T_BLANK=\n")
    monkeypatch.setenv("CCT_T_EMPTY", "")
    monkeypatch.delenv("CCT_T_BLANK", raising=False)
    assert load_dotenv(env) == ["CCT_T_EMPTY"]
    assert os.environ["CCT_T_EMPTY"] == "fromfile"
    assert "CCT_T_BLANK" not in os.environ
