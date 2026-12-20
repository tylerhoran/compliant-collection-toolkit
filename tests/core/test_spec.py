from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from cct.core.spec import ProjectSpec, dump_spec, load_spec
from tests.conftest import EXAMPLES


def test_examples_load() -> None:
    for path in EXAMPLES.glob("*.yaml"):
        spec = load_spec(path)
        assert spec.spec_version == 1
        assert spec.sources


def test_hash_ignores_yaml_formatting(tmp_path: Path, yt_spec: ProjectSpec) -> None:
    data = yt_spec.model_dump(mode="json")
    reordered = dict(reversed(list(data.items())))
    p = tmp_path / "s.yaml"
    p.write_text(yaml.safe_dump(reordered, sort_keys=True, default_flow_style=True))
    assert load_spec(p).spec_hash() == yt_spec.spec_hash()


def test_hash_changes_with_content(yt_spec: ProjectSpec) -> None:
    other = yt_spec.model_copy(deep=True)
    other.retention.delete_after_days = 7
    assert other.spec_hash() != yt_spec.spec_hash()


def test_roundtrip(tmp_path: Path, tg_spec: ProjectSpec) -> None:
    p = tmp_path / "out.yaml"
    dump_spec(tg_spec, p)
    assert load_spec(p).spec_hash() == tg_spec.spec_hash()


def test_window_must_be_ordered() -> None:
    with pytest.raises(ValidationError, match="before start"):
        ProjectSpec.model_validate(
            {
                "sources": [
                    {
                        "platform": "telegram",
                        "targets": {"channels": ["@x"]},
                        "fields": ["message_id"],
                        "window": {"start": "2026-02-01", "end": "2026-01-01"},
                    }
                ]
            }
        )


def test_unknown_keys_rejected() -> None:
    with pytest.raises(ValidationError):
        ProjectSpec.model_validate({"sources": [], "surprise": 1})


def test_requires_a_source() -> None:
    with pytest.raises(ValidationError):
        ProjectSpec.model_validate({"sources": []})


def test_requires_a_target() -> None:
    with pytest.raises(ValidationError, match="target"):
        ProjectSpec.model_validate(
            {
                "sources": [
                    {
                        "platform": "telegram",
                        "targets": {"channels": []},
                        "fields": ["message_id"],
                        "window": {"start": "2026-01-01", "end": "2026-01-02"},
                    }
                ]
            }
        )


def test_minors_tristate(tg_spec: ProjectSpec) -> None:
    assert tg_spec.population.includes_minors == "unknown"
    data = tg_spec.model_dump(mode="json")
    data["population"]["includes_minors"] = False
    assert ProjectSpec.model_validate(data).population.includes_minors is False


def test_fields_by_type(tg_spec: ProjectSpec, yt_spec: ProjectSpec) -> None:
    assert list(tg_spec.sources[0].fields_by_type("message")) == ["message"]
    assert set(yt_spec.sources[0].fields_by_type("video")) == {"video", "comment"}


def test_platform_normalized() -> None:
    spec = ProjectSpec.model_validate(
        {
            "sources": [
                {
                    "platform": " YouTube ",
                    "targets": {"videos": ["abc"]},
                    "fields": ["video_id"],
                    "window": {"start": "2026-01-01", "end": "2026-01-02"},
                }
            ]
        }
    )
    assert spec.sources[0].platform == "youtube"
