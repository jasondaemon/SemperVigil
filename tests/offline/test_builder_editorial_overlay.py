import runpy
from pathlib import Path

import pytest

pytestmark = pytest.mark.offline
ROOT = Path(__file__).resolve().parents[2]
OVERLAY = runpy.run_path(str(ROOT / "docker/builder-editorial-overlay/overlay.py"))


def test_overlay_matches_only_reviewed_serializer_changes():
    scoped = b"".join(
        f"def {name}(bullets):\n    return [str(item).strip() for item in bullets if str(item).strip()][:8]\n\n".encode()
        for name in sorted(OVERLAY["PUBLIC_SERIALIZERS"])
    )
    unrelated = b"def private_projection(items):\n    return items[:8]\n"
    original = scoped + unrelated
    expected = scoped.replace(b"][:8]", b"][:10]") + unrelated
    assert OVERLAY["apply_overlay"](original) == expected
    with pytest.raises(ValueError, match="eight-bullet cap"):
        OVERLAY["apply_overlay"](expected)
