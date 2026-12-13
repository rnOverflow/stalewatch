import pytest

from scripts import report


def test_versioned_run_ends_clean():
    result = report.run("versioned", 5)
    assert set(result) == {"strategy", "peak_stale", "avg_consistent_pct", "stale_after_drain"}
    assert result["strategy"] == "versioned"
    assert result["stale_after_drain"] == 0


def test_no_figure_without_the_stores(monkeypatch):
    async def unreachable(*args):
        return None

    monkeypatch.setattr("app.sim.check", unreachable)
    with pytest.raises(RuntimeError, match="unreachable"):
        report.run("versioned", 2)
