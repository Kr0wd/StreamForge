"""Entry points reject an invalid configuration before touching Kafka or Postgres (no services needed)."""
import runpy
import sys

import pytest

import processor.__main__ as processor_main


def test_processor_cli_fails_fast_on_placeholder_password(monkeypatch):
    monkeypatch.setenv("POSTGRES_PASSWORD", "change_me")
    monkeypatch.setattr(sys, "argv", ["processor", "--once"])
    monkeypatch.setattr(processor_main, "Processor", lambda s: pytest.fail("constructed before validation"))
    with pytest.raises(RuntimeError, match="invalid configuration"):
        processor_main.main()


@pytest.mark.parametrize("module,argv", [("ml.train", ["train"]), ("analytics", ["analytics", "export"])])
def test_other_clis_fail_fast_on_bad_endpoint(monkeypatch, module, argv):
    monkeypatch.setenv("POSTGRES_PASSWORD", "s3cret")
    monkeypatch.setenv("KAFKA_BOOTSTRAP", "nohostport")
    monkeypatch.setattr(sys, "argv", argv)
    with pytest.raises(RuntimeError, match="invalid configuration"):
        runpy.run_module(module, run_name="__main__")
