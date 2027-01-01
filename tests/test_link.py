"""Offline tests for selecting and resolving configured data products."""

from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock

import pytest

from data_pipeline_api import link_read, link_write
from data_pipeline_api import fdp_utils


@pytest.fixture
def handle(tmp_path: Path) -> dict:
    products = [
        {
            "data_product": name,
            "use": {"version": "0.0.1"},
            "file_type": "csv",
            "description": name,
        }
        for name in ("first/product", "second/product")
    ]
    return {
        "yaml": {
            "run_metadata": {
                "local_data_registry_url": "http://registry.invalid/api/",
                "default_input_namespace": "testing",
                "default_output_namespace": "testing",
                "write_data_store": str(tmp_path),
                "api_version": "1.0.0",
                "public": False,
            },
            "read": deepcopy(products),
            "write": deepcopy(products),
        }
    }


@pytest.fixture
def registry(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict:
    """Mock the registry without relying on a local or remote service."""
    url = "http://registry.invalid/api/"
    entries = {
        "namespace": [{"url": url + "namespace/1/"}],
        "data_product": [{"object": url + "object/2/"}],
        "object_component": [{"url": url + "object_component/3/"}],
    }
    entities = {
        "object": {
            "url": url + "object/2/",
            "storage_location": url + "storage_location/4/",
        },
        "storage_location": {
            "path": "data.csv",
            "storage_root": url + "storage_root/5/",
        },
        "storage_root": {"root": f"file://{tmp_path}"},
    }
    get_entry = Mock(side_effect=lambda **kw: entries[kw["endpoint"]])
    get_entity = Mock(side_effect=lambda **kw: entities[kw["endpoint"]])
    monkeypatch.setattr(fdp_utils, "get_entry", get_entry)
    monkeypatch.setattr(fdp_utils, "get_entity", get_entity)
    return {
        "entries": entries,
        "get_entry": get_entry,
        "get_entity": get_entity,
    }


@pytest.mark.parametrize("direction", ["read", "write"])
@pytest.mark.parametrize("empty", [False, True])
def test_missing_configured_product(
    direction: str, empty: bool, handle: dict, registry: dict, tmp_path: Path
) -> None:
    """Never silently substitute the first configured data product."""
    if empty:
        handle["yaml"][direction] = []
    old_handle = deepcopy(handle)
    link = link_read if direction == "read" else link_write
    with pytest.raises(ValueError, match="missing/product"):
        link(handle, "missing/product")
    assert handle == old_handle
    registry["get_entry"].assert_not_called()
    registry["get_entity"].assert_not_called()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "endpoint, message",
    [
        ("namespace", "testing"),
        ("data_product", "second/product"),
        ("object_component", "object 2"),
    ],
)
def test_missing_registry_entry(
    endpoint: str, message: str, handle: dict, registry: dict
) -> None:
    """An empty registry query should identify the failed lookup."""
    registry["entries"][endpoint] = []
    old_handle = deepcopy(handle)
    with pytest.raises(IndexError, match=message):
        link_read(handle, "second/product")
    assert handle == old_handle


def test_read_second_product(
    handle: dict, registry: dict, tmp_path: Path
) -> None:
    path = link_read(handle, "second/product")
    assert Path(path) == tmp_path / "data.csv"
    assert handle["input"]["input_0"]["data_product"] == "second/product"
    assert registry["get_entry"].call_args_list[1].kwargs["query"] == {
        "name": "second/product",
        "version": "0.0.1",
        "namespace": "1",
    }
    registry["get_entry"].reset_mock()
    assert link_read(handle, "second/product") == path
    registry["get_entry"].assert_not_called()
    assert len(handle["input"]) == 1


def test_write_second_product(
    handle: dict, registry: dict, tmp_path: Path
) -> None:
    path = Path(link_write(handle, "second/product"))
    assert path.parent == tmp_path / "testing" / "second" / "product"
    assert path.suffix == ".csv"
    assert path.parent.is_dir()
    assert handle["output"]["output_0"]["data_product"] == "second/product"
    assert handle["output"]["output_0"]["use_data_product"] == "second/product"
    registry["get_entry"].assert_not_called()
