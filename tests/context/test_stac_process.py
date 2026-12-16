from __future__ import annotations

import hashlib
from typing import Any

import pytest
from pystac_client.item_search import ItemSearch

from esgpull.context.stac import (
    PreparedRequest,
    process_files,
    stac_asset_or_any_alternate,
)
from esgpull.models import File, Query

CHECKSUM = "1220" + hashlib.sha256(b"payload").hexdigest()


def make_item(with_alternate: bool = True) -> dict[str, Any]:
    asset = {
        "href": "https://primary.example.org/ds/f.nc",
        "type": "application/netcdf",
        "alternate:name": "primary-node",
        "file:size": 123,
        "file:checksum": CHECKSUM,
        "file:local_path": "MIP-DRS7/ds/f.nc",
    }
    if with_alternate:
        # Alternate assets describe another access path to the same
        # file: they carry no `file:*` metadata of their own.
        asset["alternate"] = {
            "esgf-node.ornl.gov": {
                "href": "https://esgf-node.ornl.gov/thredds/f.nc",
                "type": "application/netcdf",
                "alternate:name": "esgf-node.ornl.gov",
                "roles": ["data"],
            }
        }
    return {"id": "MIP.DS.r1i1p1f1.v20261216", "assets": {"f.nc": asset}}


def run_process_files(item: dict[str, Any]) -> list[File]:
    item_search = ItemSearch.__new__(ItemSearch)
    setattr(item_search, "items_as_dicts", lambda: [item])
    request = PreparedRequest(
        query=Query(),
        file=True,
        stac_filter={},
        item_search=item_search,
        offset=0,
        limit=10,
        max_items=None,
        facets=None,
    )
    return process_files(request).data


def test_alternate_keeps_parent_file_metadata():
    asset = make_item()["assets"]["f.nc"]
    merged = stac_asset_or_any_alternate(asset)
    alternate = asset["alternate"]["esgf-node.ornl.gov"]
    assert merged["href"] == alternate["href"]
    assert merged["alternate:name"] == "esgf-node.ornl.gov"
    assert merged["file:size"] == 123
    assert merged["file:checksum"] == CHECKSUM


def test_process_files_with_alternate_asset():
    files = run_process_files(make_item())
    assert len(files) == 1
    file = files[0]
    assert file.data_node == "esgf-node.ornl.gov"
    assert file.url == "https://esgf-node.ornl.gov/thredds/f.nc"
    assert file.size == 123
    assert file.checksum == CHECKSUM
    assert file.filename == "f.nc"


def test_process_files_without_alternate_still_works():
    files = run_process_files(make_item(with_alternate=False))
    assert len(files) == 1
    assert files[0].data_node == "primary-node"
    assert files[0].url == "https://primary.example.org/ds/f.nc"


def test_process_files_raises_on_broken_asset():
    # A malformed asset must fail loudly, not silently yield 0 files.
    item = make_item(with_alternate=False)
    del item["assets"]["f.nc"]["file:size"]
    with pytest.raises(KeyError):
        run_process_files(item)
