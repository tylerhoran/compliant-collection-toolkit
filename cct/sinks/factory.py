"""Construct sinks from spec outputs. Credentials come only from the environment."""

from __future__ import annotations

import os
from pathlib import Path

import pyarrow.fs as pafs

from cct.core.spec import Outputs
from cct.sinks.base import ParquetSink

SINKS = ("local_parquet", "s3_parquet", "azure_parquet")


class SinkConfigError(ValueError):
    pass


def make_sink(outputs: Outputs, base_dir: Path | None = None) -> ParquetSink:
    opts = outputs.options
    if outputs.sink == "local_parquet":
        root = Path(outputs.path)
        if not root.is_absolute() and base_dir is not None:
            root = base_dir / root
        root = root.resolve()
        return ParquetSink("local_parquet", pafs.LocalFileSystem(), str(root))
    if outputs.sink == "s3_parquet":
        # outputs.path: "bucket/prefix". Credentials via the standard AWS env/profile chain.
        if not outputs.path.strip("/"):
            raise SinkConfigError("s3_parquet requires outputs.path of the form bucket/prefix")
        fs = pafs.S3FileSystem(
            region=opts.get("region"),
            endpoint_override=opts.get("endpoint_override"),
        )
        return ParquetSink("s3_parquet", fs, outputs.path.strip("/"), uri_prefix="s3://")
    if outputs.sink == "azure_parquet":
        account = opts.get("account_name") or os.environ.get("AZURE_STORAGE_ACCOUNT_NAME")
        if not account:
            raise SinkConfigError("azure_parquet requires options.account_name")
        key = os.environ.get("AZURE_STORAGE_ACCOUNT_KEY")
        fs = (
            pafs.AzureFileSystem(account_name=account, account_key=key)
            if key
            else (pafs.AzureFileSystem(account_name=account))
        )
        return ParquetSink("azure_parquet", fs, outputs.path.strip("/"), uri_prefix="abfs://")
    raise SinkConfigError(f"unknown sink {outputs.sink!r} (catalog has {SINKS})")
