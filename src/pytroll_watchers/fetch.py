"""Fetch files from other (remote) filesystems."""

import json
import logging
import os
import shutil
from pathlib import Path
from urllib.parse import unquote

import fsspec
from upath import UPath

logger = logging.getLogger(__name__)

IN_ONE_STREAM = 0


def fetch_file(file_to_fetch, download_dir, filesystem=None, decompress=False):
    """Fetch a file.

    Args:
        file_to_fetch: The Path of the file to fetch. Can be a UPath from universal_path, whose storage options are
            then used.
        download_dir: The directory to download the file to.
        filesystem: The file system to use if provided. Should be a dictionary that will be fed to fsspec.
        decompress: Whether to decompress a gzipped file while fetching it.

    Returns:
        The Path to the downloaded file.

    Example:

        >>> fetch_file("https://noaa-himawari8.s3.amazonaws.com/AHI-L1b-FLDK/2017/02/02/0020/HS_H08_20170202_0020_B01_FLDK_R10_S0101.DAT.bz2", "/tmp/")
        ... # HS_H08_20170202_0020_B01_FLDK_R10_S0101.DAT.bz2 is now present in /tmp/


    """  # noqa
    download_dir = Path(download_dir)

    if filesystem:
        downloaded_file = _fetch_from_json_filesystem(file_to_fetch, download_dir, filesystem, decompress)
    elif isinstance(file_to_fetch, UPath):
        downloaded_file = _fetch_from_filesystem(file_to_fetch.path, download_dir, file_to_fetch.fs, decompress)
    else:
        downloaded_file = _fetch_from_uri(file_to_fetch, download_dir, decompress)
    logger.info(f"Fetched {str(downloaded_file)}")
    return downloaded_file


def _fetch_from_uri(file_to_fetch, download_dir, decompress):
    """Fetch a file from a uri."""
    fs_file = fsspec.open(file_to_fetch)
    filesystem = fs_file.fs
    return _fetch_from_filesystem(fs_file.path, download_dir, filesystem, decompress)


def _fetch_from_json_filesystem(path_to_fetch, download_dir, fs, decompress):
    """Fetch a file from a path and a filesystem specification."""
    filesystem = fsspec.AbstractFileSystem.from_json(json.dumps(fs))
    return _fetch_from_filesystem(path_to_fetch, download_dir, filesystem, decompress)


def _fetch_from_filesystem(path_to_fetch, download_dir, fs, decompress):
    """Fetch a file from a path and a filesystem."""
    basename = unquote(os.path.basename(path_to_fetch))
    if decompress and _is_gzipped(basename):
        return _decompress_while_fetching(path_to_fetch, download_dir / _decompressed_name(basename), fs)
    return _fetch_file(path_to_fetch, download_dir / basename, fs)


def _is_gzipped(name):
    """Tell from its name whether a file is gzipped."""
    return name.endswith((".gz", ".tgz"))


def _decompressed_name(name):
    """Get the name of a file once decompressed: x.tar.gz and x.tgz give x.tar."""
    if name.endswith(".tgz"):
        return name.removesuffix(".tgz") + ".tar"
    return name.removesuffix(".gz")


def _fetch_file(remote_path, local_path, fs):
    """Fetch the remote path to the local path."""
    fs.get_file(remote_path, local_path)
    return local_path


def _decompress_while_fetching(remote_path, local_path, fs):
    """Fetch the gzipped remote path to the local path, decompressing it on the way.

    The remote file is read in one stream, as eg signed links could expire before a request for its next block.
    """
    with (fs.open(remote_path, compression="gzip", block_size=IN_ONE_STREAM) as remote,
          open(local_path, "wb") as local):
        shutil.copyfileobj(remote, local)
    return local_path
