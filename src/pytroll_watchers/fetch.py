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
FORMATS_BY_SUFFIX = {".gz": "gz", ".tgz": "gz", ".bz2": "bz2"}
FSSPEC_COMPRESSIONS = {"gz": "gzip", "bz2": "bz2"}


def fetch_file(file_to_fetch, download_dir, filesystem=None, decompress=()):
    """Fetch a file.

    Args:
        file_to_fetch: The Path of the file to fetch. Can be a UPath from universal_path, whose storage options are
            then used.
        download_dir: The directory to download the file to.
        filesystem: The file system to use if provided. Should be a dictionary that will be fed to fsspec.
        decompress: The compression formats to decompress while fetching, eg ["gz", "bz2"]: a file compressed in one of
            them is written decompressed, without its compression suffix (x.tar.gz and x.tgz give x.tar).

    Returns:
        The Path to the downloaded file.

    Raises:
        NotImplementedError: if a compression format to decompress is not supported, eg zip, as zip archives do not
            have a compression layer that can be removed while fetching.

    Example:

        >>> fetch_file("https://noaa-himawari8.s3.amazonaws.com/AHI-L1b-FLDK/2017/02/02/0020/HS_H08_20170202_0020_B01_FLDK_R10_S0101.DAT.bz2", "/tmp/")
        ... # HS_H08_20170202_0020_B01_FLDK_R10_S0101.DAT.bz2 is now present in /tmp/


    """  # noqa
    _check_can_decompress(decompress)
    download_dir = Path(download_dir)

    if filesystem:
        downloaded_file = _fetch_from_json_filesystem(file_to_fetch, download_dir, filesystem, decompress)
    elif isinstance(file_to_fetch, UPath):
        downloaded_file = _fetch_from_filesystem(file_to_fetch.path, download_dir, file_to_fetch.fs, decompress)
    else:
        downloaded_file = _fetch_from_uri(file_to_fetch, download_dir, decompress)
    logger.info(f"Fetched {str(downloaded_file)}")
    return downloaded_file


def _check_can_decompress(compression_formats):
    """Check that the compression formats can be decompressed while fetching."""
    unsupported = set(compression_formats) - set(FSSPEC_COMPRESSIONS)
    if unsupported:
        raise NotImplementedError(f"Cannot decompress {sorted(unsupported)} while fetching, "
                                  f"only {sorted(FSSPEC_COMPRESSIONS)}")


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
    compression_format = _compression_format_of(basename)
    if compression_format in decompress:
        return _decompress_while_fetching(path_to_fetch, download_dir / _decompressed_name(basename), fs,
                                          compression_format)
    return _fetch_file(path_to_fetch, download_dir / basename, fs)


def _compression_format_of(name):
    """Get the compression format of a file from its name, or None."""
    return next((file_format for suffix, file_format in FORMATS_BY_SUFFIX.items() if name.endswith(suffix)), None)


def _decompressed_name(name):
    """Get the name of a file once decompressed: x.tar.gz and x.tgz give x.tar, x.bz2 gives x."""
    if name.endswith(".tgz"):
        return name.removesuffix(".tgz") + ".tar"
    return os.path.splitext(name)[0]


def _fetch_file(remote_path, local_path, fs):
    """Fetch the remote path to the local path."""
    fs.get_file(remote_path, local_path)
    return local_path


def _decompress_while_fetching(remote_path, local_path, fs, compression_format):
    """Fetch the compressed remote path to the local path, decompressing it on the way.

    The remote file is read in one stream, as eg signed links could expire before a request for its next block.
    """
    with (fs.open(remote_path, compression=FSSPEC_COMPRESSIONS[compression_format], block_size=IN_ONE_STREAM) as remote,
          open(local_path, "wb") as local):
        shutil.copyfileobj(remote, local)
    return local_path
