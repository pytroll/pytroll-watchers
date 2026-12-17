"""Tests for the fetching capability."""

import bz2
import gzip
import json
import os
import tarfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlparse
from zipfile import ZipFile

import fsspec
import pytest
from upath import UPath

from pytroll_watchers.fetch import fetch_file


def create_data_file(path):
    """Create a data file."""
    path.parent.mkdir()

    with open(path, "w") as fd:
        fd.write("data")


def test_fetcher_with_simple_uri(tmp_path):
    """Test fetcher with a simple uri."""
    filename = "important_data.nc"
    test_file = tmp_path / filename
    download_dir = tmp_path / "downloaded"
    download_dir.mkdir()
    with open(test_file, "w") as fd:
        fd.write("very important data.")
    uri = test_file.as_uri()
    fetch_file(uri, str(download_dir))
    assert (download_dir / filename).exists()


# def test_fetcher_with_different_dest_filename(tmp_path):
#     """Test fetcher with a simple uri."""
#     filename = "important_data.nc"
#     test_file = tmp_path / filename
#     download_dir = tmp_path / "downloaded"
#     download_dir.mkdir()
#     with open(test_file, "w") as fd:
#         fd.write("very important data.")
#     source_pattern = "{name}.nc"
#     destination_filename = "very_{name}.txt"
#     uri = test_file.as_uri()
#     new_name = construct_new_name(uri, source_pattern, destination_filename)
#     fetch_file(uri, new_name)
#     assert (download_dir / ("very_" + filename[:-2] + "txt")).exists()


def test_fetcher_with_complex_uri(tmp_path):
    """Test fetcher with a complex uri."""
    filename = "important_data.nc"
    test_file = tmp_path / filename
    download_dir = tmp_path / "downloaded"
    download_dir.mkdir()
    with open(test_file, "w") as fd:
        fd.write("very important data.")
    uri = "simplecache::" + test_file.as_uri()
    fetch_file(uri, download_dir)
    assert (download_dir / filename).exists()


def test_fetcher_with_annoying_filename(tmp_path):
    """Test fetcher with a filename containing symbols."""
    filename = "important+data,here.nc"
    test_file = tmp_path / filename
    download_dir = tmp_path / "downloaded"
    download_dir.mkdir()
    with open(quote(str(test_file)), "w") as fd:
        fd.write("very important data.")
    uri = test_file.as_uri()
    fetch_file(uri, str(download_dir))
    assert (download_dir / filename).exists()


def test_fetcher_with_fs(tmp_path):
    """Test fetcher with a filesystem."""
    filename = "important_data.nc"
    test_file = tmp_path / filename
    download_dir = tmp_path / "downloaded"
    download_dir.mkdir()
    with open(test_file, "w") as fd:
        fd.write("very important data.")
    uri = test_file.as_uri()
    fs = {"cls": "fsspec.implementations.local.LocalFileSystem", "protocol": "file", "args": []}
    fetch_file(uri, download_dir, fs)
    assert (download_dir / filename).exists()


def test_fetcher_with_complex_uri_and_fs(tmp_path):
    """Test fetcher with a complex uri and a filesystem."""
    filename = "important_data.nc"
    test_file = tmp_path / filename

    download_dir = tmp_path / "downloaded"
    download_dir.mkdir()

    with open(test_file, "w") as fd:
        fd.write("very important data.")

    compressed_test_file = tmp_path / "important.zip"
    with ZipFile(compressed_test_file, "w") as myzip:
        myzip.write(test_file)

    uri = "zip://" + str(test_file) + "::" + compressed_test_file.as_uri()
    fs = json.loads(fsspec.open(uri).fs.to_json())

    returned_filename = fetch_file(str(test_file), download_dir, fs)
    downloaded_filename = download_dir / filename
    assert downloaded_filename.exists()
    assert downloaded_filename == returned_filename


def test_fetcher_with_complex_uri_and_fs_2(tmp_path):
    """Test fetcher with a complex uri and a filesystem."""
    filename = "important_data.nc"
    test_file = tmp_path / filename

    download_dir = tmp_path / "downloaded"
    download_dir.mkdir()

    with open(test_file, "w") as fd:
        fd.write("very important data.")

    compressed_test_file = tmp_path / "important.zip"
    with ZipFile(compressed_test_file, "w") as myzip:
        myzip.write(test_file)

    uri = "zip://" + str(test_file) + "::" + compressed_test_file.as_uri()
    fs = json.loads(fsspec.open(uri).fs.to_json())

    returned_filename = fetch_file("zip://" + str(test_file), download_dir, fs)
    downloaded_filename = download_dir / filename
    assert downloaded_filename.exists()
    assert downloaded_filename == returned_filename


def test_fetcher_uses_the_storage_options_of_a_upath(tmp_path, signature_checking_server):
    """Test that the storage options of a UPath, like the request parameters of signed urls, are used."""
    path = UPath(signature_checking_server + "/archive.tar", params={"signature": "valid"})
    assert fetch_file(path, tmp_path).read_bytes() == b"data"


def test_fetcher_decompresses_signed_urls(tmp_path, signature_checking_server):
    """Test that a gzipped file behind a signed url, valid only for GET requests, can be decompressed while fetched."""
    path = UPath(signature_checking_server + "/archive.tar.gz", params={"signature": "valid"})
    fetched = fetch_file(path, tmp_path, decompress=["gz"])
    assert (fetched.name, fetched.read_bytes()) == ("archive.tar", b"data")


@pytest.fixture
def signature_checking_server():
    """Run a local http server serving data only to requests with a valid signature, like signed s3 urls."""
    yield from _serve(_SignatureCheckingHandler)


def _serve(handler):
    """Run a local http server with the handler, and yield its address."""
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


class _SignatureCheckingHandler(BaseHTTPRequestHandler):
    """Serve data only to requests with a valid signature."""

    def do_GET(self):  # noqa: N802
        """Answer a GET request."""
        if parse_qs(urlparse(self.path).query).get("signature") != ["valid"]:
            self.send_error(403)
            return
        content = gzip.compress(b"data") if urlparse(self.path).path.endswith(".gz") else b"data"
        self.send_response(200)
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def log_message(self, *args):
        """Keep the test output quiet."""


def test_fetcher_decompresses_in_one_request_before_the_link_expires(tmp_path, expiring_link_server):
    """Test that a gzipped file many blocks long is decompressed from one request, before the link expires."""
    path_of_many_blocks = UPath(expiring_link_server + "/archive.tar.gz", block_size=100_000)
    fetched = fetch_file(path_of_many_blocks, tmp_path, decompress=["gz"])
    assert fetched.read_bytes() == _ExpiringLinkHandler.data


@pytest.fixture
def expiring_link_server():
    """Run a local http server serving byte ranges of a link that expires soon after its first use, like s3."""
    yield from _serve(_ExpiringLinkHandler)


class _ExpiringLinkHandler(BaseHTTPRequestHandler):
    """Serve byte ranges of gzipped data, slowly, until one second after the first request."""

    data = os.urandom(1_000_000)

    def do_GET(self):  # noqa: N802
        """Answer a GET request."""
        self.server.first_use = getattr(self.server, "first_use", None) or time.monotonic()
        if time.monotonic() - self.server.first_use > 1:
            self.send_error(403)
            return
        time.sleep(0.3)
        content = gzip.compress(self.data, compresslevel=1, mtime=0)
        start, end = _requested_range(self.headers.get("Range"), len(content))
        self.send_response(206 if self.headers.get("Range") else 200)
        self.send_header("Content-Length", str(end - start))
        self.end_headers()
        self.wfile.write(content[start:end])

    def log_message(self, *args):
        """Keep the test output quiet."""


def _requested_range(range_header, size):
    """Get the start and end of the requested byte range."""
    if not range_header:
        return 0, size
    start, end = range_header.removeprefix("bytes=").split("-")
    return int(start), min(int(end) + 1, size)


@pytest.mark.parametrize(("compressed_name", "decompressed_name"), [("scene_hh.tar.gz", "scene_hh.tar"),
                                                                   ("scene_hh.tgz", "scene_hh.tar")])
def test_fetcher_decompresses_a_gzipped_tar_to_a_tar(tmp_path, compressed_name, decompressed_name):
    """Test that a gzipped tar is fetched as the .tar it contains, when asked to decompress."""
    archive = _create_tar_gz(tmp_path, compressed_name)
    download_dir = _empty_download_dir(tmp_path)
    fetched = fetch_file(archive.as_uri(), download_dir, decompress=["gz"])
    with tarfile.open(fetched, "r:") as tar:
        assert tar.getnames() == ["image_hh.tif"]
    assert list(download_dir.iterdir()) == [download_dir / decompressed_name]


def _create_tar_gz(directory, name):
    """Create a gzipped tar archive with the given name, containing an image."""
    image = directory / "image_hh.tif"
    image.write_bytes(b"data")
    archive = directory / name
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(image, arcname=image.name)
    return archive


def test_fetcher_does_not_decompress_files_that_are_not_gzipped(tmp_path):
    """Test that a file that is not gzipped, eg a zip archive, is fetched unchanged when asked to decompress."""
    archive = tmp_path / "scene_hh.zip"
    with ZipFile(archive, "w") as zip_archive:
        zip_archive.writestr("image_hh.tif", b"data")
    download_dir = _empty_download_dir(tmp_path)
    fetched = fetch_file(archive.as_uri(), download_dir, decompress=["gz"])
    assert fetched.read_bytes() == archive.read_bytes()


def _empty_download_dir(directory):
    """Create an empty directory to download to."""
    download_dir = directory / "downloaded"
    download_dir.mkdir()
    return download_dir


def test_fetcher_decompresses_a_upath(tmp_path):
    """Test that a gzipped file given as a UPath, as eg the rrd watcher does, is decompressed."""
    archive = _create_tar_gz(tmp_path, "scene_hh.tar.gz")
    download_dir = _empty_download_dir(tmp_path)
    fetched = fetch_file(UPath(archive.as_uri()), download_dir, decompress=["gz"])
    assert fetched == download_dir / "scene_hh.tar"


def test_fetcher_decompresses_with_a_json_filesystem(tmp_path):
    """Test that a gzipped file given with a json filesystem is decompressed."""
    archive = _create_tar_gz(tmp_path, "scene_hh.tar.gz")
    download_dir = _empty_download_dir(tmp_path)
    filesystem = {"cls": "fsspec.implementations.local.LocalFileSystem", "protocol": "file", "args": []}
    fetched = fetch_file(str(archive), download_dir, filesystem, decompress=["gz"])
    assert fetched == download_dir / "scene_hh.tar"


def test_fetcher_decompresses_a_gzipped_file_to_its_content(tmp_path):
    """Test that a gzipped file that is not an archive is fetched as its content, named without the .gz."""
    compressed = tmp_path / "image_hh.tif.gz"
    compressed.write_bytes(gzip.compress(b"data"))
    download_dir = _empty_download_dir(tmp_path)
    fetched = fetch_file(compressed.as_uri(), download_dir, decompress=["gz"])
    assert (fetched.name, fetched.read_bytes()) == ("image_hh.tif", b"data")


def test_fetcher_keeps_gzipped_files_compressed_by_default(tmp_path):
    """Test that a gzipped file is fetched unchanged when not asked to decompress."""
    archive = _create_tar_gz(tmp_path, "scene_hh.tar.gz")
    download_dir = _empty_download_dir(tmp_path)
    fetched = fetch_file(archive.as_uri(), download_dir)
    assert (fetched.name, fetched.read_bytes()) == ("scene_hh.tar.gz", archive.read_bytes())


@pytest.mark.parametrize(("compressed_name", "decompressed_name"), [("HS_H09_B01.DAT.bz2", "HS_H09_B01.DAT"),
                                                                   ("scene_hh.tar.bz2", "scene_hh.tar")])
def test_fetcher_decompresses_bzipped_files(tmp_path, compressed_name, decompressed_name):
    """Test that a bzipped file is fetched as its content, named without the .bz2, when bz2 is to be decompressed."""
    compressed = tmp_path / compressed_name
    compressed.write_bytes(bz2.compress(b"data"))
    download_dir = _empty_download_dir(tmp_path)
    fetched = fetch_file(compressed.as_uri(), download_dir, decompress=["bz2"])
    assert (fetched.name, fetched.read_bytes()) == (decompressed_name, b"data")


def test_fetcher_decompresses_only_the_listed_formats(tmp_path):
    """Test that a gzipped file is fetched unchanged when only bz2 is to be decompressed."""
    archive = _create_tar_gz(tmp_path, "scene_hh.tar.gz")
    download_dir = _empty_download_dir(tmp_path)
    fetched = fetch_file(archive.as_uri(), download_dir, decompress=["bz2"])
    assert fetched.name == "scene_hh.tar.gz"


def test_fetcher_refuses_to_decompress_unsupported_formats(tmp_path):
    """Test that asking to decompress a format that cannot be decompressed while fetching, eg zip, raises an error."""
    archive = _create_tar_gz(tmp_path, "scene_hh.tar.gz")
    with pytest.raises(NotImplementedError, match="zip"):
        fetch_file(archive.as_uri(), _empty_download_dir(tmp_path), decompress=["gz", "zip"])
