"""Tests for the publisher functionality."""

import os
import tarfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from shutil import make_archive
from zipfile import ZipFile

import pytest
from posttroll.message import Message
from posttroll.testing import patched_publisher
from upath import UPath

from pytroll_watchers.publisher import file_publisher_from_generator


def test_unpacking_raises_warning_when_passed_via_message_config(tmp_path):
    """Test unpacking the watched file's components to a dataset message."""
    file1 = tmp_path / "to_zip" / "file1"
    file2 = tmp_path / "to_zip" / "file2"
    zip_file = tmp_path / "archived.zip"

    file1.parent.mkdir()

    open(file1, "a").close()
    open(file2, "a").close()

    make_archive(os.path.splitext(zip_file)[0], "zip", tmp_path / "to_zip")

    path = UPath("file://" + str(zip_file))

    publisher_settings = dict(nameservers=False, port=1979)
    message_settings = dict(subject="/segment/olci/l2/", atype="dataset", data=dict(sensor="olci"),
                            unpack="zip")

    with patched_publisher():
        with pytest.deprecated_call(match="data_config"):
            file_publisher_from_generator([[path, dict()]],
                                          dict(publisher_config=publisher_settings,
                                               message_config=message_settings))


def test_unpacking(tmp_path):
    """Test unpacking the watched file's components to a dataset message."""
    file1 = tmp_path / "to_zip" / "file1"
    file2 = tmp_path / "to_zip" / "file2"
    zip_file = tmp_path / "archived.zip"

    file1.parent.mkdir()

    open(file1, "a").close()
    open(file2, "a").close()

    make_archive(os.path.splitext(zip_file)[0], "zip", tmp_path / "to_zip")

    path = UPath("file://" + str(zip_file))

    publisher_settings = dict(nameservers=False, port=1979)
    message_settings = dict(subject="/segment/olci/l2/", atype="dataset", data=dict(sensor="olci"))
    data_config = dict(unpack=dict(format="zip"))

    with patched_publisher() as messages:
        file_publisher_from_generator([[path, dict()]],
                                      dict(publisher_config=publisher_settings,
                                           message_config=message_settings,
                                           data_config=data_config))

    assert "zip://file1" in messages[0]
    assert "zip://file2" in messages[0]


def test_unpacking_tar(tmp_path):
    """Test unpacking the watched file's components to a dataset message."""
    file1 = tmp_path / "to_tar" / "file1"
    file2 = tmp_path / "to_tar" / "file2"
    tar_file = tmp_path / "S3A" / "archived.tar"

    file1.parent.mkdir()
    tar_file.parent.mkdir()

    open(file1, "a").close()
    with open(file2, "a") as fd:
        fd.write("hello")

    make_clean_tar(tmp_path / "to_tar", tar_file)

    path = UPath("file://" + str(tar_file))

    publisher_settings = dict(nameservers=False, port=1979)
    message_settings = dict(subject="/segment/olci/l2/", atype="dataset", data=dict(sensor="olci"))
    data_config = dict(unpack=dict(format="tar"))

    with patched_publisher() as messages:
        file_publisher_from_generator([[path, dict()]],
                                      dict(publisher_config=publisher_settings,
                                           message_config=message_settings,
                                           data_config=data_config))

    assert "tar://file1" in messages[0]
    assert "tar://file2" in messages[0]


def test_unpacking_tar_over_sftp(tmp_path):
    """Test that unpacking a tar file represented as an sftp path does not attempt SSH connections.

    The fixture uses a localhost port that refuses connections so any real SSH attempt fails immediately.
    """
    file1 = tmp_path / "to_tar" / "file1.nc"
    file1.parent.mkdir()
    file1.write_text("data")

    tar_file = tmp_path / "archive.tar"
    make_clean_tar(tmp_path / "to_tar", tar_file)

    sftp_path = UPath(f"sftp://127.0.0.1{tar_file}", host="127.0.0.1", port=1)

    publisher_settings = dict(nameservers=False, port=1979)
    message_settings = dict(subject="/segment/olci/l2/", atype="dataset", data=dict(sensor="olci"))
    data_config = dict(unpack=dict(format="tar"))

    with patched_publisher() as messages:
        file_publisher_from_generator([[sftp_path, {}]],
                                      dict(publisher_config=publisher_settings,
                                           message_config=message_settings,
                                           data_config=data_config))

    assert len(messages) == 1
    assert "tar://file1.nc" in messages[0]
    assert "host" in messages[0]
    assert "filesystem" in messages[0]


def make_clean_tar(source_dir, dest_tar):
    """Create a tar archive without the literal './' prefix."""
    with tarfile.open(dest_tar, "w") as tar:
        for root, _, files in os.walk(source_dir):
            for file in files:
                full_path = os.path.join(root, file)
                arcname = os.path.relpath(full_path, source_dir)
                tar.add(full_path, arcname=arcname)


def test_unpacking_directory(tmp_path):
    """Test unpacking the watched directory's components to a dataset message."""
    file1 = tmp_path / "my_dir" / "file1"
    file2 = tmp_path / "my_dir" / "file2"

    dirpath = file1.parent
    dirpath.mkdir()

    open(file1, "a").close()
    open(file2, "a").close()

    path = UPath("file://" + str(dirpath))

    publisher_settings = dict(nameservers=False, port=1979)
    message_settings = dict(subject="/segment/olci/l2/", atype="dataset", data=dict(sensor="olci"))
    data_config = dict(unpack=dict(format="directory", include_dir_in_uid=True))

    with patched_publisher() as messages:
        file_publisher_from_generator([[path, dict()]],
                                      dict(publisher_config=publisher_settings,
                                           message_config=message_settings,
                                           data_config=data_config))

    assert "my_dir/file1" in messages[0]
    assert "my_dir/file2" in messages[0]
    msg = Message.decode(messages[0])
    assert msg.data["dataset"][0]["uid"].startswith("my_dir")


def test_publish_paths_with_fetching(tmp_path):
    """Test publishing paths."""
    basename = "foo+bar,baz_.txt"
    filename = os.fspath(tmp_path / basename)
    with open(filename, "w"):
        pass

    destination = tmp_path / "downloaded"
    destination.mkdir()

    publisher_settings = dict(nameservers=False, port=1979)
    subject = "/hey/jude"
    atype = "atomic"
    message_settings = dict(atype="file", data=dict(sensor="viirs"))
    data_config = dict(fetch=dict(destination=destination))

    items = [(filename, dict(subject=subject, atype=atype,
                             data=dict(mime="txt")))]

    with patched_publisher() as messages:
        config = dict(publisher_config=publisher_settings,
                      message_config=message_settings,
                      data_config=data_config)
        file_publisher_from_generator(items, config)

    assert "uri" not in message_settings["data"]
    assert len(messages) == 1
    message = Message(rawstr=messages[0])
    assert message.subject == subject
    assert message.type == "file"
    assert message.data["sensor"] == "viirs"

def test_publish_interpolates_topic(tmp_path):
    """Test publishing paths."""
    basename = "foo+bar,baz_.txt"
    filename = os.fspath(tmp_path / basename)
    with open(filename, "w"):
        pass

    destination = tmp_path / "downloaded"
    destination.mkdir()

    publisher_settings = dict(nameservers=False, port=1979)
    subject = "/some/data/stream/{platform_name}"
    atype = "atomic"
    message_settings = dict(atype="file", data=dict(sensor="viirs"))
    data_config = dict(fetch=dict(destination=destination))

    items = [(filename, dict(subject=subject, atype=atype,
                             data=dict(mime="txt", platform_name="mysat")))]

    with patched_publisher() as messages:
        config = dict(publisher_config=publisher_settings,
                      message_config=message_settings,
                      data_config=data_config)
        file_publisher_from_generator(items, config)

    message = Message(rawstr=messages[0])
    assert message.subject == "/some/data/stream/mysat"


def test_unpacking_tar_can_include_dir_in_uid(tmp_path):
    """Test that the package directory can be included in the uids of an unpacked archive.

    Packages like SAFE/SEN3 name their members generically (eg `xfdumanifest.xml`), so the uid is only unique
    if the package directory is part of it.
    """
    package = "S3A_OL_2_WFR____20260905T085117_20260905T085417.SEN3"
    member = tmp_path / "to_tar" / package / "xfdumanifest.xml"
    member.parent.mkdir(parents=True)
    member.write_text("manifest")

    tar_file = tmp_path / "archived.tar"
    make_clean_tar(tmp_path / "to_tar", tar_file)

    path = UPath("file://" + str(tar_file))

    publisher_settings = dict(nameservers=False, port=1979)
    message_settings = dict(subject="/segment/olci/l2/", atype="dataset", data=dict(sensor="olci"))
    data_config = dict(unpack=dict(format="tar", include_dir_in_uid=True))

    with patched_publisher() as messages:
        file_publisher_from_generator([[path, dict()]],
                                      dict(publisher_config=publisher_settings,
                                           message_config=message_settings,
                                           data_config=data_config))

    msg = Message.decode(messages[0])
    assert msg.data["dataset"][0]["uid"] == package + "/xfdumanifest.xml"


def test_unpacking_several_archives_to_one_dataset(tmp_path):
    """Test that the archives of a list of paths are unpacked to one dataset, eg one archive per polarization."""
    message = _publish_polarizations_as_one_message(tmp_path, data_config=dict(unpack=dict(format="tar")))
    assert _uids_in(message) == ["image_hh.tif", "image_hv.tif"]


def test_publishing_several_files_as_one_dataset(tmp_path):
    """Test that a list of paths is published as one dataset when there is nothing to unpack."""
    message = _publish_polarizations_as_one_message(tmp_path, data_config=dict())
    assert _uids_in(message) == ["scene_hh.tar.gz", "scene_hv.tar.gz"]


def test_unpacking_a_fetched_archive(tmp_path):
    """Test that an archive can be fetched, then unpacked."""
    archive = _hh_archive(tmp_path)
    destination = tmp_path / "fetched"
    destination.mkdir()
    data_config = dict(fetch=dict(destination=str(destination)), unpack=dict(format="tar"))
    assert _uids_in(_published_message(archive, data_config)) == ["image_hh.tif"]


def test_publishing_the_members_of_a_fetched_and_decompressed_archive(tmp_path):
    """Test that a gzipped archive can be decompressed when fetched, and its members published from the tar."""
    archive = _hh_archive(tmp_path)
    destination = tmp_path / "fetched"
    destination.mkdir()
    data_config = dict(fetch=dict(destination=str(destination), decompress=["gz"]), unpack=dict(format="infer"))
    dataset = _published_message(archive, data_config).data["dataset"]
    assert [file["uri"] for file in dataset] == [f"tar://image_hh.tif::file://{destination}/scene_hh.tar"]


def test_the_members_of_an_archive_are_published_as_a_dataset_without_configuring_it(tmp_path):
    """Test that the message type is dataset when the archive is unpacked, without having to configure it."""
    archive = _hh_archive(tmp_path)
    message = _published_message(archive, dict(unpack=dict(format="tar")), dict(subject="/segment/sar/"))
    assert message.type == "dataset"


def test_a_file_is_published_as_a_file_without_configuring_it(tmp_path):
    """Test that the message type is file when a file is published as is, without having to configure it."""
    archive = _hh_archive(tmp_path)
    message = _published_message(archive, dict(), dict(subject="/segment/sar/"))
    assert message.type == "file"


def test_the_members_of_an_archive_are_published_as_a_dataset_even_if_configured_as_a_file(tmp_path, caplog):
    """Test that a configured message type contradicting the data is corrected, and the mistake reported."""
    archive = _hh_archive(tmp_path)
    message = _published_message(archive, dict(unpack=dict(format="tar")), dict(subject="/segment/sar/", atype="file"))
    assert message.type == "dataset"
    assert "Publishing as a dataset, not a file as configured" in caplog.text


def test_other_message_types_than_file_and_dataset_are_published_as_configured(tmp_path):
    """Test that the message type is only derived from the data when it is a file or a dataset."""
    message = _published_message(_hh_archive(tmp_path), dict(), dict(subject="/segment/sar/", atype="collection"))
    assert message.type == "collection"


def test_metadata_fields_can_be_renamed(tmp_path):
    """Test that a field of the metadata can be renamed in the message, eg operationalMode to sensor_mode."""
    message = _published_with_renamed_fields(_hh_archive(tmp_path), dict(operationalMode="IW"))
    assert message.data["sensor_mode"] == "IW"


def test_metadata_without_a_field_to_rename_is_published(tmp_path):
    """Test that a message is published when its metadata does not have the field to rename, eg for another product."""
    message = _published_with_renamed_fields(_hh_archive(tmp_path), dict(sensor="sar"))
    assert "sensor_mode" not in message.data


def test_unpacking_archives_of_inferred_formats(tmp_path):
    """Test that the format of the archives can be inferred from their names, as providers use different ones."""
    zip_archive = tmp_path / "scene_hv.zip"
    with ZipFile(zip_archive, "w") as archive:
        archive.writestr("image_hv.tif", b"data")
    paths = [_hh_archive(tmp_path), UPath("file://" + str(zip_archive))]
    message = _published_message(paths, dict(unpack=dict(format="infer")))
    assert _uids_in(message) == ["image_hh.tif", "image_hv.tif"]


def test_fetching_the_files_of_a_message_at_once(tmp_path, server_expecting_simultaneous_requests):
    """Test that the files of a message are fetched simultaneously, as signed links can expire quickly."""
    server = server_expecting_simultaneous_requests
    paths = [UPath(f"{server}/scene_{polarization}.tif") for polarization in ("hh", "hv")]
    message_settings = dict(subject="/segment/sar/", atype="dataset", data=dict(sensor="sar"))
    with patched_publisher() as messages:
        file_publisher_from_generator([[paths, dict()]],
                                      dict(publisher_config=dict(nameservers=False, port=1979),
                                           message_config=message_settings,
                                           data_config=dict(fetch=dict(destination=str(tmp_path)))))
    assert _uids_in(Message.decode(messages[0])) == ["scene_hh.tif", "scene_hv.tif"]


@pytest.fixture
def server_expecting_simultaneous_requests():
    """Run a local http server answering two requests only when both arrived, like links expiring after a while."""
    barrier = threading.Barrier(2, timeout=2)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            try:
                barrier.wait()
            except threading.BrokenBarrierError:
                self.send_error(503)
                return
            self.send_response(200)
            self.send_header("Content-Length", "4")
            self.end_headers()
            self.wfile.write(b"data")

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()


def test_failures_to_publish_are_handed_to_the_generator(tmp_path):
    """Test that a failure to publish a file is given to the generator, eg so that it can retry later."""
    existing_file = tmp_path / "existing.tif"
    existing_file.write_bytes(b"data")
    destination = tmp_path / "fetched"
    destination.mkdir()

    def generator_handling_failures():
        try:
            yield UPath("file://" + str(tmp_path / "missing.tif")), dict()
        except FileNotFoundError:
            yield UPath("file://" + str(existing_file)), dict()

    message_settings = dict(subject="/segment/sar/", atype="file", data=dict(sensor="sar"))
    with patched_publisher() as messages:
        file_publisher_from_generator(generator_handling_failures(),
                                      dict(publisher_config=dict(nameservers=False, port=1979),
                                           message_config=message_settings,
                                           data_config=dict(fetch=dict(destination=str(destination)))))
    assert [Message.decode(message).data["uid"] for message in messages] == ["existing.tif"]


def test_failures_to_publish_items_of_a_list_are_raised(tmp_path):
    """Test that a failure to publish an item is raised when the items do not come from a generator."""
    message_settings = dict(subject="/segment/sar/", atype="file", data=dict(sensor="sar"))
    with patched_publisher(), pytest.raises(FileNotFoundError):
        file_publisher_from_generator([(UPath("file://" + str(tmp_path / "missing.tif")), dict())],
                                      dict(publisher_config=dict(nameservers=False, port=1979),
                                           message_config=message_settings,
                                           data_config=dict(fetch=dict(destination=str(tmp_path)))))


def _publish_polarizations_as_one_message(directory, data_config):
    """Publish the archives of two polarizations as one message, and return it."""
    paths = [UPath("file://" + str(_create_tar_gz(directory, polarization))) for polarization in ("hh", "hv")]
    return _published_message(paths, data_config)


def _published_message(paths, data_config, message_settings=None):
    """Publish the path or paths as one message, and return it."""
    if message_settings is None:
        message_settings = dict(subject="/segment/sar/", atype="dataset", data=dict(sensor="sar"))
    with patched_publisher() as messages:
        file_publisher_from_generator([[paths, dict()]],
                                      dict(publisher_config=dict(nameservers=False, port=1979),
                                           message_config=message_settings,
                                           data_config=data_config))
    return Message.decode(messages[0])


def _published_with_renamed_fields(path, metadata):
    """Publish the path with its metadata, renaming operationalMode to sensor_mode, and return the message."""
    message_settings = dict(subject="/segment/sar/", rename=dict(operationalMode="sensor_mode"))
    with patched_publisher() as messages:
        file_publisher_from_generator([(path, metadata)], dict(publisher_config=dict(nameservers=False, port=1979),
                                                               message_config=message_settings))
    return Message.decode(messages[0])


def _uids_in(message):
    """Get the uids of the files of the dataset in the message."""
    return [file_location["uid"] for file_location in message.data["dataset"]]


def _hh_archive(directory):
    """Create a gzipped tar archive of the hh polarization, and return its path."""
    return UPath("file://" + str(_create_tar_gz(directory, "hh")))


def _create_tar_gz(directory, polarization):
    """Create a gzipped tar archive containing an image of the polarization."""
    image = directory / f"image_{polarization}.tif"
    image.write_bytes(b"data")
    archive = directory / f"scene_{polarization}.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(image, arcname=image.name)
    return archive
