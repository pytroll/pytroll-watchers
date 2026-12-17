"""Common functions for publishing messages."""

import datetime
import logging
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from copy import deepcopy
from typing import Any
from urllib.parse import unquote
from warnings import warn

import fsspec
from posttroll.message import Message
from posttroll.publisher import create_publisher_from_dict_config
from trollsift import parse
from upath import UPath

from pytroll_watchers.fetch import fetch_file

logger = logging.getLogger(__name__)


class SecurityError(Exception):
    """An exception for breaking security rules."""


def file_publisher_from_generator(generator: Iterable[tuple[UPath, dict[str, Any]]],
                                  config: dict[str, Any]) -> None:
    """Publish files coming from local filesystem events.

    Args:
        generator: the generator to use for producing files. The generator must yield tuples of
            (filename, file_metadata). The filename can also be a list of filenames, eg of archives to unpack, to
            publish their files together as one dataset.
        config: the configuration containing the parameters to use for publishing data. It should contain the following
                sections:
                  - publisher_config: The configuration dictionary to pass to the posttroll publishing functions.
                  - message_config: The information needed to complete the posttroll message generation. Will be amended
                      with the file metadata, and passed directly to posttroll's Message constructor.
                  - data_config: The information about the processing to do on the uris before sending.
                      The `fetch` section, if present, will trigger the fetching of the file locally before sendig the
                      (adjusted) uri further. The parameter `destination` should be provided as the directory to put
                      the downloaded files in. The list `decompress` (empty by default) gives the compression
                      formats to decompress while fetching, "gz" and/or "bz2", eg a .tar.gz is written as a .tar.
                      The `unpack` section that contains the packing `format` for the archive (eg "zip"), or
                      "directory", or "infer" to choose between "zip" and "tar" from the name of each archive. The contents of the archive or directory will be published as a "dataset".
                      It is also possible to set the boolean "include_dir_in_uid" to true so that the full relative
                      path of the file is provided as uid instead of just its basename (False by default). This is
                      needed for packages whose members have generic names (eg SAFE/SEN3, where every package
                      contains a file called "xfdumanifest.xml"), since a bare basename does not identify the data.

    Side effect:
        Publishes posttroll messages containing the location of the file with the following fields:
          - The "uid" which is the unique filename of the file.
          - The "uri" which provides an fsspec-style uri to the file. This does not however contain the connection
            parameters, or storage options of the filesystems referred to.
          - The "filesystem" which is the json-serialized filesystem information that can then be fed to fsspec.
          - The "path" which is the path of the file inside the filesystem.

        For example, the file
          - uid: `S3B_OL_1_EFR____20240415T074029_20240415T074329_20240415T094236_0179_092_035_1620_PS2_O_NR_003.SEN3/Oa02_radiance.nc`
          - uri: `s3:///eodata/Sentinel-3/OLCI/OL_1_EFR___/2024/04/15/S3B_OL_1_EFR____20240415T074029_20240415T074329_20240415T094236_0179_092_035_1620_PS2_O_NR_003.SEN3/Oa02_radiance.nc`
          - filesystem: `{"cls": "s3fs.core.S3FileSystem", "protocol": "s3", "args": [], "profile": "my_profile"}`
          - path: `/eodata/Sentinel-3/OLCI/OL_1_EFR___/2024/04/15/S3B_OL_1_EFR____20240415T074029_20240415T074329_20240415T094236_0179_092_035_1620_PS2_O_NR_003.SEN3/Oa02_radiance.nc`
    """  # noqa
    publisher_config = config.pop("publisher_config")
    publisher = create_publisher_from_dict_config(publisher_config)
    publisher.start()


    with closing(publisher):
        for msg in _messages(generator, config):
            logger.info(f"Sending {str(msg)}")
            publisher.send(str(msg))


def _messages(generator, config):
    """Generate the messages of the items of the generator, handing the failures to create them back to it."""
    items = iter(generator)
    item = next(items, None)
    while item is not None:
        try:
            message = _create_message(*item, config)
        except Exception as err:
            item = _next_after_failure(items, err)
            continue
        yield message
        item = next(items, None)


def _next_after_failure(items, failure):
    """Hand the failure to the items if they come from a generator, and get the next item, or None if none is left."""
    if not hasattr(items, "throw"):
        raise failure
    try:
        return items.throw(failure)
    except StopIteration:
        return None


def _create_message(file_item, file_metadata, config):
    config = deepcopy(config)
    message_config = config.pop("message_config", dict())
    unpack = message_config.pop("unpack", None)
    if unpack is not None:
        warn("The `unpack` option should be passed inside the `data_config` section", DeprecationWarning, stacklevel=1)

    data_config = config.pop("data_config", dict())

    if file_metadata and ("data" in file_metadata):
        file_mda = deepcopy(file_metadata)
        message_data = file_mda.pop("data")
        message_parameters = file_mda
    else:
        message_data = file_metadata or dict()
        message_parameters = dict()
    message_parameters.update(message_config)
    message_parameters.setdefault("data", {})

    if isinstance(file_item, list):
        file_location_info = _prepare_data_as_one_dataset(file_item, data_config)
    else:
        file_location_info = prepare_data(file_item, data_config)
    message_parameters["data"].update(file_location_info)

    aliases = message_parameters.pop("aliases", {})
    apply_aliases(aliases, message_data)
    rename_fields(message_parameters.pop("rename", {}), message_data)

    message_parameters["data"].update(message_data)
    message_parameters["subject"] = message_parameters["subject"].format(**message_parameters["data"])
    message_parameters["atype"] = _message_type(message_parameters.get("atype"), message_parameters["data"])

    return Message(**message_parameters)


def _message_type(configured_type, data):
    """Get the type of the message publishing the data: a dataset of files, or a single file.

    Other types than these, eg from the generator, are kept as they are.
    """
    if configured_type not in (None, "file", "dataset"):
        return configured_type
    message_type = "dataset" if "dataset" in data else "file"
    if configured_type not in (None, message_type):
        logger.warning(f"Publishing as a {message_type}, not a {configured_type} as configured, to match the data")
    return message_type


def _prepare_data_as_one_dataset(file_items, data_config):
    """Prepare the data of the file items simultaneously, and gather the files they contain in one dataset.

    The file items are prepared simultaneously, so that eg signed links expiring quickly can all be fetched in time.
    """
    def prepare_with_own_config(file_item):
        return prepare_data(file_item, deepcopy(data_config))

    with ThreadPoolExecutor(max_workers=len(file_items)) as executor:
        prepared = list(executor.map(prepare_with_own_config, file_items))
    return {"dataset": [file_location for data in prepared for file_location in _file_locations_in(data)]}


def _file_locations_in(prepared_data):
    """Get the locations of the files in the prepared data: the unpacked files, or else the file itself."""
    return prepared_data.get("dataset", [prepared_data])


def prepare_data(file_item, data_config):
    """Prepare the data for further processing."""
    fetch = data_config.pop("fetch", {})
    if fetch:
        file_item = fetch_file(file_item, fetch["destination"], decompress=fetch.get("decompress", ()))

    unpack_info = data_config.pop("unpack", {})
    unpack = unpack_info.get("format", None)
    if unpack == "infer":
        unpack = _archive_format(file_item)

    include_dir = unpack_info.get("include_dir_in_uid", False)

    metadata = dict()
    if unpack == "directory":
        dataset = [_build_file_location(unpacked_file, _uid_within_dir(unpacked_file, file_item.name, include_dir))
            for unpacked_file in unpack_dir(file_item)]
        metadata["dataset"] = dataset
    elif unpack:
        dataset = [_build_file_location(unpacked_file, _uid_within_archive(unpacked_file, include_dir))
            for unpacked_file in unpack_archive(file_item, unpack)]
        metadata["dataset"] = dataset
    else:
        file_location = _build_file_location(file_item)
        metadata.update(file_location)
    return metadata


def _archive_format(file_item):
    """Infer the format of the archive from its name: zip, or else tar (eg .tar, .tar.gz, .tgz)."""
    return "zip" if str(file_item).endswith(".zip") else "tar"


def _uid_within_dir(file_item, dirname, include_dir):
    """Build the uid of a file unpacked from a directory."""
    if not include_dir:
        return file_item.name
    return dirname + file_item.path.rsplit(dirname, 1)[-1]


def _uid_within_archive(file_item, include_dir):
    """Build the uid of a file unpacked from an archive.

    The path of an archive member is already relative to the archive root, so it can be used as is.
    """
    if not include_dir:
        return file_item.name
    return file_item.path.lstrip("/")


def unpack_archive(path, unpack):
    """Unpack the path and yield the extracted filenames."""
    path = UPath(path)
    fs = fsspec.get_filesystem_class(unpack)(path.path, target_options=path.storage_options)
    files = fs.find("/")
    for fi in files:
        yield UPath(fi,
                    protocol=unpack,
                    target_protocol=path.protocol,
                    target_options=path.storage_options,
                    fo=as_uri(path))


def unpack_dir(path):
    """Unpack the directory and generate the files it contains (recursively)."""
    files = path.fs.find(path.path)
    for fi in files:
        yield UPath(fi,
                    protocol=path.protocol,
                    **path.storage_options)


def _filesystem_info(file_item):
    """Get filesystem serialization info from a UPath without connecting."""
    klass = fsspec.get_filesystem_class(file_item.protocol)
    instance = object.__new__(klass)
    instance.storage_options = file_item.storage_options
    instance.storage_args = ()
    return instance.to_dict(include_password=False)


def _build_file_location(file_item, uid=None):
    file_location = dict()
    try:
        file_location["filesystem"] = _filesystem_info(file_item)
        file_location["uri"] = as_uri(file_item)
        file_location["path"] = file_item.path
    except AttributeError:  # fileitem is not a UPath if it cannot access .fs
        file_location["uri"] = str(file_item)

    file_location["uid"] = uid or file_item.name
    return file_location


def as_uri(file_item):
    """Represent file item’s path as an unquoted uri."""
    with suppress(AttributeError):
        protocol = file_item.protocol
        if protocol.startswith("http"):
            return file_item.as_uri()
    return unquote(file_item.as_uri())


def apply_aliases(aliases, metadata):
    """Apply aliases to the metadata.

    Args:
        aliases: a dict containing dicts for each key to be aliases. For example
            `{"platform_name": {"npp": "Suomi-NPP}}` will replace the `platform_name` "npp" with "Suomi-NPP".
        metadata: the metadata to fix
    """
    for key, val in metadata.items():
        if key in aliases:
            metadata[key] = aliases[key].get(val, val)


def rename_fields(new_names, metadata):
    """Rename fields of the metadata.

    Args:
        new_names: the new name of each field to rename. For example `{"operationalMode": "sensor_mode"}` will rename
            the `operationalMode` field to `sensor_mode`. Fields missing from the metadata are ignored.
        metadata: the metadata to fix
    """
    for field, new_name in new_names.items():
        if field in metadata:
            metadata[new_name] = metadata.pop(field)


def fix_times(info):
    """Fix times so that date and time components are combined, and start time is before end time."""
    if "start_date" in info:
        info["start_time"] = datetime.datetime.combine(info["start_date"].date(),
                                                       info["start_time"].time())
        if "end_date" not in info:
            info["end_date"] = info["start_date"]
        del info["start_date"]
    if "end_date" in info:
        info["end_time"] = datetime.datetime.combine(info["end_date"].date(),
                                                     info["end_time"].time())
        del info["end_date"]
    if "end_time" in info:
        while info["start_time"] > info["end_time"]:
            info["end_time"] += datetime.timedelta(days=1)

def parse_metadata(file_pattern, path):
    """Parse metadata from the filename."""
    if file_pattern is not None:
        file_metadata = parse(file_pattern, path)
        fix_times(file_metadata)
    else:
        file_metadata = {}
    return file_metadata
