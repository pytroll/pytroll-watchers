CLI
***

The command-line tool can be used by invoking `pytroll-watcher <config-file>`. An example config-file can be::

   backend: minio
   fs_config:
     endpoint_url: my_endpoint.pytroll.org
     bucket_name: satellite-data-viirs
     storage_options:
       profile: profile_for_credentials
   publisher_config:
     name: viirs_watcher
   message_config:
     subject: /segment/viirs/l1b/
     atype: file
     data:
       sensor: viirs
     aliases:
       platform_name:
         npp: Suomi-NPP

It is also possible to fetch the file locally before continuing, with some information it the data config section::

  data_config:
    fetch:
      destination: /data/received_files

With `decompress` in the fetch section, files compressed in one of the listed formats ("gz" for .gz and .tgz files,
"bz2" for .bz2 files) are decompressed while being fetched, and written without the compression suffix (eg x.tar.gz and
x.tgz become x.tar, x.bz2 becomes x). Other files are fetched unchanged. This makes eg the members of a fetched tar
archive faster to read in place. Zip archives have no compression layer that can be removed while fetching, so "zip",
like any other format, is refused with an error::

  data_config:
    fetch:
      destination: /data/received_files
      decompress: [gz, bz2]


Unpacking of the file into it's component and subsequent publishing is achieved by passing the archive format
in the data config part, for example::

  data_config:
    unpack:
      format: zip

or for the case of a directory::

  data_config:
    unpack:
      format: directory
      include_dir_in_uid: true

When the archives come in different formats, eg from different providers, the format can be inferred from the name of
each archive: "zip" for .zip files, and "tar" for the others (eg .tar, .tar.gz, .tgz)::

  data_config:
    unpack:
      format: infer

A fetched archive can be unpacked too, by giving both `fetch` and `unpack`: the members of the fetched archive are
then published.

Configuration
_____________

The configuration of pytroll watchers’ CLI is done through a yaml configuration
file representing a dictionary (key-value pairs) of options. Similarly different functions in the library use that same dictionary (a python object in that case) as input parameter.
This section should apply to both dictionaries, unless otherwise specified.

The configuration is expected to contain the following four items:

- `fs_config` for the configuration of the filesystem to watch. The parameters to provide here differ depending on what backend is being used, so the curious reader is recommended to look at the description for the corresponding backend.
- `publiser_config` for the configuration of the publishing part. These parameters are passed directly to posttroll’s `create_publisher_from_dict`, so here again, please refer to the corresponding documentation.
- `message_config` for the configuration of the message to send when a new filesystem object is to be published. Most parameters here are passed to posttroll’s `Message` constructor (check the documentation too), with two exceptions, used instead for changing the file/object metadata:

  - `aliases` replaces values of the metadata. Say for example that the parsed file object from a local file system contains the `platform_name` field, and is set to a satellite short name `npp`. Providing an alias of the form `{platform_name: {npp: "Suomi-NPP"}}` will effectively set the platform name to "Suomi-NPP". Each value of the aliases dictionary is itself a dictionary, so multiple key-value pairs can be provided here to support multiple cases.
  - `rename` renames fields of the metadata, eg `{operationalMode: sensor_mode}`. The aliases apply before renaming, and the subject is filled in after, so it uses the new names.

  The `subject` can contain fields of the metadata in braces, eg `/segment/sar/{platform_name}/`. The `atype` can be left out: the message type follows from what is published, "dataset" for several files (eg the contents of an unpacked archive) and "file" otherwise (see :doc:`published`).
- `data_config` (optional) for the configuration of the "processing" to be done to the incoming filesystem events. At the moment, there are two possibilities: `fetch` for fetching remote data locally before advertising the event, and `unpack` to send the advertising the components of the event (e.g. in the case the user wants to advertise the contents of a receive zip file event). More information on how to format these options is shown in the examples above.

Finally, the last element for the case of the configuration file for the CLI is the top-level `backend` parameter which tells pytroll-watcher which backend to use. The list of available backends is available as entry points defined in the pyproject.toml file.
