"""Module to provide file generator and publisher for the Copernicus dataspace contents.

It polls the catalogue using OData for new data (https://documentation.dataspace.copernicus.eu/APIs/OData.html) and
generates locations for the data on the S3 services (https://documentation.dataspace.copernicus.eu/APIs/S3.html).

Note:
    The OData and S3 services require two different set of credentials. OData credentials can be passed as
    "username" and "password" in the configuration file, as "OAUTH_USERNAME" and "OAUTH_PASSWORD" in the environment
    or in a netrc file pointed to by the config's "netrc_file" (optional for `~/.netrc`) and "netrc_host".
    S3 credentials can be passed through the standard AWS config files or environment variables.

To resume where it left off after a restart, the watcher can save the latest publication time of the data it generated
in a `state_file`, a file holding one line with that time, after each poll. At startup, the data published after the
saved time is fetched, instead of since `start_from`, which is then only used for the first start. Following the XDG
specification, the state file can for example be put in `~/.local/state/pytroll-watchers/`; its directory is created if
needed.


Note:
    The sensor is published in lower case, eg "sar" for Sentinel-1, which is the value to give in the `aliases`.

Warning:
    Only the first page of the answer of the catalogue, ie 20 products, is read at each poll, and the next poll goes on
    from the latest publication time read. As the catalogue does not promise to list the products in publication order,
    products can be missed when more than 20 are published between two polls, eg when starting with a long
    `start_from`: keep `start_from` short enough for the first poll, the `state_file` taking over after it.

Example of configuration file to retrieve SAR data from dataspace:

.. code-block:: yaml


    backend: dataspace
    fs_config:
      filter_string: "contains(Name,'IW_GRDH')"
      dataspace_auth:
        netrc_host: catalogue.dataspace.copernicus.eu
      storage_options:
        profile: copernicus
      polling_interval:
        minutes: 10
      start_from:
        hours: 1
      state_file: ~/.local/state/pytroll-watchers/s1_watcher_last_published
    publisher_config:
      name: s1_watcher
      nameservers: false
      port: 3000
    message_config:
      subject: /segment/s1/l1b/
      aliases:
        sensor:
          sar: SAR-C
    data_config:
      unpack:
        format: directory
        include_dir_in_uid: true
"""

import datetime
import logging
import time
from contextlib import suppress
from functools import cache

from oauthlib.oauth2 import LegacyApplicationClient
from requests.exceptions import RequestException
from requests_oauthlib import OAuth2Session
from upath import UPath

from pytroll_watchers.common import fromisoformat, get_oauth_credentials, load_saved_time, run_every, save_time
from pytroll_watchers.publisher import file_publisher_from_generator

client_id = "cdse-public"
token_url = "https://identity.dataspace.copernicus.eu/auth/realms/CDSE/protocol/openid-connect/token"  # noqa
TOKEN_EXPIRY_MARGIN = 60
logger = logging.getLogger(__name__)


def file_publisher(config):
    """Publish files coming from local filesystem events.

    Args:
        config: the configuration dictionary, containing in particular an fs_config section, which is the configuration
        for the filesystem watching, will be passed as argument to `file_generator`. The other sections are passed
        further to ``file_publisher_from_generator``.
    """
    fs_config = config["fs_config"]
    logger.info(f"Starting watch on dataspace for '{fs_config['filter_string']}'")
    generator = file_generator(**fs_config)
    return file_publisher_from_generator(generator, config)


def file_generator(filter_string,
                   polling_interval,
                   dataspace_auth,
                   start_from=None,
                   storage_options=None,
                   state_file=None):
    """Generate new objects by polling copernicus dataspace.

    Args:
        filter_string: the filter to use for narrowing the data to poll. For example, to poll level 1 olci data, it can
            be `contains(Name,'OL_1_EFR')`. For more information of the filter parameters, check:
            https://documentation.dataspace.copernicus.eu/APIs/OData.html
        polling_interval: the interval (timedelta object or kwargs to timedelta) at which the dataspace will be polled.
        dataspace_auth: the authentication information, as a dictionary. It can be a dictionary with `username` and
            `password` keys, or with `netrc_host` and optionaly `netrc_file` if the credentials are to be fetched with
            netrc.
        start_from: how far back in time to fetch the data the first time. This is helpful for the first iteration of
            the generator, so that data from the past can be fetched, to fill a possible gap. Default to 0, meaning
            nothing older than when the generator starts will be fetched. Same format accepted as polling_interval.
        storage_options: The options to pass the S3Path instance, usually include ways to get credentials to the
            copernicus object store, like `profile` from the .aws configuration files.
        state_file: The file to save the latest publication time of the data generated in after each poll, to resume
            from it after a restart, instead of `start_from`. Optional.

    Yields:
        Tuples of UPath (s3) and metadata.

    """
    with suppress(TypeError):
        polling_interval = datetime.timedelta(**polling_interval)
    with suppress(TypeError):
        start_from = datetime.timedelta(**start_from)
    if start_from is None:
        start_from = datetime.timedelta(0)

    last_pub_date = load_saved_time(state_file) or datetime.datetime.now(datetime.timezone.utc) - start_from

    for next_check in run_every(polling_interval):
        for s3path, metadata in _published_since(last_pub_date, filter_string, dataspace_auth, storage_options):
            last_pub_date = _update_last_publication_date(last_pub_date, metadata)
            yield s3path, metadata
        if state_file is not None:
            save_time(state_file, last_pub_date)
        logger.info("Finished polling.")
        if next_check > datetime.datetime.now(datetime.timezone.utc):
            logger.info(f"Next iteration at {next_check}")


def _published_since(last_publication_date, filter_string, dataspace_auth, storage_options):
    """Get the data published since `last_publication_date`, or none if the catalogue cannot be read."""
    try:
        return list(generate_download_links_since(filter_string, dataspace_auth, last_publication_date,
                                                  storage_options))
    except RequestException as err:
        logger.error(f"Could not poll the dataspace: {err}")
        return []


def _update_last_publication_date(last_publication_date, metadata):
    """Update the last publication data based on the metadata."""
    publication_date = fromisoformat(metadata.pop("PublicationDate"))
    if publication_date > last_publication_date:
        last_publication_date = publication_date
    return last_publication_date


def generate_download_links_since(filter_string, dataspace_auth, last_publication_date, storage_options):
    """Generate download links for data that was published since a given `last publication_date`.

    Example:
        To fetch download link since yesterday, using netrc-stored credentials, and an AWS S3 profile:

        >>> from pytroll_watchers.dataspace_watcher import generate_download_links_since
        >>> filter_string = "contains(Name,'OL_1_EFR')"
        >>> dataspace_auth = dict(netrc_host="dataspace.copernicus.eu")
        >>> last_publication_date = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=24)
        >>> storage_options = dict(profile="my_copernicus_s3_profile")
        >>> generator = generate_download_links_since(filter_string, dataspace_auth, last_publication_date,
        ...                                           storage_options)

    """
    pub_limit = f"PublicationDate gt {last_publication_date.strftime('%Y-%m-%dT%H:%M:%S.%fZ')}"
    filter_string_with_pub_limit = f"{filter_string} and {pub_limit}"

    yield from generate_download_links(filter_string_with_pub_limit, dataspace_auth, storage_options)


def generate_download_links(filter_string: str, dataspace_auth, storage_options):
    """Generate download links for a given filter_string."""
    if storage_options is None:
        storage_options = {}
    oauth = get_oauth(**dataspace_auth)

    url = f"https://catalogue.dataspace.copernicus.eu/odata/v1/Products?$filter={filter_string}&$expand=Attributes"
    resp = oauth.get(url)
    metadatas = resp.get("value", [])
    for metadata in metadatas:
        s3path = UPath("s3:/" + metadata["S3Path"], **storage_options)
        mda = dict()
        attributes = _construct_attributes_dict(metadata)
        mda["platform_name"] = (attributes.pop("platformShortName").capitalize() +
                                attributes.pop("platformSerialIdentifier", ""))
        mda["sensor"] = attributes.pop("instrumentShortName", "").lower()
        mda["product_type"] = attributes.pop("productType")
        mda["start_time"] = fromisoformat(attributes.pop("beginningDateTime"))
        mda["end_time"] = fromisoformat(attributes.pop("endingDateTime"))
        mda["orbit_number"] = int(attributes.pop("orbitNumber"))
        mda.update(attributes)
        mda["boundary"] = metadata["GeoFootprint"]
        mda["PublicationDate"] = metadata["PublicationDate"]

        for checksum in metadata["Checksum"]:
            if checksum.get("Algorithm") == "MD5":
                mda["checksum"] = dict(algorithm=checksum["Algorithm"], hash=checksum["Value"])
                break
        mda["size"] = int(metadata["ContentLength"])

        yield s3path, mda


def _construct_attributes_dict(entry):
    """Construct a dict from then "results" item in entry."""
    results = entry["Attributes"]
    attributes = {result["Name"]: result["Value"] for result in results}
    return attributes


@cache
def get_oauth(**dataspace_auth):
    """Get the OAuth'ed session."""
    oauth = CopernicusOAuth2Session(dataspace_auth)
    return oauth


class CopernicusOAuth2Session():
    """An oauth2 session for copernicus dataspace."""


    def __init__(self, dataspace_auth):
        """Set up the session."""
        dataspace_credentials = get_oauth_credentials(dataspace_auth)
        self._oauth = OAuth2Session(client=LegacyApplicationClient(client_id=client_id))
        def compliance_hook(response):
            response.raise_for_status()
            return response

        self._oauth.register_compliance_hook("access_token_response", compliance_hook)
        self._token_user, self._token_pass = dataspace_credentials

    def get(self, url, timeout=None):
        """Run a get request."""
        self.fetch_token()
        return self._oauth.get(url, timeout=timeout).json()

    def post(self, url, payload=None, timeout=None):
        """Post a payload."""
        self.fetch_token()
        return self._oauth.post(url, json=payload, timeout=timeout).json()

    def has_valid_token(self):
        """Do we have a token valid long enough for a request to reach the server before it expires."""
        return self._oauth.token and self._oauth.token["expires_at"] > time.time() + TOKEN_EXPIRY_MARGIN

    def fetch_token(self):
        """Fetch the token."""
        if not self.has_valid_token():
            self._oauth.fetch_token(token_url=token_url,
                                    username=self._token_user,
                                    password=self._token_pass)
