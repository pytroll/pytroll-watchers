"""Watcher for the rolling archive of the Copernicus Rapid Response Desk (RRD).

The RRD rolling archive holds the data of the Copernicus Contributing Missions already ordered by RRD users. The watcher
polls it for new data, orders it, and publishes it when available. At each poll:

- the configured collections are searched for data sensed in the last 48 hours, or since `start_from` if further back,
- the data found that is not in any order of the account placed in that time is ordered (data archived during the last
  polling interval waits for the next poll, to order the polarizations of an acquisition together),
- the available data of the recent orders of the account, matching the search and archived since `start_from` before
  the watcher started, is published once, with all the polarizations of an acquisition in one message.

To resume where it left off after a restart, the watcher can save the archiving time of the data it published in a
`state_file`, a file holding one line with that time (eg `2026-12-15T08:19:46.576000+00:00`). At startup, the data
archived after the saved time is looked for, instead of since `start_from`, which is then only used for the first start.
The time is saved after each acquisition published, never goes back, and is held back while an acquisition could not be
published (eg as the disk was full), so that it is not skipped after a restart. Setting the time back by hand makes the
watcher publish again what was archived since. Following the XDG specification, the state file can for example be put
in `~/.local/state/pytroll-watchers/`; its directory is created if needed.

As the orders of the account are checked at each poll, several watchers (eg for a test and a production environment)
can use the same account and the same configuration: the data is ordered by whichever watcher finds it first, and
published by each of them. Should two watchers order at the same time, the data may be ordered twice, but is still
published once by each watcher. As the watcher orders whatever is in the cart, a dedicated account is recommended.

The download links given by RRD are only valid for a minute, so the data should be fetched when published, with the
`fetch` option of the `data_config` section. The products are delivered as archives, zip or tar depending on the
provider, that can be unpacked into a dataset with the `unpack` option and the "infer" format. The tar archives are
gzipped: with `decompress: [gz]` in the `fetch` option, they are written as plain tar archives, whose members are much
faster to read in place.

The credentials for RRD are the ones of the Copernicus dataspace, and can be passed as "username" and "password" in the
"rrd_auth" section, as "OAUTH_USERNAME" and "OAUTH_PASSWORD" in the environment, or in a netrc file pointed to by
"netrc_file" (optional for `~/.netrc`) and "netrc_host".

The search filter is described in the RRD Search and Ordering API documentation: the collection ids are the ones of the
missions (eg 1 for TerraSAR-X/TanDEM-X, 13 for RADARSAT-2), and the metadata values are combined with the `in` operator.

Example of configuration file to retrieve wide swath SAR data for ice charting:

.. code-block:: yaml

    backend: rrd
    fs_config:
      filter:
        collections: [1, 3, 4, 10, 13, 15]
        polygon: [[9.08, 60.0], [16.25, 59.77], [17.5, 63.06], [21.83, 66.02], [26.41, 65.75], [22.22, 60.78],
                  [28.9, 60.82], [30.54, 60.01], [20.2, 53.57], [9.06, 53.5], [9.08, 60.0]]
        metadata:
          metadata_source: [ROLLING_ARCHIVE]
          resolution_class: [HR2, MR1]
          "sar:instrument_mode": [SAR_SC_S, SAR_WS_S, ScanSAR Wide, ScanSAR Huge, ScanSAR-1, ScanSAR-2, Wide, SCAN]
          "sar:polarizations": [HH, HV, VV, VH, HH_HV, VH_VV]
      rrd_auth:
        netrc_host: catalogue.dataspace.copernicus.eu
      order:
        activation_number: "1337"
        description: pytroll-watchers
      polling_interval:
        minutes: 5
      start_from:
        hours: 24
      state_file: ~/.local/state/pytroll-watchers/rrd_watcher_last_archived
    publisher_config:
      name: rrd_watcher
      nameservers: false
      port: 3000
    message_config:
      subject: /segment/sar/
    data_config:
      fetch:
        destination: /data/rrd
        decompress: [gz]
      unpack:
        format: infer
"""
import itertools
import logging
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote

from requests.exceptions import RequestException
from upath import UPath

from pytroll_watchers.common import load_saved_time, run_every, save_time
from pytroll_watchers.dataspace_watcher import get_oauth
from pytroll_watchers.publisher import file_publisher_from_generator

logger = logging.getLogger(__name__)

BASE_URL = "https://gateway-rrd.rapidresponse.copernicus.eu/api"
MINIMUM_LOOKBACK = timedelta(hours=48)
REQUEST_TIMEOUT_SECONDS = 120


class RRDError(Exception):
    """An error reported by RRD, or a failure to get an answer from it."""


class RRDRequests:
    """RRD requests."""
    def __init__(self, auth):
        """Initialise the request."""
        self._oauth =  get_oauth(**auth)

    def _post(self, endpoint, payload=None):
        """Post the payload to the endpoint, and raise the error RRD reports if any."""
        with _failures_as_rrd_errors():
            return _checked(self._oauth.post(BASE_URL + endpoint, payload, timeout=REQUEST_TIMEOUT_SECONDS))

    def _get(self, endpoint):
        """Get from the endpoint, and raise the error RRD reports if any."""
        with _failures_as_rrd_errors():
            return _checked(self._oauth.get(BASE_URL + endpoint, timeout=REQUEST_TIMEOUT_SECONDS))

    def get_profile(self):
        """Get the profile."""
        return self._oauth.get(BASE_URL + "/dred/mw/getprofile")

    def search(self, payload):
        """Search the catalogue with the given payload."""
        return self._post("/sor/mw/search", payload)

    def get_cart(self):
        """Get the cart."""
        return self._oauth.get(BASE_URL + "/dred/mw/getcart")

    def add_to_cart(self, payload):
        """Add to the cart."""
        return self._post("/dred/mw/addtocart", payload)

    def empty_cart(self):
        """Empty the cart."""
        return self._post("/dred/mw/emptyCart")

    def checkout(self, payload):
        """Checkout the cart."""
        return self._post("/dred/mw/checkout", payload)

    def get_order(self, order_id):
        """Get the order."""
        return self._get(f"/dred/mw/order/{order_id}")["order"]

    def list_orders(self, since):
        """List the orders of the user placed since the given time, newest first."""
        orders = []
        for page in itertools.count(1):
            answer = self._get(f"/dred/mw/orders?type=archive&sort_by=order_date&sort_order=DESC&limit=20&page={page}")
            recent_orders = _placed_since(answer["items"], since)
            orders.extend(recent_orders)
            if _is_last_page_to_read(answer, page, recent_orders):
                return orders

    def get_download(self, scene_id, index):
        """Get the signed url to download the file with the given index of the scene."""
        return self._get(f"/dred/mw/getdownload?sceneId={scene_id}&index={index}")["download"]

def _placed_since(orders, since):
    """Keep the orders placed since the given time."""
    return [order for order in orders if datetime.fromisoformat(order["order_date"]) >= since]


def _is_last_page_to_read(answer, page, recent_orders):
    """Tell if no more pages of orders need to be read: the last page is reached, or orders older than asked."""
    return page >= answer["total_pages"] or len(recent_orders) < len(answer["items"])


@contextmanager
def _failures_as_rrd_errors():
    """Raise the failures of the requests to RRD, like network errors or answers that are not json, as RRD errors."""
    try:
        yield
    except RequestException as err:
        raise RRDError(str(err)) from err


def _checked(result):
    """Raise the error RRD reports in the result if any, otherwise return the result."""
    if _reports_an_error(result):
        raise RRDError(result["message"])
    return result


def _reports_an_error(result):
    """Tell if RRD reports an error.

    RRD flags errors with "true" or True, and also flags finding nothing as an error, but without message.
    """
    return result["error"] in ("true", True) and bool(result["message"])


def to_rrd_time(time_instance):
    """Format a datetime as the millisecond precision UTC string RRD expects."""
    return time_instance.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def create_search_dict(start_time, end_time, collections=None, polygon=None, mda=None):
    """Create the payload to search the given time interval, collections, area and metadata values."""
    search = {"datetime": f"{to_rrd_time(start_time)}/{to_rrd_time(end_time)}"}
    if collections:
        search["collections"] = collections
    if mda:
        search["filter"] = {"op": "and",
                            "args": [{"op": "in", "args": [{"property": key}, values]}
                                     for key, values in mda.items()]}
    if polygon:
        search["intersects"] = {"type": "Polygon", "coordinates": [polygon]}
    return search


def search_collections(requester, search_filter, start_time, end_time):
    """Search each collection of the filter, and group the items found by collection."""
    return [{"collection_id": collection_id,
             "items": _search_collection(requester, collection_id, search_filter, start_time, end_time)}
            for collection_id in search_filter["collections"]]


def _search_collection(requester, collection_id, search_filter, start_time, end_time):
    """Search one collection with the filter, and return the items found."""
    payload = create_search_dict(start_time, end_time, [collection_id], search_filter["polygon"],
                                 search_filter["metadata"])
    return requester.search(payload)["features"]


def place_order(requester, request, found, order_config):
    """Order the items found, and return the id of the order, or None if nothing was found."""
    collections_with_items = [collection for collection in found if collection["items"]]
    if not collections_with_items:
        return None
    requester.add_to_cart({"order_type": "archive", "request": request, "collections": collections_with_items})
    checkout = requester.checkout({"activation_number": order_config["activation_number"],
                                   "order_description": order_config["description"]})
    return checkout["order"]["order_id"]


def available_scenes(order):
    """Get the scenes of the order that are available for download."""
    return [scene for scene in _scenes_of(order) if _status_of(scene) == "available"]


def _failed_scenes(order, found_ids):
    """Get the scenes found that did not become available, once their order is completed."""
    if not is_completed(order):
        return []
    return [scene for scene in _scenes_of(order)
            if scene["item"]["id"] in found_ids and _status_of(scene) != "available"]


def _status_of(scene):
    """Get the status of the scene in its order."""
    return scene["ccme_order"]["order_status"]


def _scenes_of(order):
    """Get all the scenes of the order."""
    return [scene for product in order["products"] for scene in product["scenes"]]


def is_completed(order):
    """Tell if all the scenes of the order have reached a final status."""
    return order["order_status"] == "Completed"


def download_links(requester, scene):
    """Get the links to download the files of the scene."""
    return [_as_signed_path(requester.get_download(scene["scene_id"], file_index))
            for file_index in range(_number_of_files(scene))]


def _one_per_archive(paths):
    """Keep one path per archive, as the scenes of the polarizations of an acquisition can share an archive."""
    return list({str(path): path for path in paths}.values())


def _number_of_files(scene):
    """Get the number of files delivered for the scene."""
    return len(scene["ccme_order"]["stac_ingestion_list"])


def _as_signed_path(signed_url):
    """Convert the signed url to a path to the file, with the signature as request parameters."""
    address, query = signed_url.split("?")
    return UPath(address, params=_parameters_keeping_plus_signs(query))


def _parameters_keeping_plus_signs(query):
    """Get the parameters of the query, without mistaking plus signs for spaces as form decoding does."""
    pairs = (parameter.split("=", 1) for parameter in query.split("&"))
    return {key: unquote(value) for key, value in pairs}


def group_by_acquisition(scenes):
    """Group the scenes of the same acquisition, eg the different polarizations of a SAR acquisition."""
    groups = {}
    for scene in scenes:
        groups.setdefault(_acquisition_of(scene), []).append(scene)
    return list(groups.values())


def _acquisition_of(scene):
    """Identify the acquisition the scene comes from."""
    properties = scene["item"]["properties"]
    return properties["platform"], properties["datetime"]


def acquisition_metadata(scenes):
    """Get the metadata of the acquisition the scenes come from."""
    first_item = scenes[0]["item"]
    properties = first_item["properties"]
    return {"platform_name": properties["platform"],
            "sensor": properties["instrument"].lower(),
            "start_time": min(_sensing_times(scenes)),
            "end_time": max(_sensing_times(scenes)),
            "polarizations": _polarizations_of(scenes),
            "instrument_mode": properties["sar:instrument_mode"],
            "boundary": first_item["geometry"],
            "collection_id": int(properties["mission_id"])}


def _sensing_times(scenes):
    """Get the times the sensing of the scenes started and ended, in whatever order RRD gives them."""
    return [datetime.fromisoformat(scene["item"]["properties"][key])
            for scene in scenes for key in ("start_datetime", "end_datetime")]


def _polarizations_of(scenes):
    """Get the polarizations of all the scenes, sorted."""
    return sorted(polarization for scene in scenes for polarization in scene["item"]["properties"]["sar:polarizations"])


def archived_between(found, since, until):
    """Keep the items found that were archived after `since` and until `until`."""
    return [dict(collection, items=[item for item in collection["items"] if since < _archiving_time(item) <= until])
            for collection in found]


def _archiving_times(found):
    """Get the archiving times of the items found, by item id."""
    return {item["id"]: _archiving_time(item) for collection in found for item in collection["items"]}


def _ordered_item_ids(orders):
    """Get the ids of the items in the orders."""
    return {scene["item"]["id"] for order in orders for scene in _scenes_of(order)}


def _not_in(found, item_ids):
    """Keep the items found that do not have one of the given ids."""
    return [dict(collection, items=[item for item in collection["items"] if item["id"] not in item_ids])
            for collection in found]


def _number_of_items(found):
    """Count the items found in all the collections."""
    return sum(len(collection["items"]) for collection in found)


def _archiving_time(item):
    """Get the time the item was archived at."""
    return datetime.fromisoformat(item["properties"]["ra:archiving_date"])


class PublishedArchivingTimes:
    """Keep track of the archiving times of the acquisitions published, to resume from them after a restart.

    The latest archiving time published is saved in the state file, if any, unless an acquisition could not be
    published: the time is then held back until it is, so that the acquisition is not skipped after a restart.
    """

    def __init__(self, archived_since, state_file):
        """Set up the tracking of the data archived after `archived_since`."""
        self._state_file = state_file
        self._saved = archived_since
        self._latest = archived_since
        self._not_published = set()

    def published(self, archived_at):
        """Record the publication of an acquisition, given the archiving times of its items by item id."""
        self._not_published.discard(frozenset(archived_at))
        self._latest = max(self._latest, *archived_at.values())
        self._save()

    def not_published(self, archived_at):
        """Record that an acquisition could not be published, given the archiving times of its items by item id."""
        self._not_published.add(frozenset(archived_at))

    def _save(self):
        """Save the latest archiving time published, if asked to and no acquisition is held back."""
        if self._state_file is not None and self._latest > self._saved and not self._not_published:
            self._saved = self._latest
            save_time(self._state_file, self._latest)


class RRDPoller:
    """Poll RRD for new data, order it, and generate it when it is available."""

    def __init__(self, search_filter, rrd_auth, order_config, polling_interval, archived_since,
                 lookback=MINIMUM_LOOKBACK, state_file=None):
        """Set up the poller, to handle the data archived after `archived_since`.

        The data sensed, and the orders placed, within the `lookback` time before each poll are looked at. The
        archiving time of the data published is saved in the `state_file`, if any, to resume from after a restart.
        """
        self._requester = RRDRequests(rrd_auth)
        self._search_filter = search_filter
        self._order_config = order_config
        self._polling_interval = polling_interval
        self._archived_since = archived_since
        self._lookback = lookback
        self._published_item_ids = set()
        self._reported_failures = set()
        self._published_archiving_times = PublishedArchivingTimes(archived_since, state_file)

    def poll(self, now):
        """Poll RRD once, and generate the paths and metadata of the acquisitions that became available."""
        try:
            found = self._search(now)
        except RRDError as err:
            logger.error(f"Could not search for new data: {err}")
            return
        try:
            self._order_new_data(found, now)
        except RRDError as err:
            logger.error(f"Could not order the new data: {err}")
        try:
            recent_orders = self._requester.list_orders(since=now - self._lookback)
        except RRDError as err:
            logger.error(f"Could not list the recent orders: {err}")
            return
        looked_for = archived_between(found, self._archived_since, now)
        yield from self._publish_available(recent_orders, _archiving_times(looked_for))

    def _search(self, now):
        """Search the data sensed recently."""
        logger.info(f"Looking for data archived between {self._archived_since} and {now - self._polling_interval}")
        return search_collections(self._requester, self._search_filter, now - self._lookback, now)

    def _order_new_data(self, found, now):
        """Order the data found that is not ordered yet, leaving the data archived since the last poll for the next."""
        sensed_since = now - self._lookback
        archived_until = now - self._polling_interval
        new = archived_between(found, self._archived_since, archived_until)
        new = _not_in(new, _ordered_item_ids(self._requester.list_orders(since=sensed_since)))
        request = create_search_dict(sensed_since, now, self._search_filter["collections"],
                                     self._search_filter["polygon"], self._search_filter["metadata"])
        order_id = place_order(self._requester, request, new, self._order_config)
        if order_id is not None:
            logger.info(f"Ordered {_number_of_items(new)} new item(s) as order {order_id}")

    def _publish_available(self, orders, archiving_times):
        """Generate the available acquisitions found by the search in the orders, and report the failed ones.

        The archiving times of the items found are given by item id.
        """
        for order in orders:
            scenes = [scene for scene in available_scenes(order) if scene["item"]["id"] in archiving_times]
            for acquisition in group_by_acquisition(self._unpublished(scenes)):
                yield from self._publish(acquisition, order, archiving_times)
            self._report_failures(order, archiving_times)

    def _report_failures(self, order, found_ids):
        """Report once the scenes found that failed."""
        for scene in _failed_scenes(order, found_ids):
            if scene["item"]["id"] not in self._reported_failures:
                logger.warning(f"Scene {scene['item']['id']} failed: {_status_of(scene)}")
                self._reported_failures.add(scene["item"]["id"])

    def _publish(self, scenes, order, archiving_times):
        """Generate the paths and metadata of the acquisition, and remember it as published when it was."""
        archived_at = {scene["item"]["id"]: archiving_times[scene["item"]["id"]] for scene in scenes}
        try:
            paths = _one_per_archive([path for scene in scenes for path in download_links(self._requester, scene)])
        except RRDError as err:
            logger.error(f"Could not get the download links of order {order['order_id']}: {err}")
            self._published_archiving_times.not_published(archived_at)
            return
        metadata = acquisition_metadata(scenes)
        logger.info(f"Publishing the {metadata['platform_name']} acquisition of {metadata['start_time']}")
        try:
            yield paths, metadata
        except Exception as err:
            logger.error(f"Could not publish the {metadata['platform_name']} acquisition of "
                         f"{metadata['start_time']}, retrying at the next poll: {err}")
            self._published_archiving_times.not_published(archived_at)
            return
        self._published_item_ids.update(scene["item"]["id"] for scene in scenes)
        self._published_archiving_times.published(archived_at)

    def _unpublished(self, scenes):
        """Keep the scenes not published yet."""
        return [scene for scene in scenes if scene["item"]["id"] not in self._published_item_ids]


def file_generator(filter, rrd_auth, order, polling_interval, start_from, state_file=None):  # noqa: A002
    """Generate the paths and metadata of the new data of RRD, polling it regularly.

    The data archived since the time saved in the `state_file`, if any, is generated, or else since `start_from` ago.
    """
    polling_interval = timedelta(**polling_interval)
    start_from = timedelta(**start_from)
    now = datetime.now(timezone.utc)
    archived_since = load_saved_time(state_file) or now - start_from
    poller = RRDPoller(filter, rrd_auth, order, polling_interval,
                       archived_since, max(MINIMUM_LOOKBACK, now - archived_since), state_file)
    for _ in run_every(polling_interval):
        yield from poller.poll(datetime.now(timezone.utc))


def file_publisher(config):
    """Publish the new data of RRD, as configured in the fs_config section, with the other sections of the config."""
    return file_publisher_from_generator(file_generator(**config["fs_config"]), config)
