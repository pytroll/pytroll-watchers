"""Watcher for Copernicus RRD data."""
from requests.exceptions import JSONDecodeError

from pytroll_watchers.dataspace_watcher import get_oauth

BASE_URL = "https://gateway-rrd.rapidresponse.copernicus.eu/api"


class RRDError(Exception):
    """An error reported by RRD."""


class RRDRequests:
    """RRD requests."""
    def __init__(self, auth):
        """Initialise the request."""
        self._oauth =  get_oauth(**auth)

    def _post(self, endpoint, payload=None):
        """Post the payload to the endpoint, and raise the error RRD reports if any."""
        result = self._oauth.post(BASE_URL + endpoint, payload)
        if _reports_an_error(result):
            raise RRDError(result["message"])
        return result

    def get_profile(self):
        """Get the profile."""
        return self._oauth.get(BASE_URL + "/dred/mw/getprofile")

    def search(self, payload):
        """Search the catalogue with the given payload."""
        try:
            return self._post("/sor/mw/search", payload)
        except JSONDecodeError as err:
            raise RRDError from err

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
        return self._oauth.get(BASE_URL + "/dred/mw/order/" + str(order_id))

    def get_download(self, scene_id):
        """Get the download link."""
        return self._oauth.get(BASE_URL + f"/dred/mw/getdownload?sceneId={scene_id}&index=0")

def _reports_an_error(result):
    """Tell if RRD reports an error.

    RRD flags errors with "true" or True, and also flags finding nothing as an error, but without message.
    """
    return result["error"] in ("true", True) and bool(result["message"])


def generate_download_links(filter_dict: dict, auth, storage_options):
    """Generate download links for a given filter_string."""
    requester = RRDRequests(auth)
    search_res = requester.search(filter_dict)
    cart_payload = {"order_type": "archive",
                    "request": filter_dict,
                    "collections": [{"collection_id": "1",
                                     "items": search_res["features"]}]}
    requester.empty_cart()
    cart_res = requester.add_to_cart(cart_payload)
    if str(cart_res.get("error")).lower() == "true":
        raise ValueError("Cannot add to cart")
    # cart_content = requester.get_cart()

    checkout_payload = {"order_description": "pytroll_watchers v1",
                        "activation_number": "0000",}
    checkout_res = requester.checkout(checkout_payload)
    order_id = checkout_res["order"]["order_id"]
    _ = requester.get_order(order_id)
    # order_res = requester.get_order(order_id)
    # pprint(res)
    #
    # file1, file2 = create_tarfile(tmp_path)
    #
    #
    # assert requester._oauth.has_valid_token()
    #
    # for prod in (res["order"]["products"]):
    #     for scene in prod["scenes"]:
    #         scene_id = scene["scene_id"]
    #         res = requester.get_download(scene_id)
    #         # pprint(res)
    #         link = res["download"]
    #         from urllib.parse import parse_qs, urlparse, urlunparse
    #
    #         from upath import UPath
    #
    #         from pytroll_watchers.publisher import unpack_archive
    #         parts = urlparse(link)
    #         params = parse_qs(parts.query)
    #         link = urlunparse((parts[0], parts[1], parts[2], "", "", ""))
    #
    #         path = UPath(link, params=params)
    #         paths = list(unpack_archive(path, "tar"))
    #         assert paths[0].path == file1
    #         assert paths[1].path == file2
    #         assert paths[0].storage_options["target_options"]["params"] == dict(algorithm=["md5"], expires=["60"])
    #         assert paths[1].storage_options["target_options"]["params"] == dict(algorithm=["md5"], expires=["60"])
    #
    # pass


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
    if _nothing_in(found):
        return None
    requester.empty_cart()
    requester.add_to_cart({"order_type": "archive", "request": request, "collections": found})
    checkout = requester.checkout({"activation_number": order_config["activation_number"],
                                   "order_description": order_config["description"]})
    return checkout["order"]["order_id"]


def _nothing_in(found):
    """Tell if no item was found in any collection."""
    return not any(collection["items"] for collection in found)
