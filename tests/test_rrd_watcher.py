"""Tests for the rrd watcher."""
import json
import logging
import os
from contextlib import suppress
from datetime import datetime, timedelta, timezone

import pytest
import responses
from freezegun import freeze_time
from posttroll.message import Message
from posttroll.testing import patched_publisher
from requests import exceptions as requests_errors

from pytroll_watchers.dataspace_watcher import get_oauth, token_url
from pytroll_watchers.main_interface import get_publisher_for_backend
from pytroll_watchers.rrd_watcher import (
    BASE_URL,
    RRDError,
    RRDPoller,
    RRDRequests,
    acquisition_metadata,
    archived_between,
    available_scenes,
    create_search_dict,
    download_links,
    file_generator,
    file_publisher,
    group_by_acquisition,
    is_completed,
    place_order,
    search_collections,
    to_rrd_time,
)

FOUND_IN_COLLECTION_1 = [{"collection_id": 1, "items": [{"id": "scene_1"}]}]
ARCHIVE_URL = ("https://rrd-ra-general-prod.obs.eu-nl.otc.t-systems.com/"
               "07ca78a3-bb9b-4e58-86e9-c8cb4d005705/SO_000192557_0001_1.tar.gz")
SIGNATURE_QUERY = ("X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20261202T124300Z&X-Amz-SignedHeaders=host"
                   "&X-Amz-Credential=DUMMYKEY%2F20261202%2Feu-central-1%2Fs3%2Faws4_request"
                   "&X-Amz-Expires=60&X-Amz-Signature=0123456789abcdef")
AUTH = dict(username="user", password="pass")  # noqa: S106
SEARCH_FILTER = {"polygon": [[9.0, 60.0], [16.0, 60.0], [16.0, 63.0], [9.0, 60.0]],
                 "metadata": {"metadata_source": ["ROLLING_ARCHIVE"]}}
WINDOW_START = datetime(2026, 11, 30, 8, tzinfo=timezone.utc)
WINDOW_END = datetime(2026, 11, 30, 9, tzinfo=timezone.utc)
SIXTY_HOURS_AFTER_THE_RECORDED_ORDER = datetime(2026, 12, 5, 0, 39, 49, tzinfo=timezone.utc)
RECORDED_ITEM_ID = "07ca78a3-bb9b-4e58-86e9-c8cb4d005705"
ORDERS_URL = BASE_URL + "/dred/mw/orders?type=archive&sort_by=order_date&sort_order=DESC&limit=20"
ORDER_CONFIG = {"activation_number": "1337", "description": "pytroll"}
SEARCH_REQUEST = {"datetime": "2026-11-30T04:00:00.000Z/2026-11-30T05:00:00.000Z"}
NOTHING_FOUND = {"type": "FeatureCollection", "features": [], "numberReturned": 0, "message": "", "error": "true"}
ACCESS_ERROR_MESSAGE = "ARCHIVE ACCESS ERROR : \n User has no access rights for Archive on sensorType SAR \n"


def create_search_payload(start_time, end_time) -> dict:
    """Create a search payload."""
    search_payload = {
            "datetime": f"{to_rrd_time(start_time)}/{to_rrd_time(end_time)}",
            "collections": [
                1
            ],
            "filter": {
                "op": "and",
                "args": [
                    {
                        "op": "in",
                        "args": [
                            {
                                "property": "resolution_class"
                                },
                            ["HR1", "HR2", "MR1"]
                            ]
                        },
                    {
                        "op": "in",
                        "args": [
                            {
                                "property": "metadata_source"
                                },
                            [
                            "ROLLING_ARCHIVE",
                                ]
                            ]
                        },
                    {
                        "op": "in",
                        "args": [
                            {
                                "property": "sar:instrument_mode"
                                },
                            ["SAR_ST_S", "SAR_HS_S_300", "SAR_HS_D_150", "SAR_SM_S", "SAR_SM_D", "SAR_SC_S", "SAR_WS_S",
      "Spotlight-2", "Spotlight-2B", "Spotlight-2C", "Spotlight-2 OQS", "StripMap", "Quadpol", "PingPong",
      "ScanSAR Wide", "ScanSAR Huge", "ScanSAR-1", "ScanSAR-2",
      "Wide Ultrafine", "Wide Multi-Look Fine", "Wide", "Ultrafine", "Multi-Look Fine",
      "SPOTLIGHT_EXTENDED_DWELL", "SPOTLIGHT", "STRIPMAP", "SCAN"]
                            ]
                        },
                    {
                        "op": "in",
                        "args": [
                            {
                                "property": "sar:polarizations"
                                },
                            ["HV", "HH", "VV", "VH", "HH_VV", "HH_HV", "VV_VH"]
                            ]
                        }
                    ]
                },
            "intersects": {"type": "Polygon", "coordinates": [[[9.08, 60.00],
                                                              [16.25, 59.77],
                                                              [17.50, 63.06],
                                                              [21.83, 66.02],
                                                              [26.41, 65.75],
                                                              [22.22, 60.78],
                                                              [28.90, 60.82],
                                                              [30.54, 60.01],
                                                              [20.20, 53.57],
                                                              [9.06, 53.50],
                                                              [9.08, 60.00]]]}
            # "intersects": {"type":"Polygon",
            # "coordinates":[[[19.676514,61.627286],[19.676514,66.947274],
            # [34.068604,66.947274],[34.068604,61.627286],[19.676514,61.627286]]]}
            }
    return search_payload


def test_create_search_dict():
    """Test the search dict creation."""
    start_time = datetime(2025, 4, 25, 5, 0, 0, tzinfo=timezone.utc)
    end_time = datetime(2025, 4, 25, 5, 59, 0, tzinfo=timezone.utc)
    polygon = [[9.08, 60.00],
               [16.25, 59.77],
               [17.50, 63.06],
               [21.83, 66.02],
               [26.41, 65.75],
               [22.22, 60.78],
               [28.90, 60.82],
               [30.54, 60.01],
               [20.20, 53.57],
               [9.06, 53.50],
               [9.08, 60.00]]

    mda = {"resolution_class": ["HR1", "HR2", "MR1"],
           "metadata_source": ["ROLLING_ARCHIVE"],
           "sar:instrument_mode": ["SAR_ST_S", "SAR_HS_S_300", "SAR_HS_D_150", "SAR_SM_S", "SAR_SM_D", "SAR_SC_S",
                                   "SAR_WS_S", "Spotlight-2", "Spotlight-2B", "Spotlight-2C", "Spotlight-2 OQS",
                                   "StripMap", "Quadpol", "PingPong", "ScanSAR Wide", "ScanSAR Huge", "ScanSAR-1",
                                   "ScanSAR-2", "Wide Ultrafine", "Wide Multi-Look Fine", "Wide", "Ultrafine",
                                   "Multi-Look Fine", "SPOTLIGHT_EXTENDED_DWELL", "SPOTLIGHT", "STRIPMAP", "SCAN"],
           "sar:polarizations": ["HV", "HH", "VV", "VH", "HH_VV", "HH_HV", "VV_VH"]
          }
    collections = [1]
    res = create_search_dict(start_time, end_time, collections, polygon, mda)
    assert res == create_search_payload(start_time, end_time)





def _forget_cached_tokens():
    """Make every test fetch its own token."""
    get_oauth.cache_clear()


def test_search_raises_when_rrd_reports_an_error():
    """Test that an error reported by RRD is raised."""
    with pytest.raises(RRDError, match="User has no access rights for Archive on sensorType SAR"):
        _search_answered_with(json=dict(NOTHING_FOUND, message=ACCESS_ERROR_MESSAGE))


def test_search_finding_nothing_is_not_an_error():
    """Test that an empty search result, which RRD reports as an error without message, is not raised."""
    assert _search_answered_with(json=NOTHING_FOUND)["features"] == []


def test_search_raises_when_rrd_refuses_the_request():
    """Test that an http error is raised."""
    with pytest.raises(RRDError):
        _search_answered_with(json={"status": 401, "error": True, "title": "Unauthorized",
                                    "message": "Cannot find Customer with SSO id OK: Token coming from internal call"},
                              status=401)


def test_search_raises_when_the_gateway_refuses_the_request():
    """Test that a refusal with an empty body, as the gateway does for an invalid search, is raised."""
    with pytest.raises(RRDError):
        _search_answered_with(body="", status=401, content_type="text/plain")


def test_search_raises_when_rrd_cannot_be_reached():
    """Test that a network failure, like a connection timing out, is raised as an error of RRD."""
    with pytest.raises(RRDError):
        _search_answered_with(body=requests_errors.ConnectTimeout("Connection to the gateway timed out"))


@responses.activate
def test_search_gives_up_on_rrd_after_a_while():
    """Test that the search is sent with a timeout, so that a connection that stopped answering is given up on."""
    _stub_rrd_search({"json": NOTHING_FOUND})
    _requester().search({})
    assert _the_last_request_has_a_timeout()


def test_search_collections_searches_each_collection_separately():
    """Test that each collection is searched on its own, so that the items found keep their collection id."""
    found = _search_collections_answered_with([1, 13], _found({"id": "scene_1"}), _found({"id": "scene_13"}))
    assert found == [{"collection_id": 1, "items": [{"id": "scene_1"}]},
                     {"collection_id": 13, "items": [{"id": "scene_13"}]}]


@responses.activate
def test_place_order_returns_the_id_of_the_order():
    """Test that placing an order returns the id of the order created at checkout."""
    _stub_ordering()
    assert _place_order() == "2999"


@responses.activate
def test_place_order_checks_out_with_the_configured_activation_number_and_description():
    """Test that the checkout uses the configured activation number and description."""
    ordering = _stub_ordering()
    _place_order()
    assert _sent_json(ordering["checkout"]) == {"activation_number": "1337", "order_description": "pytroll"}


@responses.activate
def test_place_order_adds_the_items_found_to_the_cart_with_the_search_request():
    """Test that the items found are added to the cart, by collection, with the search that found them."""
    ordering = _stub_ordering()
    _place_order()
    assert _sent_json(ordering["add_to_cart"]) == {"order_type": "archive",
                                                   "request": SEARCH_REQUEST,
                                                   "collections": FOUND_IN_COLLECTION_1}


@responses.activate
def test_place_order_leaves_out_the_collections_where_nothing_was_found():
    """Test that only the collections with items are added to the cart."""
    ordering = _stub_ordering()
    found = FOUND_IN_COLLECTION_1 + [{"collection_id": 13, "items": []}]
    place_order(_requester(), SEARCH_REQUEST, found, ORDER_CONFIG)
    assert _sent_json(ordering["add_to_cart"])["collections"] == FOUND_IN_COLLECTION_1


@responses.activate
def test_place_order_does_not_empty_the_cart():
    """Test that the cart is not emptied, as the items in it may have been added by another watcher."""
    ordering = _stub_ordering()
    _place_order()
    assert not ordering["empty_cart"].calls


def test_place_order_raises_when_the_items_cannot_be_added_to_the_cart():
    """Test that an error adding to the cart is raised."""
    with pytest.raises(RRDError, match="Too many items in the cart"):
        _place_order_with_rrd_failing_at("/dred/mw/addtocart", "Too many items in the cart")


def test_place_order_raises_when_the_cart_cannot_be_checked_out():
    """Test that an error at checkout is raised."""
    with pytest.raises(RRDError, match="Invalid activation number"):
        _place_order_with_rrd_failing_at("/dred/mw/checkout", "Invalid activation number")


@responses.activate
def test_place_order_does_not_order_when_nothing_was_found():
    """Test that no order is placed, and no request sent, when nothing was found."""
    nothing_found = [{"collection_id": 1, "items": []}, {"collection_id": 13, "items": []}]
    assert place_order(_requester(), SEARCH_REQUEST, nothing_found, ORDER_CONFIG) is None


def test_available_scenes_are_the_scenes_ready_for_download():
    """Test that the available scenes of an order are the ones ready for download."""
    assert [scene["scene_id"] for scene in available_scenes(_recorded_order())] == [30437]


def test_available_scenes_leaves_out_the_scenes_still_being_processed():
    """Test that scenes still being processed are not available."""
    assert available_scenes(_recorded_order_with_scene_status("processing")) == []


def test_an_order_with_all_scenes_in_a_final_status_is_completed():
    """Test that an order is completed when RRD says so."""
    assert is_completed(_recorded_order())


def test_an_order_still_processing_is_not_completed():
    """Test that an order still processing is not completed."""
    assert not is_completed(dict(_recorded_order(), order_status="Processing"))


def test_get_order_gives_the_order():
    """Test that getting an order gives the order of RRD's answer."""
    assert _get_order_answered_with(_recorded_order_answer()) == _recorded_order()


def test_get_order_raises_when_rrd_reports_an_error():
    """Test that an error getting an order is raised."""
    with pytest.raises(RRDError, match="Order not found"):
        _get_order_answered_with({"error": True, "message": "Order not found"})


@responses.activate
def test_list_orders_gives_the_recent_orders():
    """Test that listing the orders gives the recent orders of the user."""
    _stub_token()
    responses.get(ORDERS_URL + "&page=1",
                  json={"error": False, "total_items": 1, "total_pages": 1, "items": [_recorded_order()]})
    assert _requester().list_orders(since=datetime(2026, 12, 1, tzinfo=timezone.utc)) == [_recorded_order()]


@responses.activate
def test_list_orders_raises_when_rrd_cannot_be_reached():
    """Test that a network failure when listing the orders is raised as an error of RRD."""
    _stub_token()
    responses.get(ORDERS_URL + "&page=1", body=requests_errors.ConnectionError("Connection reset by peer"))
    with pytest.raises(RRDError):
        _requester().list_orders(since=datetime(2026, 12, 1, tzinfo=timezone.utc))


@responses.activate
def test_list_orders_gives_up_on_rrd_after_a_while():
    """Test that the orders are listed with a timeout, so that a connection that stopped answering is given up on."""
    _stub_token()
    _stub_recent_orders()
    _requester().list_orders(since=datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert _the_last_request_has_a_timeout()


@responses.activate
def test_list_orders_reads_the_next_pages():
    """Test that listing the orders reads all the pages."""
    _stub_token()
    older_order = dict(_recorded_order(), order_id="9863", order_date="2026-12-01T12:00:00.000Z")
    responses.get(ORDERS_URL + "&page=1",
                  json={"error": False, "total_items": 21, "total_pages": 2, "items": [_recorded_order()]})
    responses.get(ORDERS_URL + "&page=2",
                  json={"error": False, "total_items": 21, "total_pages": 2, "items": [older_order]})
    orders = _requester().list_orders(since=datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert [order["order_id"] for order in orders] == ["9864", "9863"]


@responses.activate
def test_list_orders_stops_at_the_orders_placed_before_the_given_time():
    """Test that listing the orders stops at the first order older than asked, not to read the whole history."""
    _stub_token()
    old_order = dict(_recorded_order(), order_id="9001", order_date="2026-11-01T12:00:00.000Z")
    responses.get(ORDERS_URL + "&page=1",
                  json={"error": False, "total_items": 40, "total_pages": 2, "items": [_recorded_order(), old_order]})
    orders = _requester().list_orders(since=datetime(2026, 12, 1, tzinfo=timezone.utc))
    assert [order["order_id"] for order in orders] == ["9864"]


@responses.activate
def _get_order_answered_with(answer):
    """Get order 9864, with RRD giving the answer."""
    _stub_token()
    responses.get(BASE_URL + "/dred/mw/order/9864", json=answer)
    return _requester().get_order("9864")


def test_download_links_give_the_files_of_the_scene():
    """Test that the download links of a scene point to its files."""
    links = _download_links_answered_with(_link_to(ARCHIVE_URL + "?" + SIGNATURE_QUERY))
    assert [str(link) for link in links] == [ARCHIVE_URL]


def test_download_links_carry_the_signature_as_request_parameters():
    """Test that the signature of the download links is kept as request parameters."""
    link = _download_links_answered_with(_link_to(ARCHIVE_URL + "?" + SIGNATURE_QUERY))[0]
    assert link.storage_options["params"] == {
        "X-Amz-Algorithm": "AWS4-HMAC-SHA256", "X-Amz-Date": "20261202T124300Z", "X-Amz-SignedHeaders": "host",
        "X-Amz-Credential": "DUMMYKEY/20261202/eu-central-1/s3/aws4_request", "X-Amz-Expires": "60",
        "X-Amz-Signature": "0123456789abcdef"}


def test_download_links_keep_the_plus_signs_of_the_signature():
    """Test that plus signs in the signature are not mistaken for spaces."""
    link = _download_links_answered_with(_link_to(ARCHIVE_URL + "?X-Amz-Signature=0123+abcd"))[0]
    assert link.storage_options["params"]["X-Amz-Signature"] == "0123+abcd"


def test_download_links_give_one_link_per_file_of_the_scene():
    """Test that each file of the scene gets its download link."""
    links = _download_links_answered_with(_link_to(f"{ARCHIVE_URL}.0?{SIGNATURE_QUERY}"),
                                          _link_to(f"{ARCHIVE_URL}.1?{SIGNATURE_QUERY}"))
    assert [str(link) for link in links] == [ARCHIVE_URL + ".0", ARCHIVE_URL + ".1"]


def test_download_links_raise_when_rrd_reports_an_error():
    """Test that an error getting a download link is raised."""
    with pytest.raises(RRDError, match="Item not downloadable"):
        _download_links_answered_with({"error": True, "message": "Item not downloadable"})


@responses.activate
def _download_links_answered_with(*answers):
    """Get the download links of the recorded scene, delivered as one file per answer given by RRD."""
    _stub_token()
    for index, answer in enumerate(answers):
        responses.get(BASE_URL + f"/dred/mw/getdownload?sceneId=30437&index={index}", json=answer)
    scene = _recorded_scene()
    scene["ccme_order"]["stac_ingestion_list"] = [{"stac_item_id": scene["item"]["id"]}] * len(answers)
    return download_links(_requester(), scene)


def _link_to(signed_url):
    """Build the answer of RRD giving the signed url to download a file."""
    return {"error": False, "download": signed_url}


def test_scenes_of_the_same_acquisition_are_grouped():
    """Test that the scenes of the polarizations of one acquisition are grouped, to be published together."""
    hh_scene = _recorded_scene()
    properties = hh_scene["item"]["properties"]
    hv_scene = _scene_acquired(hh_scene, properties["platform"], properties["datetime"])
    assert group_by_acquisition([hh_scene, hv_scene]) == [[hh_scene, hv_scene]]


def test_scenes_of_acquisitions_at_different_times_are_not_grouped():
    """Test that scenes acquired at different times are kept apart."""
    scene = _recorded_scene()
    later_scene = _scene_acquired(scene, scene["item"]["properties"]["platform"], "2026-11-30T05:49:12.117Z")
    assert group_by_acquisition([scene, later_scene]) == [[scene], [later_scene]]


def test_scenes_of_different_platforms_are_not_grouped():
    """Test that scenes acquired at the same time by different platforms are kept apart."""
    scene = _recorded_scene()
    other_platform_scene = _scene_acquired(scene, "TDX-1", scene["item"]["properties"]["datetime"])
    assert group_by_acquisition([scene, other_platform_scene]) == [[scene], [other_platform_scene]]


def test_acquisition_metadata_has_the_platform_name():
    """Test that the metadata of an acquisition has the platform name."""
    assert _recorded_acquisition_metadata()["platform_name"] == "TSX-1"


def test_acquisition_metadata_has_the_sensor():
    """Test that the metadata of an acquisition has the sensor."""
    assert _recorded_acquisition_metadata()["sensor"] == "sar"


def test_acquisition_metadata_has_the_start_time():
    """Test that the metadata of an acquisition has the start time."""
    start_time = _recorded_acquisition_metadata()["start_time"]
    assert start_time == datetime(2026, 11, 30, 4, 48, 57, 617000, tzinfo=timezone.utc)


def test_acquisition_metadata_has_the_end_time():
    """Test that the metadata of an acquisition has the end time."""
    end_time = _recorded_acquisition_metadata()["end_time"]
    assert end_time == datetime(2026, 11, 30, 4, 49, 26, 615000, tzinfo=timezone.utc)


def test_acquisition_metadata_has_the_polarizations_of_all_the_scenes():
    """Test that the metadata of an acquisition has the polarizations of all its scenes."""
    hh_scene = _recorded_scene()
    hv_scene = _scene_with(hh_scene, **{"sar:polarizations": ["HV"]})
    assert acquisition_metadata([hh_scene, hv_scene])["polarizations"] == ["HH", "HV"]


def test_acquisition_metadata_has_the_instrument_mode():
    """Test that the metadata of an acquisition has the instrument mode."""
    assert _recorded_acquisition_metadata()["instrument_mode"] == "SAR_WS_S"


def test_acquisition_metadata_has_the_boundary():
    """Test that the metadata of an acquisition has its footprint as boundary."""
    assert _recorded_acquisition_metadata()["boundary"] == _recorded_scene()["item"]["geometry"]


def test_acquisition_metadata_has_the_collection_id():
    """Test that the metadata of an acquisition has the id of its RRD collection."""
    assert _recorded_acquisition_metadata()["collection_id"] == 1


def test_items_archived_in_the_time_window_are_kept():
    """Test that the items archived in the time window are kept."""
    found = [{"collection_id": 1, "items": [_archived_at("2026-11-30T08:19:46.576Z")]}]
    assert archived_between(found, WINDOW_START, WINDOW_END) == found


def test_items_archived_before_the_time_window_are_left_out():
    """Test that the items archived before the time window, ie already handled, are left out."""
    new_item = _archived_at("2026-11-30T08:19:46.576Z")
    found = [{"collection_id": 1, "items": [_archived_at("2026-11-30T07:59:59.999Z"), new_item]}]
    assert archived_between(found, WINDOW_START, WINDOW_END) == [{"collection_id": 1, "items": [new_item]}]


def test_items_archived_after_the_time_window_are_left_out():
    """Test that the items archived after the time window wait for the next one, eg for their other polarizations."""
    item = _archived_at("2026-11-30T08:19:46.576Z")
    found = [{"collection_id": 1, "items": [item, _archived_at("2026-11-30T09:00:00.001Z")]}]
    assert archived_between(found, WINDOW_START, WINDOW_END) == [{"collection_id": 1, "items": [item]}]


@responses.activate
def test_polling_without_new_data_publishes_nothing():
    """Test that nothing is published when nothing new was archived."""
    _stub_rrd_search({"json": NOTHING_FOUND})
    poller = _poller()
    assert list(poller.poll(WINDOW_END)) == []


@responses.activate
def test_polling_orders_and_publishes_the_new_data():
    """Test that newly archived data is ordered, and published with its metadata when available."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    poller = _poller()
    published = [([str(path) for path in paths], metadata) for paths, metadata in poller.poll(WINDOW_END)]
    assert published == [([ARCHIVE_URL], _recorded_acquisition_metadata())]


@responses.activate
def test_polling_does_not_order_the_data_already_ordered():
    """Test that data already in an order of the account, eg placed by another watcher, is not ordered again."""
    ordering = _stub_rrd_with_the_recorded_scene_newly_archived()
    _stub_recent_orders(_recorded_order())
    list(_poller().poll(WINDOW_END))
    assert not ordering["add_to_cart"].calls


@responses.activate
def test_polling_publishes_the_data_ordered_by_another_watcher():
    """Test that data found in an order of the account, eg placed by another watcher, is published."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    _stub_recent_orders(_recorded_order())
    published = list(_poller().poll(WINDOW_END))
    assert [metadata for _, metadata in published] == [_recorded_acquisition_metadata()]


@responses.activate
def test_polling_publishes_only_the_ordered_data_it_looks_for():
    """Test that the data of the account's orders not matching the search, eg ordered manually, is not published."""
    _stub_rrd_search({"json": NOTHING_FOUND})
    _stub_recent_orders(_recorded_order())
    assert list(_poller().poll(WINDOW_END)) == []


@responses.activate
def test_polling_publishes_the_data_ordered_twice_once():
    """Test that data in two orders, eg after two watchers ordered it at the same time, is published once."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    same_item_in_another_order = dict(_recorded_scene(), scene_id=40000)
    responses.get(BASE_URL + "/dred/mw/getdownload?sceneId=40000&index=0",
                  json=_link_to(ARCHIVE_URL + "?" + SIGNATURE_QUERY))
    _stub_recent_orders(_order_of(same_item_in_another_order, status="Completed"), _recorded_order())
    published = list(_poller().poll(WINDOW_END))
    assert [metadata for _, metadata in published] == [_recorded_acquisition_metadata()]


@responses.activate
def test_polling_orders_the_data_a_previous_search_missed():
    """Test that data missed by a search, as RRD sometimes briefly finds nothing, is ordered at a later poll."""
    _stub_rrd_search({"json": NOTHING_FOUND}, {"json": _found(_recorded_item_found())})
    ordering = _stub_ordering()
    poller = _poller()
    list(poller.poll(WINDOW_END))
    list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert ordering["add_to_cart"].calls


@responses.activate
def test_polling_does_not_publish_the_data_archived_before_the_watcher_looks_for_it():
    """Test that ordered data archived before `start_from`, eg already published before a restart, is not published."""
    _stub_rrd_search({"json": _found(dict(_archived_at("2026-11-30T07:59:59.999Z"), id=RECORDED_ITEM_ID))})
    _stub_next_orders_lists([_recorded_order()])
    assert list(_poller().poll(WINDOW_END)) == []


@responses.activate
def test_polling_publishes_an_archive_shared_by_the_polarizations_once():
    """Test that an archive of several polarizations, listed by RRD as one item per polarization, is fetched once."""
    hh_scene = _recorded_scene()
    hv_scene = _scene_with(hh_scene, **{"sar:polarizations": ["HV"]})
    hv_item_found = dict(_archived_at("2026-11-30T08:19:46.576Z"), id=hv_scene["item"]["id"])
    _stub_rrd_search({"json": _found(_recorded_item_found(), hv_item_found)})
    _stub_ordering()
    _stub_next_orders_lists([_order_of(hh_scene, hv_scene, status="Completed")])
    for scene_id, signature in ((30437, "hh_signature"), (30438, "hv_signature")):
        responses.get(BASE_URL + f"/dred/mw/getdownload?sceneId={scene_id}&index=0",
                      json=_link_to(f"{ARCHIVE_URL}?X-Amz-Signature={signature}"))
    [(paths, _)] = list(_poller().poll(WINDOW_END))
    assert [str(path) for path in paths] == [ARCHIVE_URL]


@responses.activate
def test_polling_again_does_not_order_the_same_data_twice():
    """Test that the data ordered at a poll is not ordered again at the next one."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    poller = _poller()
    list(poller.poll(WINDOW_END))
    assert list(poller.poll(WINDOW_END + timedelta(minutes=5))) == []


@responses.activate
def test_polling_publishes_the_data_of_an_order_when_it_becomes_available():
    """Test that an order still being processed is checked again at the next poll."""
    _stub_rrd_with_the_recorded_scene_available_at_the_second_check()
    poller = _poller()
    list(poller.poll(WINDOW_END))
    published = list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert [metadata for _, metadata in published] == [_recorded_acquisition_metadata()]


@responses.activate
def test_polling_publishes_the_ordered_data_even_when_new_data_cannot_be_ordered():
    """Test that a failure to order new data does not hold back the data already ordered."""
    _stub_rrd_with_the_recorded_scene_available_at_the_second_check()
    poller = _poller()
    list(poller.poll(WINDOW_END))
    new_item = dict(_archived_at("2026-11-30T08:30:00.000Z"), id="new-item")
    responses.upsert(responses.POST, BASE_URL + "/sor/mw/search", json=_found(_recorded_item_found(), new_item))
    responses.upsert(responses.POST, BASE_URL + "/dred/mw/addtocart", json={"error": True, "message": "Cart error"})
    published = list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert [metadata for _, metadata in published] == [_recorded_acquisition_metadata()]


@responses.activate
def test_polling_logs_the_errors_reported_by_rrd(caplog):
    """Test that an error reported by RRD while polling is logged instead of stopping the watcher."""
    _stub_rrd_search({"json": dict(NOTHING_FOUND, message="ROLLING ARCHIVE ERROR : Service timeout or unreachable")})
    list(_poller().poll(WINDOW_END))
    assert "Service timeout or unreachable" in caplog.text


@responses.activate
def test_polling_logs_the_network_failures(caplog):
    """Test that a network failure while polling is logged with its cause, instead of stopping the watcher."""
    _stub_rrd_search({"body": requests_errors.ConnectTimeout("Connection to the gateway timed out")})
    list(_poller().poll(WINDOW_END))
    assert "Connection to the gateway timed out" in caplog.text


@responses.activate
def test_polling_publishes_at_the_next_poll_when_the_orders_cannot_be_listed():
    """Test that an error listing the orders is logged, and the orders listed again at the next poll."""
    _stub_rrd_search({"json": _found(_recorded_item_found())})
    _stub_ordering()
    responses.get(ORDERS_URL + "&page=1", json={"error": True, "message": "Unreachable"})
    _stub_next_orders_lists([_recorded_order()])
    _stub_download_link_of_the_recorded_scene()
    poller = _poller()
    list(poller.poll(WINDOW_END))
    published = list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert [metadata for _, metadata in published] == [_recorded_acquisition_metadata()]


@responses.activate
def test_polling_publishes_each_scene_of_an_order_once():
    """Test that the scenes of an order becoming available one after the other are published once each."""
    first_scene = _recorded_scene()
    second_scene = _scene_acquired(first_scene, "TSX-1", "2026-11-30T04:59:12.117Z")
    second_item_found = dict(_archived_at("2026-11-30T08:20:00.000Z"), id=second_scene["item"]["id"])
    _stub_rrd_search({"json": _found(_recorded_item_found(), second_item_found)})
    _stub_ordering()
    partly_available = _order_of(first_scene, _with_status(second_scene, "processing"), status="Processing")
    _stub_next_orders_lists([partly_available], [_order_of(first_scene, second_scene, status="Completed")])
    _stub_download_links_of_scenes(30437, 30438)
    poller = _poller()
    list(poller.poll(WINDOW_END))
    published = list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert [metadata for _, metadata in published] == [acquisition_metadata([second_scene])]


@responses.activate
def test_polling_publishes_a_scene_later_when_its_links_cannot_be_got():
    """Test that an error getting the download links is logged, and the scene published at the next poll."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    responses.upsert(responses.GET, BASE_URL + "/dred/mw/getdownload?sceneId=30437&index=0",
                     json={"error": True, "message": "Unreachable"})
    _stub_download_link_of_the_recorded_scene()
    poller = _poller()
    list(poller.poll(WINDOW_END))
    published = list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert [metadata for _, metadata in published] == [_recorded_acquisition_metadata()]


@responses.activate
def test_polling_logs_the_archiving_window_it_looks_at(caplog):
    """Test that each poll tells which archiving times it looks for new data in."""
    _stub_rrd_search({"json": NOTHING_FOUND})
    with caplog.at_level(logging.INFO):
        list(_poller().poll(WINDOW_END))
    assert "Looking for data archived between 2026-11-30 08:00:00+00:00 and 2026-11-30 08:55:00+00:00" in caplog.text


@responses.activate
def test_polling_logs_the_orders_it_places(caplog):
    """Test that each order placed is logged with the number of items ordered."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    with caplog.at_level(logging.INFO):
        list(_poller().poll(WINDOW_END))
    assert "Ordered 1 new item(s) as order 2999" in caplog.text


@responses.activate
def test_polling_logs_the_acquisitions_it_publishes(caplog):
    """Test that each acquisition published is logged."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    with caplog.at_level(logging.INFO):
        list(_poller().poll(WINDOW_END))
    assert "Publishing the TSX-1 acquisition of 2026-11-30 04:48:57.617000+00:00" in caplog.text


@responses.activate
def test_polling_publishes_again_an_acquisition_that_could_not_be_published():
    """Test that an acquisition that could not be published, eg as its links expired, is published at the next poll."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    poller = _poller()
    first_poll = poller.poll(WINDOW_END)
    next(first_poll)
    with suppress(StopIteration):
        first_poll.throw(OSError("403, message='Forbidden'"))
    published = list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert [metadata for _, metadata in published] == [_recorded_acquisition_metadata()]


@responses.activate
def test_polling_warns_about_the_scenes_that_failed(caplog):
    """Test that the scenes of a completed order that did not become available are reported."""
    _stub_rrd_search({"json": _found(_recorded_item_found())})
    _stub_ordering()
    _stub_next_orders_lists([_recorded_order_with_scene_status("processing_failed")])
    list(_poller().poll(WINDOW_END))
    assert "07ca78a3-bb9b-4e58-86e9-c8cb4d005705 failed: processing_failed" in caplog.text


@responses.activate
def test_polling_warns_about_a_failed_scene_once(caplog):
    """Test that a failed scene is reported once, although its order stays among the recent ones."""
    _stub_rrd_search({"json": _found(_recorded_item_found())})
    _stub_ordering()
    _stub_next_orders_lists([_recorded_order_with_scene_status("processing_failed")])
    poller = _poller()
    list(poller.poll(WINDOW_END))
    list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert caplog.text.count("failed: processing_failed") == 1


@responses.activate
def test_polling_saves_the_archiving_time_of_the_acquisitions_it_publishes(tmp_path):
    """Test that the archiving time of a published acquisition is saved, to resume from it after a restart."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    state_file = tmp_path / "last_archived"
    list(_poller(state_file=state_file).poll(WINDOW_END))
    assert state_file.read_text() == "2026-11-30T08:19:46.576000+00:00\n"


@responses.activate
def test_polling_does_not_save_an_archiving_time_earlier_than_the_saved_one(tmp_path):
    """Test that the saved archiving time does not go back, when an acquisition archived earlier is published later."""
    _stub_rrd_with_two_acquisitions_published(later_archived_first=True)
    state_file = tmp_path / "last_archived"
    list(_poller(state_file=state_file).poll(WINDOW_END))
    assert state_file.read_text() == "2026-11-30T08:20:00+00:00\n"


@responses.activate
def test_polling_does_not_save_an_archiving_time_after_an_acquisition_that_could_not_be_published(tmp_path):
    """Test that an acquisition that could not be published holds back the saved archiving time, not to be skipped."""
    _stub_rrd_with_two_acquisitions_published(later_archived_first=False)
    state_file = tmp_path / "last_archived"
    _poll_failing_the_first_publication(_poller(state_file=state_file), WINDOW_END)
    assert not state_file.exists()


@responses.activate
def test_polling_saves_the_archiving_time_again_once_the_held_back_acquisition_is_published(tmp_path):
    """Test that the saved archiving time moves on once an acquisition that could not be published is."""
    _stub_rrd_with_two_acquisitions_published(later_archived_first=False)
    state_file = tmp_path / "last_archived"
    poller = _poller(state_file=state_file)
    _poll_failing_the_first_publication(poller, WINDOW_END)
    list(poller.poll(WINDOW_END + timedelta(minutes=5)))
    assert state_file.read_text() == "2026-11-30T08:20:00+00:00\n"


@responses.activate
def test_polling_does_not_save_an_archiving_time_after_an_acquisition_whose_links_cannot_be_got(tmp_path):
    """Test that an acquisition whose download links cannot be got holds back the saved archiving time."""
    _stub_rrd_with_two_acquisitions_published(later_archived_first=False)
    responses.upsert(responses.GET, BASE_URL + "/dred/mw/getdownload?sceneId=30437&index=0",
                     json={"error": True, "message": "Unreachable"})
    state_file = tmp_path / "last_archived"
    list(_poller(state_file=state_file).poll(WINDOW_END))
    assert not state_file.exists()


def _poll_failing_the_first_publication(poller, now):
    """Poll, failing to publish the first acquisition generated, eg as the disk is full, and publishing the others."""
    poll = poller.poll(now)
    next(poll)
    poll.throw(OSError("No space left on device"))
    list(poll)


def _stub_rrd_with_two_acquisitions_published(later_archived_first):
    """Make RRD find two acquisitions archived at 08:19:46.576 and 08:20, available in an order listing them in turn."""
    earlier_archived = _recorded_scene()
    later_archived = _scene_acquired(earlier_archived, "TSX-1", "2026-11-30T04:59:12.117Z")
    later_item_found = dict(_archived_at("2026-11-30T08:20:00.000Z"), id=later_archived["item"]["id"])
    _stub_rrd_search({"json": _found(_recorded_item_found(), later_item_found)})
    _stub_ordering()
    scenes = [later_archived, earlier_archived] if later_archived_first else [earlier_archived, later_archived]
    _stub_next_orders_lists([_order_of(*scenes, status="Completed")])
    _stub_download_links_of_scenes(30437, 30438)


def _order_of(*scenes, status):
    """Build an order of the scenes, in the given status."""
    order = _recorded_order()
    order["products"][0]["scenes"] = list(scenes)
    return dict(order, order_status=status)


@responses.activate
@freeze_time(SIXTY_HOURS_AFTER_THE_RECORDED_ORDER)
def test_file_generator_publishes_the_data_ordered_as_far_back_as_it_starts_from():
    """Test that the data of an order placed 60 hours ago is published when starting from 96 hours back."""
    _stub_rrd_with_the_recorded_scene_ordered_60_hours_ago()
    generator = file_generator(**dict(FS_CONFIG, start_from=dict(hours=96)))
    assert [metadata for _, metadata in generator] == [_recorded_acquisition_metadata()]


@responses.activate
@freeze_time(SIXTY_HOURS_AFTER_THE_RECORDED_ORDER)
def test_file_generator_does_not_order_again_the_data_ordered_as_far_back_as_it_starts_from():
    """Test that the data of an order placed 60 hours ago is not ordered again when starting from 96 hours back."""
    ordering = _stub_rrd_with_the_recorded_scene_ordered_60_hours_ago()
    list(file_generator(**dict(FS_CONFIG, start_from=dict(hours=96))))
    assert not ordering["add_to_cart"].calls


@responses.activate
@freeze_time(SIXTY_HOURS_AFTER_THE_RECORDED_ORDER)
def test_file_generator_searches_the_data_sensed_as_far_back_as_it_starts_from():
    """Test that the data sensed up to 96 hours ago is searched for when starting from 96 hours back."""
    _stub_rrd_with_the_recorded_scene_ordered_60_hours_ago()
    list(file_generator(**dict(FS_CONFIG, start_from=dict(hours=96))))
    [search] = [call.request for call in responses.calls if call.request.url.endswith("/sor/mw/search")]
    assert json.loads(search.body)["datetime"].startswith("2026-12-01T00:39:49")


@responses.activate
@freeze_time(WINDOW_END)
def test_file_generator_publishes_the_new_data():
    """Test that the file generator polls RRD with the configuration, and publishes the new data."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    generator = file_generator(**FS_CONFIG)
    assert [metadata for _, metadata in generator] == [_recorded_acquisition_metadata()]


@responses.activate
@freeze_time(WINDOW_END)
def test_file_generator_resumes_from_the_archiving_time_saved(tmp_path):
    """Test that the data archived up to the saved time, ie already published, is not published after a restart."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    state_file = tmp_path / "last_archived"
    state_file.write_text("2026-11-30T08:19:46.576000+00:00\n")
    assert list(file_generator(**dict(FS_CONFIG, state_file=state_file))) == []


@responses.activate
@freeze_time(WINDOW_END)
def test_file_generator_starts_from_the_configured_time_before_any_archiving_time_is_saved(tmp_path):
    """Test that the data archived since `start_from` is published when no archiving time is saved yet."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    generator = file_generator(**dict(FS_CONFIG, state_file=tmp_path / "last_archived"))
    assert [metadata for _, metadata in generator] == [_recorded_acquisition_metadata()]


@responses.activate
@freeze_time(SIXTY_HOURS_AFTER_THE_RECORDED_ORDER)
def test_file_generator_publishes_the_data_ordered_as_far_back_as_the_archiving_time_saved(tmp_path):
    """Test that after a downtime longer than 48 hours, the data ordered since the saved time is published."""
    _stub_rrd_with_the_recorded_scene_ordered_60_hours_ago()
    state_file = tmp_path / "last_archived"
    state_file.write_text("2026-11-30T08:00:00+00:00\n")
    generator = file_generator(**dict(FS_CONFIG, state_file=state_file))
    assert [metadata for _, metadata in generator] == [_recorded_acquisition_metadata()]


@responses.activate
@freeze_time(WINDOW_END)
def test_file_generator_saves_the_archiving_time_in_the_home_directory_given_with_a_tilde(tmp_path, monkeypatch):
    """Test that a state file given from the home directory, eg in ~/.local/state as XDG recommends, is found."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    list(file_generator(**dict(FS_CONFIG, state_file="~/last_archived")))
    assert (tmp_path / "last_archived").read_text() == "2026-11-30T08:19:46.576000+00:00\n"


@responses.activate
@freeze_time(WINDOW_END)
def test_file_generator_resumes_from_the_archiving_time_saved_in_the_home_directory(tmp_path, monkeypatch):
    """Test that the time saved in a state file given from the home directory with a tilde is resumed from."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    (tmp_path / "last_archived").write_text("2026-11-30T08:19:46.576000+00:00\n")
    monkeypatch.setenv("HOME", str(tmp_path))
    assert list(file_generator(**dict(FS_CONFIG, state_file="~/last_archived"))) == []


@responses.activate
@freeze_time(WINDOW_END)
def test_file_generator_creates_the_directory_of_the_state_file(tmp_path):
    """Test that the directory of the state file is created when missing, eg ~/.local/state/pytroll-watchers."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    state_file = tmp_path / "state" / "pytroll-watchers" / "last_archived"
    list(file_generator(**dict(FS_CONFIG, state_file=state_file)))
    assert state_file.read_text() == "2026-11-30T08:19:46.576000+00:00\n"


@responses.activate
@freeze_time(WINDOW_END)
def test_file_publisher_publishes_the_new_data():
    """Test that the new data is published as a posttroll message."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    config = dict(fs_config=FS_CONFIG,
                  publisher_config=dict(name="rrd_watcher", nameservers=False, port=1979),
                  message_config=dict(subject="/segment/sar/", atype="file"))
    with patched_publisher() as messages:
        file_publisher(config)
    assert Message.decode(messages[0]).data["platform_name"] == "TSX-1"


@responses.activate
@freeze_time(WINDOW_END)
def test_file_publisher_carries_on_when_data_cannot_be_published(caplog):
    """Test that a failure to publish, eg to unpack the data, is reported without stopping the watcher."""
    _stub_rrd_with_the_recorded_scene_newly_archived()
    config = dict(fs_config=FS_CONFIG,
                  publisher_config=dict(name="rrd_watcher", nameservers=False, port=1979),
                  message_config=dict(subject="/segment/sar/", atype="dataset"),
                  data_config=dict(unpack=dict(format="not_an_archive_format")))
    with patched_publisher():
        file_publisher(config)
    assert "retrying at the next poll" in caplog.text


def test_rrd_is_a_backend_of_the_watchers():
    """Test that the rrd watcher can be used with `backend: rrd`."""
    assert get_publisher_for_backend("rrd") == file_publisher


FS_CONFIG = dict(filter=dict(SEARCH_FILTER, collections=[1]), rrd_auth=AUTH, order=ORDER_CONFIG,
                 polling_interval=dict(seconds=0), start_from=dict(hours=1))


def _stub_rrd_with_the_recorded_scene_newly_archived():
    """Make RRD find the recorded scene archived in the window, order it, and list the order once placed.

    The stubs of the steps of ordering are returned.
    """
    _stub_rrd_search({"json": _found(dict(_archived_at("2026-11-30T08:19:46.576Z"), id=RECORDED_ITEM_ID))})
    ordering = _stub_ordering()
    _stub_next_orders_lists([_recorded_order()])
    _stub_download_link_of_the_recorded_scene()
    return ordering


def _stub_rrd_with_the_recorded_scene_available_at_the_second_check():
    """Make RRD find and order the recorded scene, listing its order as processing the first time it is checked."""
    _stub_rrd_search({"json": _found(_recorded_item_found())})
    _stub_ordering()
    processing_order = dict(_recorded_order_with_scene_status("processing"), order_status="Processing")
    _stub_next_orders_lists([processing_order], [_recorded_order()])
    _stub_download_link_of_the_recorded_scene()


def _stub_next_orders_lists(*orders_lists):
    """Make RRD list the given orders as the recent orders of the user, one list after the other at each request."""
    for orders in orders_lists:
        responses.get(ORDERS_URL + "&page=1",
                      json={"error": False, "total_items": len(orders), "total_pages": 1, "items": list(orders)})


def _stub_rrd_with_the_recorded_scene_ordered_60_hours_ago():
    """Make RRD find the recorded scene, archived before it was ordered 60 hours ago, and return the ordering stubs."""
    _stub_rrd_search({"json": _found(dict(_archived_at("2026-12-02T12:00:00.000Z"), id=RECORDED_ITEM_ID))})
    ordering = _stub_ordering()
    _stub_recent_orders(_recorded_order())
    _stub_download_link_of_the_recorded_scene()
    return ordering


def _stub_download_link_of_the_recorded_scene():
    """Make RRD give the download link of the recorded scene."""
    _stub_download_links_of_scenes(30437)


def _stub_download_links_of_scenes(*scene_ids):
    """Make RRD give a download link for each of the scenes."""
    for scene_id in scene_ids:
        responses.get(BASE_URL + f"/dred/mw/getdownload?sceneId={scene_id}&index=0",
                      json=_link_to(ARCHIVE_URL + "?" + SIGNATURE_QUERY))


def _recorded_item_found():
    """Build the item of the recorded scene, as found by a search."""
    return dict(_archived_at("2026-11-30T08:19:46.576Z"), id=RECORDED_ITEM_ID)


def _poller(**options):
    """Create a poller of collection 1, for data archived after the start of the window, polling every 5 minutes."""
    return RRDPoller(dict(SEARCH_FILTER, collections=[1]), AUTH, ORDER_CONFIG, timedelta(minutes=5), WINDOW_START,
                     **options)


def _archived_at(archiving_date):
    """Build an item archived at the date."""
    return {"id": f"item_archived_at_{archiving_date}", "properties": {"ra:archiving_date": archiving_date}}


def test_acquisition_metadata_starts_at_the_earliest_time_even_when_rrd_swaps_them():
    """Test that the start time is the earliest time, as RRD sometimes gives a start time after the end time."""
    start_time = acquisition_metadata([_scene_with_swapped_times()])["start_time"]
    assert start_time == datetime(2026, 12, 2, 16, 18, 28, 863212, tzinfo=timezone.utc)


def test_acquisition_metadata_ends_at_the_latest_time_even_when_rrd_swaps_them():
    """Test that the end time is the latest time, as RRD sometimes gives a start time after the end time."""
    end_time = acquisition_metadata([_scene_with_swapped_times()])["end_time"]
    assert end_time == datetime(2026, 12, 2, 16, 19, 45, 99451, tzinfo=timezone.utc)


def test_acquisition_metadata_starts_at_the_earliest_time_of_all_the_scenes():
    """Test that the start time covers all the scenes, eg polarizations with slightly different times."""
    earlier_hv_scene = _scene_with(_recorded_scene(), start_datetime="2026-11-30T04:48:50.000Z",
                                   **{"sar:polarizations": ["HV"]})
    start_time = acquisition_metadata([_recorded_scene(), earlier_hv_scene])["start_time"]
    assert start_time == datetime(2026, 11, 30, 4, 48, 50, tzinfo=timezone.utc)


def test_acquisition_metadata_has_the_polarizations_sorted():
    """Test that the polarizations are sorted, whatever the order RRD lists the scenes in."""
    hv_scene = _scene_with(_recorded_scene(), **{"sar:polarizations": ["HV"]})
    assert acquisition_metadata([hv_scene, _recorded_scene()])["polarizations"] == ["HH", "HV"]


def _scene_with_swapped_times():
    """Copy the recorded scene, with the start time after the end time, as RRD sometimes gives them."""
    return _scene_with(_recorded_scene(), start_datetime="2026-12-02T16:19:45.099451Z",
                       end_datetime="2026-12-02T16:18:28.863212Z")


def _recorded_acquisition_metadata():
    """Get the metadata of the acquisition of the recorded scene."""
    return acquisition_metadata([_recorded_scene()])


def _scene_acquired(scene, platform, time):
    """Copy the scene, as acquired by the platform at the time."""
    return _scene_with(scene, platform=platform, datetime=time)


def _scene_with(scene, **properties):
    """Copy the scene as the scene of another item, with the item properties changed."""
    item = dict(scene["item"], id=scene["item"]["id"] + "-other",
                properties=dict(scene["item"]["properties"], **properties))
    return dict(scene, scene_id=scene["scene_id"] + 1, item=item)


def _recorded_scene():
    """Get the scene of the recorded order."""
    return available_scenes(_recorded_order())[0]


def _recorded_order():
    """Load the order recorded after checking out one scene."""
    return _recorded_order_answer()["order"]


def _recorded_order_answer():
    """Load the answer of RRD when getting the order recorded after checking out one scene."""
    with open(os.path.join("tests", "rrd_order.json")) as fd:
        return json.load(fd)


def _recorded_order_with_scene_status(status):
    """Load the recorded order, with its only scene in the given status."""
    return _order_of(_with_status(_recorded_scene(), status), status="Completed")


def _with_status(scene, status):
    """Copy the scene, in the given status."""
    return dict(scene, ccme_order=dict(scene["ccme_order"], order_status=status))


@responses.activate
def _place_order_with_rrd_failing_at(endpoint, message):
    """Place an order, with RRD reporting an error with the message at the endpoint."""
    _stub_ordering()
    responses.upsert(responses.POST, BASE_URL + endpoint, json={"error": True, "message": message})
    _place_order()


def _stub_ordering():
    """Make RRD accept every step of an order, and return the stubs of each step."""
    _stub_token()
    return {"empty_cart": responses.post(BASE_URL + "/dred/mw/emptyCart", json={"error": False, "quote": None}),
            "add_to_cart": responses.post(BASE_URL + "/dred/mw/addtocart",
                                          json={"error": False, "quote": {"quote_id": 4491}}),
            "checkout": responses.post(BASE_URL + "/dred/mw/checkout",
                                       json={"error": False, "order": {"order_id": "2999"}})}


def _place_order():
    """Place an order for an item found in collection 1."""
    return place_order(_requester(), SEARCH_REQUEST, FOUND_IN_COLLECTION_1, ORDER_CONFIG)


def _sent_json(stub):
    """Get the json sent in the only request to the stub."""
    return json.loads(stub.calls[0].request.body)


def _requester():
    """Create a requester for a test user."""
    return RRDRequests(AUTH)


@responses.activate
def _search_collections_answered_with(collections, *answers):
    """Search the collections, with RRD giving the provided answers in turn."""
    _stub_rrd_search(*({"json": answer} for answer in answers))
    search_filter = {"collections": collections,
                     "polygon": [[9.0, 60.0], [16.0, 60.0], [16.0, 63.0], [9.0, 60.0]],
                     "metadata": {"metadata_source": ["ROLLING_ARCHIVE"]}}
    return search_collections(_requester(), search_filter, datetime(2026, 11, 30, 4, tzinfo=timezone.utc),
                              datetime(2026, 11, 30, 5, tzinfo=timezone.utc))


def _found(*features):
    """Build the answer of RRD to a search finding the features."""
    return dict(NOTHING_FOUND, features=list(features), numberReturned=len(features), error="false")


@responses.activate
def _search_answered_with(**answer):
    """Search, with RRD giving the provided answer (arguments for `responses.post`)."""
    _stub_rrd_search(answer)
    return _requester().search({})


def _the_last_request_has_a_timeout():
    """Tell if the last request sent was given a timeout."""
    return responses.calls[-1].request.req_kwargs["timeout"] is not None


def _stub_rrd_search(*answers):
    """Make RRD give a token, no recent orders, and the answers to searches in turn (`responses.post` args)."""
    _stub_token()
    _stub_recent_orders()
    for answer in answers:
        responses.post(BASE_URL + "/sor/mw/search", **answer)


def _stub_token():
    """Make the identity server give a token."""
    responses.post(token_url, json={"access_token": "dummy", "token_type": "Bearer", "expires_in": 600})


def _stub_recent_orders(*orders):
    """Make RRD list the given orders as the recent orders of the user."""
    responses.upsert(responses.GET, ORDERS_URL + "&page=1",
                     json={"error": False, "total_items": len(orders), "total_pages": 1, "items": list(orders)})
