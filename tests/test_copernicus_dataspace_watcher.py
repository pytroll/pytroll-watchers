"""Tests for the copernicus datapace watcher."""
import datetime

import responses
from freezegun import freeze_time
from posttroll.message import Message
from posttroll.testing import patched_publisher

from pytroll_watchers.dataspace_watcher import CopernicusOAuth2Session, file_generator, file_publisher, token_url
from pytroll_watchers.testing import load_oauth_responses

DAY_AFTER_THE_RECORDED_PUBLICATIONS = datetime.datetime(2024, 4, 16, 9, 39, 42, tzinfo=datetime.timezone.utc)


@freeze_time(datetime.datetime.now(datetime.timezone.utc))
def test_dataspace_watcher():
    """Test the dataspace watcher."""
    check_interval = datetime.timedelta(0)  # run once and avoid the infinite loop
    filter_string = "contains(Name,'OL_1_EFR')"
    storage_options = dict(profile="mycopernicus")
    username = "user1"
    password = "pass1"  # noqa
    auth = dict(username=username, password=password)
    with load_oauth_responses("token", "filtered_yesterday"):
        files = list(file_generator(filter_string, check_interval, auth, datetime.timedelta(hours=24),
                                    storage_options))
        assert len(files) == 3
        s3path, metadata = files[0]
        assert s3path.storage_options == storage_options
        fname = "S3B_OL_1_EFR____20240415T074029_20240415T074329_20240415T094236_0179_092_035_1620_PS2_O_NR_003.SEN3"
        assert s3path.as_uri().endswith(fname)
        assert metadata["platform_name"] == "Sentinel-3B"
        assert metadata["sensor"] == "olci"
        assert metadata["start_time"] == datetime.datetime(2024, 4, 15, 7, 40, 29, 480000, tzinfo=datetime.timezone.utc)
        assert metadata["end_time"] == datetime.datetime(2024, 4, 15, 7, 43, 29, 480000, tzinfo=datetime.timezone.utc)
        assert metadata["boundary"]["coordinates"][0][0] == [67.8172, 69.3862]
        assert metadata["orbit_number"] == 31107
        assert metadata["timeliness"] == "NR"
        assert "orbitNumber" not in metadata

@freeze_time(datetime.datetime.now(datetime.timezone.utc))
def test_dataspace_watcher_without_storage_options():
    """Check that not providing storage options work."""
    check_interval = datetime.timedelta(0)
    filter_string = "contains(Name,'OL_1_EFR')"
    username = "user2"
    password = "pass2"  # noqa
    auth = dict(username=username, password=password)
    with load_oauth_responses("token", "filtered_yesterday"):
        files = list(file_generator(filter_string, check_interval, auth, start_from=datetime.timedelta(hours=24)))
        s3path, _ = files[0]
        assert s3path.storage_options == {}


@freeze_time(datetime.datetime.now(datetime.timezone.utc))
def test_dataspace_watcher_default_start_time():
    """Test that the dataspace watcher uses now as the default start time."""
    check_interval = datetime.timedelta(0)  # run once and avoid the infinite loop
    filter_string = "contains(Name,'OL_1_EFR')"
    username = "user3"
    password = "pass3"  # noqa
    auth = dict(username=username, password=password)
    with load_oauth_responses("token", "filtered_today"):
        files = list(file_generator(filter_string, check_interval, auth))
        assert len(files) == 0


@freeze_time(datetime.datetime.now(datetime.timezone.utc))
def test_dataspace_watcher_with_token_credentials_from_netrc(tmp_path):
    """Check that authentication can use netrc."""
    check_interval = datetime.timedelta(0)
    filter_string = "contains(Name,'OL_1_EFR')"
    netrc_host = "myitem"
    netrc_file = tmp_path / "netrc"

    with open(netrc_file, "w") as fd:
        fd.write(f"machine {netrc_host} login user@pytroll.org password mypassword")

    auth = dict(netrc_host=netrc_host, netrc_file=netrc_file)
    with load_oauth_responses("token", "filtered_yesterday"):
        files = list(file_generator(filter_string, check_interval, auth,
                                    start_from=datetime.timedelta(hours=24)))
        s3path, _ = files[0]
        assert s3path.storage_options == {}


@freeze_time(datetime.datetime.now(datetime.timezone.utc))
def test_dataspace_watcher_logs(caplog):
    """Check that logging works."""
    caplog.set_level("INFO")
    check_interval = datetime.timedelta(0)
    filter_string = "contains(Name,'OL_1_EFR')"
    username = "user4"
    password = "pass4"  # noqa
    auth = dict(username=username, password=password)
    with load_oauth_responses("token", "filtered_yesterday"):
        list(file_generator(filter_string, check_interval, auth, start_from=datetime.timedelta(hours=24)))
    assert "Finished polling." in caplog.text


@freeze_time(datetime.datetime.now(datetime.timezone.utc))
def test_publish_paths(caplog):
    """Test publishing paths."""
    filter_string = "contains(Name,'OL_1_EFR')"

    publisher_settings = dict(nameservers=False, port=1979)
    message_settings = dict(subject="/segment/olci/l1b/", atype="file", data=dict(sensor="olci"))

    caplog.set_level("INFO")
    with patched_publisher() as messages:
        with load_oauth_responses("token", "filtered_yesterday"):
            ds_config = dict(filter_string=filter_string,
                            polling_interval=dict(minutes=0),
                            start_from=dict(hours=24),
                            dataspace_auth=dict(username="user5", password="pass5"),  # noqa
                            storage_options=dict(profile="someprofile"))


            file_publisher(dict(fs_config=ds_config,
                                publisher_config=publisher_settings,
                                message_config=message_settings))
    assert "uri" not in message_settings["data"]
    assert len(messages) == 3
    message = Message(rawstr=messages[0])
    assert message.data["uri"] == "s3://eodata/Sentinel-3/OLCI/OL_1_EFR___/2024/04/15/S3B_OL_1_EFR____20240415T074029_20240415T074329_20240415T094236_0179_092_035_1620_PS2_O_NR_003.SEN3"
    assert message.data["uid"] == "S3B_OL_1_EFR____20240415T074029_20240415T074329_20240415T094236_0179_092_035_1620_PS2_O_NR_003.SEN3"  # noqa
    assert message.data["sensor"] == "olci"
    assert message.data["filesystem"] == {"cls": "s3fs.core:S3FileSystem", "protocol": "s3", "args": [],
                                  "profile": "someprofile"}
    assert message.data["path"] == "eodata/Sentinel-3/OLCI/OL_1_EFR___/2024/04/15/S3B_OL_1_EFR____20240415T074029_20240415T074329_20240415T094236_0179_092_035_1620_PS2_O_NR_003.SEN3"  # noqa
    assert f"Starting watch on dataspace for '{filter_string}'" in caplog.text


@responses.activate
def test_a_token_about_to_expire_is_renewed_before_a_request():
    """Test that a token expiring in a few seconds is renewed, as it could expire before reaching the server."""
    responses.post(token_url, json={"access_token": "first", "token_type": "Bearer", "expires_in": 1800})
    responses.post(token_url, json={"access_token": "second", "token_type": "Bearer", "expires_in": 1800})
    responses.get("https://example.com/data", json={})
    session = CopernicusOAuth2Session(dict(username="user1", password="pass1"))  # noqa: S106
    with freeze_time("2026-12-11 10:12:07") as frozen_time:
        session.get("https://example.com/data")
        frozen_time.tick(datetime.timedelta(minutes=29, seconds=59))
        session.get("https://example.com/data")
    assert responses.calls[-1].request.headers["Authorization"] == "Bearer second"


@responses.activate
@freeze_time(datetime.datetime.now(datetime.timezone.utc))
def test_dataspace_watcher_logs_the_failures_to_poll_instead_of_stopping(caplog):
    """Test that an answer of the catalogue that is not json, eg during an outage, is logged and polled again later."""
    responses.post(token_url, json={"access_token": "token", "token_type": "Bearer", "expires_in": 1800})
    responses.get("https://catalogue.dataspace.copernicus.eu/odata/v1/Products", body="", status=503)
    auth = dict(username="user6", password="pass6")  # noqa: S106
    list(file_generator("contains(Name,'OL_1_EFR')", datetime.timedelta(0), auth))
    assert "Could not poll the dataspace" in caplog.text


@freeze_time(DAY_AFTER_THE_RECORDED_PUBLICATIONS)
def test_dataspace_watcher_saves_the_latest_publication_time(tmp_path):
    """Test that the latest publication time of the data generated is saved, to resume from it after a restart."""
    state_file = tmp_path / "last_published"
    auth = dict(username="user7", password="pass7")  # noqa: S106
    with load_oauth_responses("token", "filtered_yesterday"):
        list(file_generator("contains(Name,'OL_1_EFR')", datetime.timedelta(0), auth,
                            start_from=datetime.timedelta(hours=24), state_file=state_file))
    assert state_file.read_text() == "2024-04-15T09:53:00.591000+00:00\n"


@freeze_time(DAY_AFTER_THE_RECORDED_PUBLICATIONS)
def test_dataspace_watcher_resumes_from_the_publication_time_saved(tmp_path):
    """Test that the data published since the saved time is generated after a restart, rather than since start_from."""
    state_file = tmp_path / "last_published"
    state_file.write_text("2024-04-15T09:39:42+00:00\n")
    auth = dict(username="user8", password="pass8")  # noqa: S106
    with load_oauth_responses("token", "filtered_yesterday"):
        files = list(file_generator("contains(Name,'OL_1_EFR')", datetime.timedelta(0), auth, state_file=state_file))
    assert len(files) == 3
