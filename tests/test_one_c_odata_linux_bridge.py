from unittest.mock import Mock
from urllib.error import HTTPError
from uuid import uuid4

import pytest

from scripts.one_c_odata_bridge_linux.bridge import UNF, AuthenticationError, Bridge


@pytest.fixture
def bridge(tmp_path):
    return Bridge({"bridge_token": "a" * 32, "odata_password": "test"}, tmp_path, lambda: True)


def test_odata_is_never_called_without_vpn_route(bridge):
    bridge.vpn_ready = lambda: False
    bridge.opener = Mock()
    with pytest.raises(ConnectionError):
        bridge.odata("Document_РасходнаяНакладная")
    bridge.opener.open.assert_not_called()


def test_authentication_failure_stops_requests(bridge):
    bridge.opener = Mock()
    bridge.opener.open.side_effect = HTTPError(UNF, 402, "Locked", None, None)
    with pytest.raises(AuthenticationError):
        bridge.odata("Document_РасходнаяНакладная")
    assert bridge.opener.open.call_count == 1


def test_document_key_lookup_and_unknown_500_not_missing(bridge):
    ref1, ref2, ref3 = (str(uuid4()) for _ in range(3))
    rows = {ref1: {"Ref_Key": ref1, "Number": "НФ-001", "Date": "2026-01-01",
                   "Posted": True, "DeletionMark": False}}
    calls = []

    def request(base, path, headers, params=None, body=None):
        assert base == UNF
        for ref in (ref1, ref2, ref3):
            if ref in path:
                calls.append(ref)
                if ref in rows:
                    return rows[ref]
                raise HTTPError(UNF, 404 if ref == ref2 else 500, "Error", None, None)
        raise AssertionError(path)

    bridge.request = request
    bridge.api = Mock(return_value={"applied": 1})
    jobs = [{"event_id": index, "message_no": 1, "sent_at": "2026-01-01",
             "previous_received_at": None, "collection": "Document_РасходнаяНакладная",
             "refs": [ref]} for index, ref in enumerate((ref1, ref2, ref3), 1)]
    assert bridge.reconcile(jobs, set())["applied"] == 1
    body = bridge.api.call_args.kwargs["body"]
    assert [row["event_id"] for row in body["items"]] == [1]
    assert [row["event_id"] for row in body["missing"]] == [2]
    assert body["items"][0]["number"] == "НФ-001"
    assert calls == [ref1, ref2, ref3]


def test_history_cursor_does_not_skip_unprocessed_jobs(bridge):
    jobs = [{"event_id": 21}, {"event_id": 22}, {"event_id": 23}]
    bridge.api = Mock(side_effect=[{"items": []}, {"items": jobs, "next_after_id": 0}])
    bridge.reconcile = Mock(side_effect=[{"applied": 0, "processed": 0},
                                         {"applied": 1, "processed": 1}])
    bridge.reconcile_pages(float("inf"))
    assert (bridge.state_dir / "cursor.txt").read_text() == "21"
