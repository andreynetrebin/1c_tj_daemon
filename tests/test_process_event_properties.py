from datetime import datetime
from pathlib import Path

from parser import _build_event, _parse_props, StreamingProperties


def _event(props, event_name="PROC"):
    return _build_event(
        datetime(2026, 12, 2, 8, 25),
        event_name,
        0,
        0,
        props,
        1,
        Path("26120208.log"),
        "tests",
    )


def test_attn_properties_are_extracted():
    props = _parse_props(
        r"process=ragent,OSThread=53228,Descr=Process is abandoned,"
        r"agentURL=tcp\://WMS:1540,procURL=tcp\://WMS:1561,Pid=15704,Name=rphost"
    )

    event = _event(props, "ATTN")

    assert event["agentURL"] == r"tcp\://WMS:1540"
    assert event["procURL"] == r"tcp\://WMS:1561"
    assert event["pid"] == 15704


def test_proc_properties_are_extracted_from_txt():
    props = _parse_props(
        "process=ragent,OSThread=43616,"
        "Txt='Supervision time expired. ProcessID=678b0035-cc43-48ff-baa8-af92868a18a3 pid=15704 started=1204675727.'"
    )

    event = _event(props, "PROC")

    assert event["txt"].startswith("Supervision time expired.")
    assert event["processID"] == "678b0035-cc43-48ff-baa8-af92868a18a3"
    assert event["pid"] == 15704


def test_conn_properties_keep_txt_and_extract_optional_ids():
    props = _parse_props(
        "process=ragent,OSThread=38660,"
        "Txt='Connection removed from ping direction: address=[::1]:1561,clientID=1583'"
    )

    event = _event(props, "CONN")

    assert "Connection removed from ping direction" in event["txt"]
    assert event["processID"] == ""
    assert event["pid"] is None


def test_explicit_process_id_and_pid_take_precedence_over_txt():
    props = {
        "Txt": "ProcessID=embedded pid=111",
        "ProcessID": "explicit-id",
        "Pid": "222",
    }

    event = _event(props, "CONN")

    assert event["processID"] == "explicit-id"
    assert event["pid"] == 222


def test_streaming_properties_retains_new_fields():
    parser = StreamingProperties()
    parser.feed("agentURL=tcp://WMS:1540,procURL=tcp://WMS:1561,Pid=15704,")
    parser.feed("ProcessID=abc-123,Txt='Supervision time expired. pid=15704.'")

    props = parser.finish()

    assert props["agentURL"] == "tcp://WMS:1540"
    assert props["procURL"] == "tcp://WMS:1561"
    assert props["Pid"] == "15704"
    assert props["ProcessID"] == "abc-123"
    assert props["Txt"] == "Supervision time expired. pid=15704."

def test_descr_property_maps_to_description_column():
    props = _parse_props("process=ragent,Descr=Process is abandoned")

    event = _event(props, "ATTN")

    assert event["description"] == "Process is abandoned"

