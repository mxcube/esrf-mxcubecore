"""ESRFMultiCollect sets the detector stream header appendix for each
collection; AbstractMultiCollect only has the (empty) hooks."""

import json

import pytest

from mxcubecore.HardwareObjects.ESRF.ESRFMultiCollect import ESRFMultiCollect
from mxcubecore.HardwareObjects.mockup.MultiCollectMockup import MultiCollectMockup
from mxcubecore.model.data_publisher import StreamAppendix


def _params(num_images=12):
    return {
        "fileinfo": {"directory": "/data/test/", "prefix": "mesh-x", "run_number": 2},
        "oscillation_sequence": [{"number_of_images": num_images, "exposure_time": 0}],
        "sample_reference": {},
    }


@pytest.fixture
def collect(beamline):
    """ESRFMultiCollect, not initialised, on the mockup beamline (its detector
    is DetectorMockup)"""
    obj = ESRFMultiCollect("collect")
    obj.set_mesh(False)
    return obj


def test_line_appendix(collect):
    app = collect.get_stream_appendix(_params())
    assert app == StreamAppendix(
        dp_source="online:/data/test/mesh-x_2",
        collection="/data/test/mesh-x_2",
        kind="line",
    )


def test_mesh_appendix(collect):
    collect.set_mesh(True)
    collect.set_mesh_scan_parameters(3, 12, None, None)
    app = collect.get_stream_appendix(_params(), first_image=4, stop=False)
    assert (app.kind, app.columns, app.rows, app.zig_zag) == ("mesh", 4, 3, True)
    assert app.lines == "rows"
    assert (app.first_image, app.stop) == (4, False)


def test_mesh_appendix_vertical_head(collect, beamline, monkeypatch):
    """On a vertical goniometer head the scan lines are the grid columns"""
    monkeypatch.setattr(beamline.diffractometer, "head_orientation", "vertical")
    collect.set_mesh(True)
    collect.set_mesh_scan_parameters(3, 12, None, None)
    app = collect.get_stream_appendix(_params())
    assert (app.kind, app.columns, app.rows, app.lines) == ("mesh", 3, 4, "columns")


def test_appendix_carries_sample_view_shape(collect):
    """The sample view shape of the collection goes to the appendix."""
    params = {**_params(), "sample_view_shape": "L2"}
    assert collect.get_stream_appendix(params).shape == "L2"
    assert collect.get_stream_appendix(_params()).shape == ""


def test_no_appendix_without_fileinfo_or_when_disabled(collect, monkeypatch):
    assert collect.get_stream_appendix({}) is None
    monkeypatch.setattr(
        collect,
        "get_property",
        lambda name, default=None: False if name == "stream_appendix" else default,
    )
    assert collect.get_stream_appendix(_params()) is None


def test_sets_then_clears_appendix(collect, beamline):
    """The appendix goes to the detector before a series, cleared after."""
    detector = beamline.detector
    seen = []

    def on_change(value):
        seen.append(value)

    detector.connect("streamAppendixChanged", on_change)
    try:
        collect.set_stream_appendix(_params(num_images=3), num_images=3)
        collect.clear_stream_appendix()
    finally:
        detector.disconnect("streamAppendixChanged", on_change)

    assert len(seen) == 2
    assert json.loads(seen[0])["dp_source"] == "online:/data/test/mesh-x_2"
    assert seen[1] == ""
    assert detector.get_stream_appendix() == ""


def test_abstract_collect_has_no_appendix(beamline):
    """Elsewhere (here the mockup collect) a collection leaves the detector
    stream header appendix alone."""
    detector = beamline.detector
    seen = []

    def on_change(value):
        seen.append(value)

    detector.connect("streamAppendixChanged", on_change)
    try:
        MultiCollectMockup("collect").loop(None, [_params(num_images=3)])
    finally:
        detector.disconnect("streamAppendixChanged", on_change)
    assert seen == []
    assert not hasattr(MultiCollectMockup, "get_stream_appendix")


def test_detector_errors_do_not_stop_collection(collect, beamline, monkeypatch):
    def broken(_appendix):
        raise RuntimeError("DCU unreachable")

    monkeypatch.setattr(beamline.detector, "set_stream_appendix", broken)
    collect.set_stream_appendix(_params())  # logged, not raised
