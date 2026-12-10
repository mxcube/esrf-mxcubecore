"""Data publisher protocol: Redis layout and message models.

Publish with :class:`mxcubecore.utils.data_publisher_client.DataPublisherClient`.

Redis layout (``<id>`` is the source id)::

    HWR_DP_PUBLISHERS            JSON {id: channel} of registered sources
    HWR_DP_<id>_DESCRIPTION      JSON SourceDescription
    HWR_DP_<id>_DATA_X|Y|Z       lists with the data of the last run
    HWR_DP_NEW_DATA_POINT_<id>   pub/sub channel carrying Frame messages

Description and data keys expire some time after the last update, see
``DataPublisherClient``.
"""

from enum import Enum
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

SOURCES_KEY = "HWR_DP_PUBLISHERS"
CHANNEL_PREFIX = "HWR_DP_NEW_DATA_POINT_"
AXES = ("x", "y", "z")


def collection_key(directory: str, prefix: str, run_number: int) -> str:
    """Key linking a source to a data collection."""
    return f"{directory.rstrip('/')}/{prefix}_{run_number}"


MeshLines = Literal["rows", "columns"]


def mesh_lines(head_orientation: str | None) -> MeshLines:
    """Scan lines of a mesh: rows for a horizontal goniometer head, columns
    (top to bottom) for a vertical one.
    """
    return "columns" if head_orientation == "vertical" else "rows"


def mesh_position(
    index: int,
    columns: int,
    zig_zag: bool = True,
    rows: int = 0,
    lines: MeshLines = "rows",
) -> tuple[int, int]:
    """(column, row), from 0, of the index-th image of a mesh scan.

    The scan starts in the top left cell. lines "rows": left to right along
    the rows; "columns": top to bottom along the columns, which needs rows.
    With zig_zag every other line is scanned backwards.
    """
    if lines == "columns":
        column, row = divmod(index, rows)
        if zig_zag and column % 2:
            row = rows - 1 - row
        return column, row
    row, column = divmod(index, columns)
    if zig_zag and row % 2:
        column = columns - 1 - column
    return column, row


def channel_name(source_id: str) -> str:
    return f"{CHANNEL_PREFIX}{source_id}"


def description_key(source_id: str) -> str:
    return f"HWR_DP_{source_id}_DESCRIPTION"


def data_key(source_id: str, axis: str) -> str:
    return f"HWR_DP_{source_id}_DATA_{axis.upper()}"


class PlotType(str, Enum):
    SCATTER = "scatter"
    LINE = "line"


class PlotDim(int, Enum):
    ONE_D = 1
    TWO_D = 2


class DataType(str, Enum):
    FLOAT = "float"


class FrameType(str, Enum):
    START = "start"
    DATA = "data"
    STOP = "stop"
    LOG = "log"


class SourceDescription(BaseModel):
    """A registered data source."""

    id: str
    name: str = Field("", description="Display name")
    receiver: str = Field("", description="Where the UI displays the source")
    collection: str = Field("", description="Data collection, see collection_key")
    channel: str = Field("", description="Free text, e.g. the counter name")
    axis_labels: list[str] = Field(["x", "y", "z"], description="Labels of x, y, z")
    data_type: DataType = DataType.FLOAT
    data_dim: PlotDim = PlotDim.ONE_D
    plot_type: PlotType = PlotType.SCATTER
    content_type: str = ""
    sample_rate: float = 0.5
    range: tuple[float | None, float | None] = (None, None)
    meta: dict = {}
    running: bool = False

    model_config = ConfigDict(extra="ignore", use_enum_values=True)


class DataPoints(BaseModel):
    """One or several points; scalars are converted to one element lists.

    For 1D sources the optional ``z`` colours the points in the UI. For 2D
    sources ``x``, ``y`` are cell positions (unit spacing) and ``z`` colours
    the cell; ``meta`` may give the grid size as ``columns`` and ``rows``.
    """

    x: list[float]
    y: list[float]
    z: list[float] | None = None

    @field_validator("x", "y", "z", mode="before")
    @classmethod
    def _as_list(cls, value):
        if value is None or isinstance(value, (list, tuple)):
            return value
        return [value]


class LogMessage(BaseModel):
    level: str = "INFO"
    message: str


class Frame(BaseModel):
    """Message sent on a source channel."""

    type: FrameType
    data: dict = {}

    def points(self) -> DataPoints:
        return DataPoints(**self.data)

    def log(self) -> LogMessage:
        return LogMessage(**self.data)


class StreamAppendix(BaseModel):
    """Detector stream header appendix, linking a series to source dp_source.

    kind "line": x is the image number. "mesh": x, y are column, row from 1,
    see mesh_position; lines tells if the scan lines are rows or columns.
    first_image offsets the image numbers of a scan split over several
    series; stop=False keeps the source running after the series.
    shape is the sample view shape (grid or line id) the series is
    collected on, given to the source as meta["shape"] so that the sample
    view can show the results on it.
    """

    dp_source: str
    collection: str = ""
    kind: str = Field("line", pattern="^(line|mesh)$")
    columns: int = 0
    rows: int = 0
    zig_zag: bool = True
    lines: MeshLines = "rows"
    first_image: int = 0
    stop: bool = True
    name: str = ""
    receiver: str = ""
    axis_labels: list[str] | None = None
    shape: str = ""

    model_config = ConfigDict(extra="ignore")

    def to_header(self) -> str:
        """Appendix as a JSON string."""
        return self.model_dump_json(exclude_none=True)


def stream_appendix_text(appendix: "StreamAppendix | dict | str | None") -> str:
    """Appendix as a string, a dict is validated, None gives "" (cleared)."""
    if appendix is None:
        return ""
    if isinstance(appendix, dict):
        appendix = StreamAppendix(**appendix)
    if isinstance(appendix, StreamAppendix):
        return appendix.to_header()
    return str(appendix)
