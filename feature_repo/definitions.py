from datetime import timedelta
from pathlib import Path
from feast import Entity, FeatureService, FeatureView, Field, FileSource
from feast.data_format import ParquetFormat
from feast.types import Float32, Int64

FEATURES_PATH = Path(__file__).resolve().parent.parent / "data" / "features" / "sensor_windows.parquet"

mote = Entity(
    name="mote",
    join_keys=["moteid"],
)

sensor_window_source = FileSource(
    name="sensor_window_source",
    file_format=ParquetFormat(),
    path=str(FEATURES_PATH),
    timestamp_field="window_start",
)

sensor_window_features = FeatureView(
    name="sensor_window_features",
    entities=[mote],
    ttl=timedelta(0),
    schema=[
        Field(name="temp_mean_5m", dtype=Float32),
        Field(name="temp_std_5m", dtype=Float32),
        Field(name="temp_diff_nb", dtype=Float32),
        Field(name="temp_diff_nb_roll3", dtype=Float32),
        Field(name="temp_slope_15m", dtype=Float32),
        Field(name="temp_step_5m", dtype=Float32),
        Field(name="hum_diff_nb", dtype=Float32),
        Field(name="volt_mean_5m", dtype=Float32),
        Field(name="nb_active_count", dtype=Int64),
        Field(name="x", dtype=Float32),
        Field(name="y", dtype=Float32),
    ],
    online=True,
    source=sensor_window_source,
)

fault_detection_service = FeatureService(
    name="labsense_fault_v1",
    features=[sensor_window_features],
)
