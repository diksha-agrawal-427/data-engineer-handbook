from chispa.dataframe_comparer import assert_df_equality
from collections import namedtuple
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, DateType, TimestampType
from datetime import date, datetime

from ..jobs.homework_job2 import do_host_activity_transformation  # adjust module path accordingly

HostsCumulated = namedtuple("HostsCumulated", "host event_time host_activity_datelist")
Events = namedtuple("Events", "host event_time")
HostActivity = namedtuple("HostActivity", "host host_activity_datelist even_time")

def test_host_activity_transformation(spark):
    # Add host_activity_datelist as a column in hosts_cumulated to satisfy SQL references
    hosts_cumulated_data = [
        HostsCumulated("admin.zachwilson.tech", date(2022, 12, 31), [date(2022, 12, 31)]),
        HostsCumulated("www.eczachly.com", date(2022, 12, 31), [date(2022, 12, 31)])
    ]

    hosts_cumulated_schema = StructType([
        StructField("host", StringType(), True),
        StructField("event_time", DateType(), True),
        StructField("host_activity_datelist", ArrayType(DateType()), True)  # array of dates
    ])
    df_hosts_cumulated = spark.createDataFrame(hosts_cumulated_data, hosts_cumulated_schema)
    df_hosts_cumulated.createOrReplaceTempView("hosts_cumulated")

    # Use datetime objects for event_time (matching TimestampType)
    events_data = [
        Events("admin.zachwilson.tech", datetime.strptime("2023-01-01 10:00:00", "%Y-%m-%d %H:%M:%S")),
        Events("www.zachwilson.tech", datetime.strptime("2023-01-01 15:00:00", "%Y-%m-%d %H:%M:%S"))
    ]
    events_schema = StructType([
        StructField("host", StringType(), True),
        StructField("event_time", TimestampType(), True)  # Use TimestampType for datetime
    ])
    df_events = spark.createDataFrame(events_data, events_schema)
    df_events.createOrReplaceTempView("events")

    # Run the transformation function (no args needed)
    actual_df = do_host_activity_transformation(spark)

    # Expected output includes datetime string — keep as string or convert to timestamp?
    expected_data = [
        HostActivity("admin.zachwilson.tech", [date(2023, 1, 1), date(2022, 12, 31)], datetime(2023, 1, 1, 0, 0, 0)),
        HostActivity("www.eczachly.com", [date(2022, 12, 31)], datetime(2023, 1, 1, 0, 0, 0)),
        HostActivity("www.zachwilson.tech", [date(2023, 1, 1)], datetime(2023, 1, 1, 0, 0, 0))
    ]
    expected_schema = StructType([
        StructField("host", StringType(), True),
        StructField("host_activity_datelist", ArrayType(DateType()), True),
        StructField("even_time", TimestampType(), True)  # match timestamp type here
    ])
    expected_df = spark.createDataFrame(expected_data, expected_schema)

    assert_df_equality(actual_df, expected_df, ignore_nullable=True)
