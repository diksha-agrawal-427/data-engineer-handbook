from chispa.dataframe_comparer import *
from pyspark.sql.types import LongType
from ..jobs.homework_job1 import do_actors_scd_transformation
from collections import namedtuple


# Define input data schema using namedtuple for clarity and consistency
Actors = namedtuple("Actors", "actorid actor current_year quality_class is_active")

# Define expected output schema including all columns after transformation
ActorsScd = namedtuple("ActorsScd", "actorid actor quality_class is_active start_date end_date current_year")


def test_actors_scd_generation(spark):
    # Create input data simulating actors' historical records with changing quality_class and is_active flags
    source_data = [
        Actors("nm0000001", "Fred Astaire", 1974, 'average', 1),
        Actors("nm0000001", "Fred Astaire", 1975, 'average', 0),
        Actors("nm0000001", "Fred Astaire", 1976, 'bad', 1),
        Actors("nm0000002", "Amy Jackson", 1976, 'average', 1)
    ]
    source_df = spark.createDataFrame(source_data)

    # Run the transformation function from the job code to produce actual output DataFrame
    actual_df = do_actors_scd_transformation(spark, source_df)

    # Define the expected output data after SCD (Slowly Changing Dimension) transformation
    expected_data = [
        ActorsScd("nm0000001", "Fred Astaire", 'average', 1, 1974, 1974, 2021),
        ActorsScd("nm0000001", "Fred Astaire", 'average', 0, 1975, 1975, 2021),
        ActorsScd("nm0000001", "Fred Astaire", 'bad', 1, 1976, 1976, 2021),
        ActorsScd("nm0000002", "Amy Jackson", 'average', 1, 1976, 1976, 2021)
    ]
    expected_df = spark.createDataFrame(expected_data)

    # Cast current_year to LongType in actual_df to match expected_df
    actual_df = actual_df.withColumn("current_year", actual_df["current_year"].cast(LongType()))
    expected_df = expected_df.withColumn("current_year", expected_df["current_year"].cast(LongType()))

    # Assert that the actual DataFrame matches the expected DataFrame,
    # ignoring differences in nullability but enforcing schema and data value equality
    assert_df_equality(actual_df, expected_df, ignore_nullable=True)
