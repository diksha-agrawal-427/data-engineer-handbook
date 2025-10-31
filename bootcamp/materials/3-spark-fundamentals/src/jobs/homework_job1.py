from pyspark.sql import SparkSession

query = """

with 
previous as (
 select actorid,
		 actor,
		 current_year,
		 quality_class,
		 is_active,
		 lag(quality_class,1) over (partition by actorid order by current_year)as previous_quality_class,
		lag(is_active,1) over (partition by actorid order by current_year) as previous_is_active
from actors
where current_year <= 2021
),

indicators as (
select *,
		case 
			when quality_class <> previous_quality_class then 1 
			 when is_active <> previous_is_active then 1 
		else 0 
		end as change_indicator
from previous
),

streaks as (
select *, 
		sum(change_indicator) over (partition by actorid order by current_year) as streak_identifier
from indicators
)

select actorid,
	   actor,
	   quality_class,
	   is_active,
	   min(current_year) as start_date,
	   max(current_year) as end_date,
	   2021 as current_year
from streaks
group by actorid, actor,  is_active, streak_identifier,quality_class
order by actorid, actor

"""


def do_actors_scd_transformation(spark, dataframe):
	dataframe.createOrReplaceTempView("actors")
	return spark.sql(query)


def main():
	spark = SparkSession.builder \
		.master("local") \
		.appName("actors_scd") \
		.getOrCreate()
	dataframe = spark.table("actors")
	output_df = do_actors_scd_transformation(spark, dataframe)
	output_df.write.mode("overwrite").insertInto("actors_history_scd")
	# output_df = do_actors_scd_transformation(spark, spark.table("actors"))
	# output_df.write.mode("overwrite").insertInto("actors_history_scd")