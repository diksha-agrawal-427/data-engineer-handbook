from pyspark.sql import SparkSession

query = """
with yesterday as (
		select * from hosts_cumulated 
		where 
		event_time = date('2022-12-31')
		),
		
		today as (
		select host,
				date(cast(event_time as timestamp)) as host_activity_datelist
		from events
		where 
		date(cast(event_time as timestamp)) = date('2023-01-01')
		group by host, date(cast(event_time as timestamp))
		)

select coalesce(t.host, y.host) as host,
		case 
			when y.host_activity_datelist is null then array(t.host_activity_datelist)
			when t.host_activity_datelist is null then y.host_activity_datelist
			else concat(array(t.host_activity_datelist), y.host_activity_datelist)
		end as host_activity_datelist,
		coalesce( cast(t.host_activity_datelist as timestamp),cast(date_add(y.event_time, 1) as timestamp)) as even_time
	

from today as t 
full outer join yesterday as y
on t.host=y.host


"""


def do_host_activity_transformation(spark):
  #  dataframe.createOrReplaceTempView("host")
    return spark.sql(query)


def main():
    spark = SparkSession.builder \
        .master("local") \
        .appName("host_activity") \
        .getOrCreate()
    output_df = do_host_activity_transformation(spark, spark.table("host"))
    output_df.write.mode("overwrite").insertInto("host_activity")
