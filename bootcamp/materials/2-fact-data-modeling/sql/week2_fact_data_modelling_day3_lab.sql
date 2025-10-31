--------------------Fact Data Modelling Lab 3 - Week 2----------------------

/*
 * Goal is to create reduced fact table
 */

--1. Below is the table we will be building in today's lab
create table array_metrics(
		user_id numeric,
		month_start date,
		metric_name text,
		metric_array real[],
		primary key (user_id, month_start, metric_name)
);


--2. Think about in terms of partitions and hives. 

with daily_aggregates as(
		select
			user_id,
			count(1) as num_site_hits
		from events 
		where date(event_time) = date('2023-01-01')
		and user_id is not null --getting rid of nulls
		group by user_id

)

select * from daily_aggregates


--3. We have daily aggregate, we need yesterday's value, so create new cte and insert for day1
with daily_aggregates as(
		select
			user_id,
			count(1) as num_site_hits
		from events 
		where date(event_time) = date('2023-01-01')
		and user_id is not null --getting rid of nulls
		group by user_id

),

	yesterday_array as(
		select * from array_metrics
		where month_start = date('2023-01-01')
	
	)

select * from daily_aggregates da 
		full outer join yesterday_array ya
		on da.user_id = ya.user_id
;		
		
--4. Create an new aray for daily_aggregate if it doesn't exist and pull back data 
insert into array_metrics
with daily_aggregates as(
		select
			user_id,
			count(1) as num_site_hits,
			date(event_time) as date  --need this for an edge case
		from events 
		where date(event_time) = date('2023-01-01')
		and user_id is not null --getting rid of nulls
		group by user_id, date(event_time)

),

	yesterday_array as(
		select * from array_metrics
		where month_start = date('2023-01-01')
	
	)

select 
		coalesce(da.user_id, ya.user_id) as user_id,
			--using date_trunc on da.date because it will always keep moving forward
		coalesce(ya.month_start, date_trunc('month', da.date)) as month_start,
			--usually hard coded
		'site_hits' as metric_name,
			--yesterday's is null for first record. basically backfill for it
		case when ya.metric_array is not null then
					ya.metric_array || array[coalesce(da.num_site_hits,0)] --we want it lined up so doing opposite of backfilling the yesterday_metric. if not null means user already exists
			 when ya.metric_array is null then 
			 		array[coalesce(da.num_site_hits,0)] --actually wrong though
		end as metric_array

from daily_aggregates da 
		full outer join yesterday_array ya
		on da.user_id = ya.user_id 
on conflict(user_id, month_start, metric_name) --primary key of the table
do
	update set metric_array = excluded.metric_array
;


--5. run for second day
insert into array_metrics
with daily_aggregates as(
		select
			user_id,
			count(1) as num_site_hits,
			date(event_time) as date  --need this for an edge case
		from events 
		where date(event_time) = date('2023-01-02')
		and user_id is not null --getting rid of nulls
		group by user_id, date(event_time)

),

	yesterday_array as(
		select * from array_metrics
		where month_start = date('2023-01-01')
	
	)

select 
		coalesce(da.user_id, ya.user_id) as user_id,
			--using date_trunc on da.date because it will always keep moving forward
		coalesce(ya.month_start, date_trunc('month', da.date)) as month_start,
			--usually hard coded
		'site_hits' as metric_name,
			--yesterday's is null for first record. basically backfill for it
		case when ya.metric_array is not null then
					ya.metric_array || array[coalesce(da.num_site_hits,0)] --we want it lined up so doing opposite of backfilling the yesterday_metric. if not null means user already exists
			 when ya.metric_array is null then 
			 		array[coalesce(da.num_site_hits,0)] --actually wrong though
		end as metric_array

from daily_aggregates da 
		full outer join yesterday_array ya
		on da.user_id = ya.user_id 
on conflict(user_id, month_start, metric_name) --primary key of the table
do
	update set metric_array = excluded.metric_array
;


--6. quering to see if the conflict worked and how the second case when is wrong
     /* 
      * The array will be created for each day
      * Everyone should have same number of values in array regardless they showed up
      * For example, someone who didnn't exist before jan 1st, then it should have 0 and count for jan 2nd
      */

select * from array_metrics;

delete from array_metrics;

--7. Correcting the case when statement for above edge case
insert into array_metrics
with daily_aggregates as(
		select
			user_id,
			count(1) as num_site_hits,
			date(event_time) as date  --need this for an edge case
		from events 
		where date(event_time) = date('2023-01-03') --change this while inserting data moving forward
		and user_id is not null --getting rid of nulls
		group by user_id, date(event_time)

),

	yesterday_array as(
		select * from array_metrics
		where month_start = date('2023-01-01') --this doesn't change while inserting data. You will only change it when the date is inserted for next month!! else the cardinality will be differrent for users
	
	)

select 
		coalesce(da.user_id, ya.user_id) as user_id,
			--using date_trunc on da.date because it will always keep moving forward
		coalesce(ya.month_start, date_trunc('month', da.date)) as month_start,
			--usually hard coded
		'site_hits' as metric_name,
			--yesterday's is null for first record. basically backfill for it
		case when ya.metric_array is not null then
					ya.metric_array || array[coalesce(da.num_site_hits,0)] --we want it lined up so doing opposite of backfilling the yesterday_metric. if not null means user already exists
			 when ya.metric_array is null then 
			 			--ex: user creates account on Jan7th. Array fill will create 6 zero to backfill array by "date - month_start" logic
			 		array_fill(0, array[coalesce(date - date(date_trunc('month', date)), 0)]) 
			 			|| array[coalesce(da.num_site_hits,0)] 
		end as metric_array

from daily_aggregates da 
		full outer join yesterday_array ya
		on da.user_id = ya.user_id 
on conflict(user_id, month_start, metric_name) --primary key of the table
do
	update set metric_array = excluded.metric_array
;


--8. quering to see the cardinality which shoukd be two for each users
select cardinality(metric_array), count(1)
from array_metrics
group by 1;

select * from array_metrics;



--9. How to do the aggregation. We can join in the user_dimension data and bring in more data
select 
	metric_name,
	month_start,
		--basically summing for each day in the array. Grouped by each metric_name and month. This is not an unnested array
	array[sum(metric_array[1]),
		  sum(metric_array[2]),
		  sum(metric_array[3])]

from array_metrics
group by metric_name, month_start;



--10. Performing aggregations on unnested arrays
		/*
		 * The idea here is to explode the array from monthly level to daily level. 
		 * this is very fast and saves lots of space and time
		 */


with agg as(
		select 
			metric_name,
			month_start,
				--basically summing for each day in the array. Grouped by each metric_name and month. 
			array[sum(metric_array[1]),
				  sum(metric_array[2]),
				  sum(metric_array[3]) --you will have to add new line for each day you insert into array_metric. You can have UDFs to sum array
				 ] as summed_array
		
		from array_metrics --now you can bring more dimensional data and do analysis by joining it here
		group by metric_name, month_start
		)
		
select 
	metric_name,
		--now we want to add plus 1 to month_start in the with ordinality below. Gives us daily aggregates
	month_start + cast(cast(index - 1 as text) || 'day' as interval),
	elem as value
from agg 
		cross join unnest(agg.summed_array)
			with ordinality as a(elem, index)  --with ordinality basically gives array position of the aggregated array in the agg cte. basically telling us, this aggregated value is in array[1] position. But gives the same month_start						