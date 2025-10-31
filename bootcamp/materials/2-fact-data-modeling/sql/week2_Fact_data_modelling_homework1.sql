------------------week2_Fact_data_Modelling_homework--------------

-----------------------------------Part 1--------------------------------------------------

--1. A query to deduplicate `game_details` from Day 1 so there's no duplicates
with deduped as (
		select *, row_number() over(partition by game_id, team_id,player_id) as row_num
		from game_details)
		
select * from deduped
where row_num = 1 ;

-----------------------------------Part 2--------------------------------------------------
--2. A DDL for an `user_devices_cumulated` table that has:
  -- a `device_activity_datelist` which tracks a users active days by `browser_type`
  -- data type here should look similar to `MAP<STRING, ARRAY[DATE]>`
  -- or you could have `browser_type` as a column with multiple rows for each user (either way works, just be consistent!)

-->Creating the table
create table users_devices_cumulated(
		user_id text, 
		device_activity_datelist date[],
		browser_type text,
		event_time date,
		primary key (user_id,browser_type, event_time)
);

-->A cumulative query to generate `device_activity_datelist` from `events`
insert into users_devices_cumulated
with yesterday as (
	select * 
	from users_devices_cumulated
	where 
	--event_time = date('2023-01-30')
	event_time = date('2022-12-31')
	),
	
	today as(
	select cast(e.user_id as text) as user_id,
		   date(cast(e.event_time as timestamp)) as device_activity_datelist,
		   d.browser_type as browser_type	   
	from events e join devices d 
	on e.device_id = d.device_id
	where 
	--date(cast(e.event_time as timestamp)) = date('2023-01-31')
	date(cast(e.event_time as timestamp)) = date('2023-01-01')
	and e.user_id is not null and e.device_id is not null
	group by e.user_id, date(cast(e.event_time as timestamp)), d.browser_type
	)
	
select coalesce(t.user_id, y.user_id) as user_id,
		case 
			when y.device_activity_datelist is null then array[t.device_activity_datelist]
			when t.device_activity_datelist is null then y.device_activity_datelist
			else array[t.device_activity_datelist] || y.device_activity_datelist
		end as device_activity_datelist,
		coalesce(t.browser_type, y.browser_type) as browser_type,
		coalesce(t.device_activity_datelist, y.event_time + interval '1 day') as event_time

from today t
full outer join yesterday y
on t.user_id=y.user_id
and t.browser_type = y.browser_type
;
	
	
--> A `datelist_int` generation query. Convert the `device_activity_datelist` column into a `datelist_int` column 	
	
-- Generate series: How do we turn this into date list. The leftmost bit is gonna be the first value
  select * from generate_series (date('2023-01-01'), date('2023-01-31'), interval '1 day')

-- Now conveting the device_activity_datelist to datelist_int
  with users as(
 	select * from users_devices_cumulated 
		where event_time = date('2023-01-31')
     ),
 
	 series as(
	 	  select * from generate_series (date('2023-01-01'), date('2023-01-31'), interval '1 day') 
	 	  		as series_date
	 ),
	
	 placeholder_int_value as (
		select 
				case 
						when device_activity_datelist @> array[date(series_date)]
						then  cast(pow(2, 32 - (event_time - date(series_date))) as bigint)
				 	 	else 0
				end as placeholder_int_value, 
				 	 
				 	 *				
		from users cross join series		
	)
	
select user_id,
		browser_type,
		cast(cast(sum(placeholder_int_value)as bigint) as bit(32)),
		bit_count(cast(cast(sum(placeholder_int_value)as bigint) as bit(32))) >0 as dim_is_monthly_active,
		bit_count(cast('11111110000000000000000000000000' as bit(32)) &
 		  cast(cast(sum(placeholder_int_value) as bigint) as bit(32)) ) > 0 as dim_is_weekly_active,
 		bit_count(cast('10000000000000000000000000000000' as bit(32)) &
 		  cast(cast(sum(placeholder_int_value) as bigint) as bit(32)) ) > 0 as dim_is_daily_active 
 		
		
from placeholder_int_value
group by user_id, browser_type ;
	
----------------------------------------Part 3-----------------------------------------------------	
	

--> 1. - A DDL for `hosts_cumulated` table 
  -- a `host_activity_datelist` which logs to see which dates each host is experiencing any activity
  create table hosts_cumulated(
		host text, 
		host_activity_datelist date[],
		event_time date,
		primary key (host, event_time)
);



--> 2. - The incremental query to generate `host_activity_datelist`	
insert into hosts_cumulated 
with yesterday as (
		select * from hosts_cumulated 
		where 
		event_time = date('2022-12-31')
		--event_time = date('2023-01-30')
		),
		
		today as (
		select host,
				date(cast(event_time as timestamp)) as host_activity_datelist
		from events
		where 
		date(cast(event_time as timestamp)) = date('2023-01-01')
		--date(cast(event_time as timestamp)) = date('2023-01-31')
		group by host, date(cast(event_time as timestamp))
		)

select coalesce(t.host, y.host) as host,
		case 
			when y.host_activity_datelist is null then array[t.host_activity_datelist]
			when t.host_activity_datelist is null then y.host_activity_datelist
			else array[t.host_activity_datelist] || y.host_activity_datelist
		end as host_activity_datelist,
		coalesce(t.host_activity_datelist, y.event_time + interval '1 day') as even_time		

from today as t 
full outer join yesterday as y
on t.host=y.host
;

--> 3. - A monthly, reduced fact table DDL `host_activity_reduced`
/*   - month
   - host
   - hit_array - think COUNT(1)
   - unique_visitors array -  think COUNT(DISTINCT user_id)
*/

create table host_activity_reduced(
			month_start date,
			host text,
			hit_array real[],
			unique_visitors bigint[],
			primary key (month_start, host)
);


--> 4. - An incremental query that loads `host_activity_reduced` day-by-day
insert into host_activity_reduced
with
     daily_aggregates as (
     		select cast(host as text) as host,
     			   count(1) as num_site_hits,
     			   count (distinct user_id) as unique_visitors,
     			   date(cast(event_time as timestamp)) as date
     		from events 
     		where user_id is not null
     		and date(event_time) = date('2023-01-02')
     		group by host, date(cast(event_time as timestamp))
     
     ),
     
     yesterday_array as (
     	select  cast(month_start as date) as month_start,
     			cast(host as text) as host,
     			hit_array,
     			unique_visitors
     	from host_activity_reduced
     	where cast(month_start as date) = date('2023-01-01')
     )
     	
 select 
 		coalesce(cast(ya.month_start as date), cast(date_trunc('month', da.date) as date)) as month_start,
 		coalesce(ya.host, da.host) as host,
 		case 
 			when ya.hit_array is not null then 
 				ya.hit_array || array[coalesce(da.num_site_hits,0)]
 			when ya.hit_array is null then
 				array_fill(0, array[coalesce(date - date(date_trunc('month', date)),0)]) || array[coalesce(da.num_site_hits,0)]
 		end as hit_array,
 		case 
 			when ya.unique_visitors is not null then 
 				ya.unique_visitors || array[coalesce(da.unique_visitors,0)]
 			when ya.unique_visitors is null then
 				array_fill(0, array[coalesce(date - date(date_trunc('month', date)),0)]) || array[coalesce(da.unique_visitors,0)]
 		end as unique_visitors
 		
 
 from
 daily_aggregates da
 full outer join yesterday_array ya
 on da.host = ya.host
 on conflict(month_start, host) --primary key of the table
do
	update set 
	hit_array = excluded.hit_array,
	unique_visitors = excluded.unique_visitors
;

