--------------------Fact Data Modelling Lab 2 - Week 2----------------------

/*
 * goal is to cumulate and find all the days that different users were active
 */

--select * from events;


--1. Create a table
drop table users_cumulated;
create table users_cumulated(
		user_id text, -- changing to text due to error but it is numeric in events data
			-- The list of dates in the past where the user was active
		dates_active date[],
			-- The current date for the user
		date date,
		primary key (user_id, date)
);


--2. Create YESTERDAY and TODAY for cumulative
with yesterday as(
	select 
		*
	from users_cumulated
		where 
				date = date('2022-12-31') --gets value of yesterday
),

	today as(
		select
			*
		from events
		 where 
				-- casting event_time becasue it is string in data source
				date(cast(event_time as timestamp)) = date('2023-01-01') --gets value of today
	)
	
	
--3. Want all users that are ACTIVE today. What event count as active?
with yesterday as(
	select 
		*
	from users_cumulated
		where 
				date = date('2022-12-31') --gets value of yesterday
),

	today as(
		select
			user_id,
			date(cast(event_time as timestamp)) as date_active
		from events
		where 
				-- casting event_time becasue it is string in data source. Getting date value of today
				date(cast(event_time as timestamp)) = date('2023-01-01') 
					--to avoid null values
				and user_id is not null
		group by user_id, date(cast(event_time as timestamp))
	)

	--columns from yesterday will be null because there is no data
select * from today t
	full outer join yesterday y
	on t.user_id = y.user_id
;




--4. Now we want to create the columns in the form of users_cumulated table and insert data
insert into users_cumulated 
with yesterday as(
	select 
		*
	from users_cumulated
		where 
				date = date('2022-12-31') --gets value of yesterday
),

	today as(
		select
			cast(user_id as text) as user_id, --casting this as text becasue it is numberic in events table
			date(cast(event_time as timestamp)) as dates_active
		from events
		where 
					-- casting event_time becasue it is string in data source. Getting date value of today
				date(cast(event_time as timestamp)) = date('2023-01-01') 
					--to avoid null values
				and user_id is not null
		group by user_id, date(cast(event_time as timestamp))
	)

	--columns from yesterday will be null because there is no data
select 
	coalesce(t.user_id, y.user_id) as user_id,
	
		--add different cases to array
	case when y.dates_active is null 
			then array[t.dates_active]
		 when t.dates_active is null 
		 	then y.dates_active
		 else array[t.dates_active] || y.dates_active
	end as dates_actives,
	
		--t.dates_active might not be there because they might not exists yet. Adding 1 day to y.date becasue it will be null and we want everything to be same date
	coalesce(t.dates_active, y.date + interval '1 day') as date

from today t
	full outer join yesterday y
	on t.user_id = y.user_id
;


-- 6. Quering

--> below query will give an array of dates_active for the date 2023-01-02
select * from users_cumulated 
where date = date('2023-01-31');




--5. Build this up: change the yesterday and today date filter to one day ahead. Manually run for 30 days one by one
insert into users_cumulated 
with yesterday as(
	select 
		*
	from users_cumulated
		where 
				date = date('2023-01-30') --gets value of yesterday
),

	today as(
		select
			cast(user_id as text) as user_id, --casting this as text becasue it is numberic in events table
			date(cast(event_time as timestamp)) as dates_active
		from events
		where 
					-- casting event_time becasue it is string in data source. Getting date value of today
				date(cast(event_time as timestamp)) = date('2023-01-31') 
					--to avoid null values
				and user_id is not null
		group by user_id, date(cast(event_time as timestamp))
	)

	--columns from yesterday will be null because there is no data
select 
	coalesce(t.user_id, y.user_id) as user_id,
	
		--add different cases to array
	case when y.dates_active is null 
			then array[t.dates_active]
		 when t.dates_active is null 
		 	then y.dates_active
		 else array[t.dates_active] || y.dates_active
	end as dates_actives,
	
		--t.dates_active might not be there because they might not exists yet. Adding 1 day to y.date becasue it will be null and we want everything to be same date
	coalesce(t.dates_active, y.date + interval '1 day') as date

from today t
	full outer join yesterday y
	on t.user_id = y.user_id
;

----------------------------Generate Series: Working with Binary-------------------------------------

--7. Generate series: How do we turn this into date list. The leftmost bit is gonna be the first value
  select * from generate_series (date('2023-01-01'), date('2023-01-31'), interval '1 day')

  
--8. We see if the series_date is in date_active. If it is, then we create bit value
 with users as(
 	select * from users_cumulated 
		where date = date('2023-01-31')
 ),
 
	 series as(
	 	  select * from generate_series (date('2023-01-01'), date('2023-01-31'), interval '1 day') 
	 	  		as series_date
	 ),
	 
	 place_holder_ints as (
		 select	
		 	case when
		 			-- below array will generate a bit (boolean similar) if the series date is in there
		 		dates_active @> array [date(series_date)]
		 		then 	
		 	 		  --Creating date_list_int . Get the number of days between current date which is 2023-01-31 and series date
		 			  -- the POW() is using power of 2 to convert into BITS like 1001001
		 			  -- if they are active today, the date difference will be 0, which will result 2 to the power 32 and convert date into integer values. it is a hack
		 	     cast(pow(2, 32 - (date - date(series_date))) as bigint)
		 	 	else 0
		 	 end as placeholder_int_value, 
		 	 
		 	 *
		 
		 from users cross join series
    )
  
 select 	
 		user_id,
 			--sum(placeholder_int_value),
 		cast(cast(sum(placeholder_int_value) as bigint) as bit(32)),
 			--how many days in a month the users was active
 		bit_count(cast(cast(sum(placeholder_int_value) as bigint) as bit(32))) > 0 as dim_is_monthly_active,
 			--how many days in a week the users was active. Without BIT_COUNT()
 			--bitwise &. Works like and gate
 			--it is taking 1 only for last 7 days and throwing into AND GATE because we don't care if they were active 8 days ago
 			--weekly active users will be in monthly active but not the other way around
 		bit_count(cast('11111110000000000000000000000000' as bit(32)) &
 		  cast(cast(sum(placeholder_int_value) as bigint) as bit(32)) ) > 0 as dim_is_weekly_active,
 		    --Daily active users. Just replace the 1's to single 1
 		bit_count(cast('10000000000000000000000000000000' as bit(32)) &
 		  cast(cast(sum(placeholder_int_value) as bigint) as bit(32)) ) > 0 as dim_is_daily_active 
 		
from place_holder_ints
group by user_id
  
  
  ;
  
  
  
  
  
  
  
  
  
  
  
  
  
  
  
  
  
  