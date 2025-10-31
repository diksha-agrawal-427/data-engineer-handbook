/*
1. DDL for actors table: Create a DDL for an actors table with the following fields:

-> films: An array of struct with the following fields:
film: The name of the film.
votes: The number of votes the film received.
rating: The rating of the film.
filmid: A unique identifier for each film.

-> quality_class: This field represents an actor's performance quality, determined by the average rating of movies of their most recent year. It's categorized as follows:
star: Average rating > 8.
good: Average rating > 7 and ≤ 8.
average: Average rating > 6 and ≤ 7.
bad: Average rating ≤ 6.

-> is_active: A BOOLEAN field that indicates whether an actor is currently active in the film industry (i.e., making films this year).

2. Cumulative table generation query: Write a query that populates the actors table one year at a time.

*/



----------------------------------Solution to above questions-------------------------

--1. Creating an array of struct for FILMS

create type films_stats as (
		film text,
		filmid text,
		votes integer,
		rating real,
		year integer
		
);


--2. Creating quality_class field
create type quality_class as enum('star', 'good', 'average', 'bad');


--3. Creating actors table and adding boolean field for 'is_active' field

create table actors (
		actor text,
		actorid text,
		films films_stats[],
		quality_class quality_class,
		is_active boolean,
		current_year integer,
		primary key (actorid, current_year) --assumption: two actors can have same name. Hence, primary key is actorid and current_year
);


--4. Cumulative table generation query: Write a query that populates the actors table one year at a time.
insert into actors
with yesterday as(
		select * from actors
		where current_year = 1969
),
	today as (
		select 
			actor, 
			actorid,
			year,
			array_agg(row(film,
						filmid,
						votes,
						rating, year)::films_stats) as films,
			avg(rating) as avg_rating
		from actor_films
		where year = 1970
		group by 1,2,3
	)
	
select 
		coalesce(t.actor, y.actor) as actor,
		coalesce(t.actorid, y.actorid) as actorid,
		--adding films array
		case 
			when y.films is null then t.films
			when t.year is not null and y.films is not null
					then y.films || t.films
			else y.films
	 
		end as films,
	    -- Quality class logic
		case when t.year is not null then
			    CASE 
			        WHEN t.avg_rating > 8 THEN 'star'
			        WHEN t.avg_rating > 7 and t.avg_rating <=8 THEN 'good'  
			        WHEN t.avg_rating > 6 and t.avg_rating <=7 THEN 'average'
			        else 'bad'
			     end::quality_class
	        ELSE y.quality_class  
	    END AS quality_class,                  
    
	    --is_active logic
	    (t.actorid IS NOT NULL) AS is_active,
	    
		coalesce(t.year, y.current_year + 1) as current_year
		

from today t full outer join yesterday y
			on t.actorid = y.actorid
;

----------------------------------------------------------------------------------------------------------------
/*

3. DDL for actors_history_scd table: Create a DDL for an actors_history_scd table with the following features:

-> Implements type 2 dimension modeling (i.e., includes start_date and end_date fields).
-> Tracks quality_class and is_active status for each actor in the actors table.

4. Backfill query for actors_history_scd: Write a "backfill" query that can populate the entire actors_history_scd table in a single query.

*/

----------------------------------Solution to above two questions-------------------------
--Creating DDL for actors_history_scd

create table actors_history_scd (
	actorid text,
	actor text,
	quality_class quality_class,
	is_active boolean,
	start_date integer,
	end_date integer,
	current_year integer,
	primary key (actorid, start_date)

);

-- Implementing below two questions--
/*
3. DDL for actors_history_scd table: Create a DDL for an actors_history_scd table with the following features:

-> Implements type 2 dimension modeling (i.e., includes start_date and end_date fields).
-> Tracks quality_class and is_active status for each actor in the actors table.

4. Backfill query for actors_history_scd: Write a "backfill" query that can populate the entire actors_history_scd table in a single query.
*/

insert into actors_history_scd
with 
with_previous as (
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

with_indicators as (
select *,
		case 
			when quality_class <> previous_quality_class then 1 
		 	when is_active <> previous_is_active then 1 
		else 0 
		end as change_indicator
from with_previous
),

with_streaks as (
select *, 
		sum(change_indicator) over (partition by actorid order by current_year) as streak_identifier
from with_indicators
)

select actorid,
	   actor,
	   quality_class,
	   is_active,
	   min(current_year) as start_date,
	   max(current_year) as end_date,
	   2021 as current_year
from with_streaks
group by actorid, actor,  is_active, streak_identifier,quality_class
order by actorid, actor, streak_identifier
;


--Implementing below question--
/*
5. Incremental query for actors_history_scd: Write an "incremental" query that combines the previous year's SCD data with new incoming data from the actors table.
*/

--> creating a type for changed records

 create type scd_type2 as (
		quality_class quality_class,
		is_active boolean,
		start_date integer,
		end_date integer);


-->Implementing incremental query logic
with last_season_scd as(
	select * from actors_history_scd
	where start_date = 2021
	and end_date = 2021
),
	
	historical_scd as(
	select actorid,
			actor,
			quality_class,
			is_active,
			start_date,
			end_date
	from actors_history_scd
	where start_date = 2021
	and end_date < 2021
	),

	this_season_data as(
	select * from actors
	where current_year = 2022
	),
	
	unchanged_records as(
	select ts.actorid, 
			ts.actor,
			ts.quality_class, 
			ts.is_active,
			ls.start_date, 
			ts.current_year as end_date
	from  this_season_data ts 
	join last_season_scd ls 
	on ts.actorid = ls.actorid
	where ts.quality_class = ls.quality_class
	and ts.is_active = ls.is_active
	),
	
	changed_records as(
	select ts.actorid, 
			ts.actor,
			unnest(
			array[
					row(ls.quality_class, 
						ls.is_active,
						ls.start_date, 
						ls.end_date					
					)::scd_type2,
					
					row(ts.quality_class, 
						ts.is_active,
						ts.current_year, 
						ts.current_year	
					)::scd_type2
			]) as records
	from  this_season_data ts 
	left join last_season_scd ls 
	on ts.actorid = ls.actorid
	where (ts.quality_class <> ls.quality_class)
	or (ts.is_active <> ls.is_active)
	),

	--geting out of struct of changed_records
	unnested_changed_records as(
	select actorid,
		   actor,
		   (records::scd_type2).quality_class,
		   (records::scd_type2).is_active,
		   (records::scd_type2).start_date,
		   (records::scd_type2).end_date
	from changed_records	
	),
	
	new_records as(
	select
		ts.actorid,
		ts.actor,
		ts.quality_class,
		ts.is_active,
		ts.current_year as start_date,
		ts.current_year as end_date
	from this_season_data ts
	left join last_season_scd ls
	on ts.actorid = ls.actorid
	where ls.actorid is null
	)
	

select * from historical_scd
union all
select * from unchanged_records
union all
select * from unnested_changed_records
union all
select * from new_records --we have two records per player - old and new
;