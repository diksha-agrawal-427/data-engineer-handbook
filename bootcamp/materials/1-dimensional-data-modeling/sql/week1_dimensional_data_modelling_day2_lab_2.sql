------ Implementing SCD TYPE2 with Incremental loading-----

--1. You get changed records and unchnaged records
with last_season_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season = 2021
),
	
	--some of the scd is never gonna chnage. Ex: Micheal Jordan 1997 and cam back in 2001. THe record has ended, it's not gonna chnage
	historical_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season < 2021
	),

	this_season_data as(
	select * from players
	where current_season = 2022
	)
	
select ts.player_name,
		ts.scoring_class, ts.is_active,
		ls.scoring_class, ls.is_active
from  this_season_data ts --this is a left join because some users might be new and not have a record
left join last_season_scd ls 
on ts.player_name = ls.player_name


--2. We are tracking unchanged_records
with last_season_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season = 2021
),
	
	--some of the scd is never gonna chnage. Ex: Micheal Jordan 1997 and cam back in 2001. THe record has ended, it's not gonna chnage
	historical_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season < 2021
	),

	this_season_data as(
	select * from players
	where current_season = 2022
	),
	
	unchanged_records as (
	select ts.player_name,
		ts.scoring_class, 
		ts.is_active,
		ls.start_season,
		ts.current_season as end_season
	from  this_season_data ts --join chnages here
	join last_season_scd ls 
	on ts.player_name = ls.player_name
	where ts.scoring_class = ls.scoring_class
	and ts.is_active = ls.is_active
	)
	
select * from unchanged_records

--3. Now we have unchanged and chnaged records

--> creating a type
/*create type scd_type as (
		scoring_class scoring_class,
		is_active boolean,
		start_season integer,
		end_season integer);
*/

--> creating the logic

with last_season_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season = 2021
),
	
	--some of the scd is never gonna chnage. Ex: Micheal Jordan 1997 and cam back in 2001. THe record has ended, it's not gonna chnage
	historical_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season < 2021
	),

	this_season_data as(
	select * from players
	where current_season = 2022
	),
	
	unchanged_records as (
	select ts.player_name,
		ts.scoring_class, 
		ts.is_active,
		ls.start_season,
		ts.current_season as end_season
	from  this_season_data ts --join chnages here
	join last_season_scd ls 
	on ts.player_name = ls.player_name
	where ts.scoring_class = ls.scoring_class
	and ts.is_active = ls.is_active
	),
	
	-- chnaged records category: Records chnaged and Records closed
	changed_records as (
	select ts.player_name,
		unnest(
		array[
			row(
				ls.scoring_class,
				ls.is_active,
				ls.start_season,
				ls.end_season
			)::scd_type,
			
			row(
				ts.scoring_class,
				ts.is_active,
				ts.current_season,
				ts.current_season
			)::scd_type]
			)
	from  this_season_data ts --join chnages here
	left join last_season_scd ls 
	on ts.player_name = ls.player_name
	where (ts.scoring_class <> ls.scoring_class)
	or (ts.is_active <> ls.is_active)
	)
	
select * from changed_records --we have two records per player - old and new
;


--4. Getting out of the struct: Mkaing columns of strtuct
with last_season_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season = 2021
),
	
	--some of the scd is never gonna chnage. Ex: Micheal Jordan 1997 and cam back in 2001. THe record has ended, it's not gonna chnage
	historical_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season < 2021
	),

	this_season_data as(
	select * from players
	where current_season = 2022
	),
	
	unchanged_records as (
	select ts.player_name,
		ts.scoring_class, 
		ts.is_active,
		ls.start_season,
		ts.current_season as end_season
	from  this_season_data ts --join chnages here
	join last_season_scd ls 
	on ts.player_name = ls.player_name
	where ts.scoring_class = ls.scoring_class
	and ts.is_active = ls.is_active
	),
	
	-- chnaged records category: Records chnaged and Records closed
	changed_records as (
	select ts.player_name,
		unnest(
		array[
			row(
				ls.scoring_class,
				ls.is_active,
				ls.start_season,
				ls.end_season
			)::scd_type,
			
			row(
				ts.scoring_class,
				ts.is_active,
				ts.current_season,
				ts.current_season
			)::scd_type]
			) as records
	from  this_season_data ts --join chnages here
	left join last_season_scd ls 
	on ts.player_name = ls.player_name
	where (ts.scoring_class <> ls.scoring_class)
	or (ts.is_active <> ls.is_active)
	),
	
	--get out of the struct
	unnested_changed_records as (
		select player_name,
				(records::scd_type).scoring_class,
				(records::scd_type).is_active,
				(records::scd_type).start_season,
				(records::scd_type).end_season
		from changed_records
	)
	
select * from unnested_changed_records --we have two records per player - old and new
;


--5. Getting new records and evrything is unioned
with last_season_scd as(
	select * from players_scd
	where current_season = 2021
	and end_season = 2021
),
	
	--some of the scd is never gonna chnage. Ex: Micheal Jordan 1997 and cam back in 2001. THe record has ended, it's not gonna chnage
	historical_scd as(
	select 
	--added columns to avoid error in union
		player_name,
		scoring_class,
		is_active,
		start_season,
		end_season
	from players_scd
	where current_season = 2021
	and end_season < 2021
	),

	this_season_data as(
	select * from players
	where current_season = 2022
	),
	
	unchanged_records as (
	select ts.player_name,
		ts.scoring_class, 
		ts.is_active,
		ls.start_season,
		ts.current_season as end_season
	from  this_season_data ts --join chnages here
	join last_season_scd ls 
	on ts.player_name = ls.player_name
	where ts.scoring_class = ls.scoring_class
	and ts.is_active = ls.is_active
	),
	
	-- chnaged records category: Records chnaged and Records closed
	changed_records as (
	select ts.player_name,
		unnest(
		array[
			row(
				ls.scoring_class,
				ls.is_active,
				ls.start_season,
				ls.end_season
			)::scd_type,
			
			row(
				ts.scoring_class,
				ts.is_active,
				ts.current_season,
				ts.current_season
			)::scd_type]
			) as records
	from  this_season_data ts --join chnages here
	left join last_season_scd ls 
	on ts.player_name = ls.player_name
	where (ts.scoring_class <> ls.scoring_class)
	or (ts.is_active <> ls.is_active)
	),
	
	--get out of the struct
	unnested_changed_records as (
		select player_name,
				(records::scd_type).scoring_class,
				(records::scd_type).is_active,
				(records::scd_type).start_season,
				(records::scd_type).end_season
		from changed_records
	),
	
	--getting new records
	new_records as(
	select
		ts.player_name,
		ts.scoring_class,
		ts.is_active,
		ts.current_season as start_season,
		ts.current_season as end_season
	from this_season_data ts
	left join last_season_scd ls
	on ts.player_name = ls.player_name
	where ls.player_name is null
	)

select * from historical_scd
union all
select * from unchanged_records
union all
select * from unnested_changed_records
union all
select * from new_records --we have two records per player - old and new
;

/*
 * This is very powerful query which is processing only 2021 and 2022 data
 * The complex part is that you need to thinking how many different way the data can chnage
 * It is processing 20 times less
 * Assumption: is_active and scoring_class is never null
 * You can add more edge cases based on your assumption
 */