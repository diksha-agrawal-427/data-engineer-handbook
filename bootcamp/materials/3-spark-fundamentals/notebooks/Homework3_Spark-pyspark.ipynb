{
 "cells": [
  {
   "cell_type": "code",
   "execution_count": 1,
   "id": "df35d461-f828-4be4-86be-b4e568b6245e",
   "metadata": {
    "jp-MarkdownHeadingCollapsed": true
   },
   "outputs": [
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "25/09/25 04:21:27 WARN SparkSession: Using an existing Spark session; only runtime SQL configurations will take effect.\n"
     ]
    }
   ],
   "source": [
    "# Homework3_SparksFundamentals_pyspark\n",
    "\n",
    "from pyspark.sql import SparkSession\n",
    "from pyspark.sql.functions import avg, count, col, broadcast, desc\n",
    "\n",
    "# Create Spark session\n",
    "spark = SparkSession.builder.appName(\"SparkFundamentalsWeek\").getOrCreate()"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 2,
   "id": "63f3b6c5-fbfb-457d-be93-39760a50c6c2",
   "metadata": {
    "jp-MarkdownHeadingCollapsed": true
   },
   "outputs": [],
   "source": [
    "# 1. Disable automatic broadcast join\n",
    "spark.conf.set(\"spark.sql.autoBroadcastJoinThreshold\", \"-1\")\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 3,
   "id": "abc85fb6-7642-4510-9ffe-5b7259ae186d",
   "metadata": {},
   "outputs": [
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "                                                                                "
     ]
    }
   ],
   "source": [
    "# 2. Read in the tables \n",
    "match_details = spark.read.option(\"header\",\"true\").csv(\"/home/iceberg/data/match_details.csv\")\n",
    "matches = spark.read.option(\"header\",\"true\").csv(\"/home/iceberg/data/matches.csv\")\n",
    "medal_matches_players = spark.read.option(\"header\",\"true\").csv(\"/home/iceberg/data/medals_matches_players.csv\")\n",
    "medals = spark.read.option(\"header\",\"true\").csv(\"/home/iceberg/data/medals.csv\")\n",
    "maps = spark.read.option(\"header\",\"true\").csv(\"/home/iceberg/data/maps.csv\")"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 4,
   "id": "b4aa0691-6a86-4be2-bdfc-fa3513947f12",
   "metadata": {},
   "outputs": [
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "25/09/25 04:21:34 WARN SparkStringUtils: Truncated the string representation of a plan since it was too large. This behavior can be adjusted by setting 'spark.sql.debug.maxToStringFields'.\n"
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "== Physical Plan ==\n",
      "AdaptiveSparkPlan isFinalPlan=false\n",
      "+- Project [match_id#17, player_gamertag#18, previous_spartan_rank#19, spartan_rank#20, previous_total_xp#21, total_xp#22, previous_csr_tier#23, previous_csr_designation#24, previous_csr#25, previous_csr_percent_to_next_tier#26, previous_csr_rank#27, current_csr_tier#28, current_csr_designation#29, current_csr#30, current_csr_percent_to_next_tier#31, current_csr_rank#32, player_rank_on_team#33, player_finished#34, player_average_life#35, player_total_kills#36, player_total_headshots#37, player_total_weapon_damage#38, player_total_shots_landed#39, player_total_melee_kills#40, ... 23 more fields]\n",
      "   +- SortMergeJoin [match_id#17, player_gamertag#18], [match_id#143, player_gamertag#144], LeftOuter\n",
      "      :- Sort [match_id#17 ASC NULLS FIRST, player_gamertag#18 ASC NULLS FIRST], false, 0\n",
      "      :  +- Exchange hashpartitioning(match_id#17, player_gamertag#18, 200), ENSURE_REQUIREMENTS, [plan_id=163]\n",
      "      :     +- Project [match_id#17, player_gamertag#18, previous_spartan_rank#19, spartan_rank#20, previous_total_xp#21, total_xp#22, previous_csr_tier#23, previous_csr_designation#24, previous_csr#25, previous_csr_percent_to_next_tier#26, previous_csr_rank#27, current_csr_tier#28, current_csr_designation#29, current_csr#30, current_csr_percent_to_next_tier#31, current_csr_rank#32, player_rank_on_team#33, player_finished#34, player_average_life#35, player_total_kills#36, player_total_headshots#37, player_total_weapon_damage#38, player_total_shots_landed#39, player_total_melee_kills#40, ... 21 more fields]\n",
      "      :        +- SortMergeJoin [match_id#17], [match_id#106], Inner\n",
      "      :           :- Sort [match_id#17 ASC NULLS FIRST], false, 0\n",
      "      :           :  +- Exchange hashpartitioning(match_id#17, 200), REPARTITION_BY_NUM, [plan_id=155]\n",
      "      :           :     +- Filter isnotnull(match_id#17)\n",
      "      :           :        +- FileScan csv [match_id#17,player_gamertag#18,previous_spartan_rank#19,spartan_rank#20,previous_total_xp#21,total_xp#22,previous_csr_tier#23,previous_csr_designation#24,previous_csr#25,previous_csr_percent_to_next_tier#26,previous_csr_rank#27,current_csr_tier#28,current_csr_designation#29,current_csr#30,current_csr_percent_to_next_tier#31,current_csr_rank#32,player_rank_on_team#33,player_finished#34,player_average_life#35,player_total_kills#36,player_total_headshots#37,player_total_weapon_damage#38,player_total_shots_landed#39,player_total_melee_kills#40,... 12 more fields] Batched: false, DataFilters: [isnotnull(match_id#17)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/match_details.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id)], ReadSchema: struct<match_id:string,player_gamertag:string,previous_spartan_rank:string,spartan_rank:string,pr...\n",
      "      :           +- Sort [match_id#106 ASC NULLS FIRST], false, 0\n",
      "      :              +- Exchange hashpartitioning(match_id#106, 200), REPARTITION_BY_NUM, [plan_id=156]\n",
      "      :                 +- Filter isnotnull(match_id#106)\n",
      "      :                    +- FileScan csv [match_id#106,mapid#107,is_team_game#108,playlist_id#109,game_variant_id#110,is_match_over#111,completion_date#112,match_duration#113,game_mode#114,map_variant_id#115] Batched: false, DataFilters: [isnotnull(match_id#106)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/matches.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id)], ReadSchema: struct<match_id:string,mapid:string,is_team_game:string,playlist_id:string,game_variant_id:string...\n",
      "      +- Sort [match_id#143 ASC NULLS FIRST, player_gamertag#144 ASC NULLS FIRST], false, 0\n",
      "         +- Exchange hashpartitioning(match_id#143, player_gamertag#144, 200), REPARTITION_BY_NUM, [plan_id=164]\n",
      "            +- Filter (isnotnull(match_id#143) AND isnotnull(player_gamertag#144))\n",
      "               +- FileScan csv [match_id#143,player_gamertag#144,medal_id#145,count#146] Batched: false, DataFilters: [isnotnull(match_id#143), isnotnull(player_gamertag#144)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/medals_matches_players.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id), IsNotNull(player_gamertag)], ReadSchema: struct<match_id:string,player_gamertag:string,medal_id:string,count:string>\n",
      "\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "[Stage 10:==================================================>   (188 + 9) / 200]"
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "|            match_id|player_gamertag|previous_spartan_rank|spartan_rank|previous_total_xp|total_xp|previous_csr_tier|previous_csr_designation|previous_csr|previous_csr_percent_to_next_tier|previous_csr_rank|current_csr_tier|current_csr_designation|current_csr|current_csr_percent_to_next_tier|current_csr_rank|player_rank_on_team|player_finished|player_average_life|player_total_kills|player_total_headshots|player_total_weapon_damage|player_total_shots_landed|player_total_melee_kills|player_total_melee_damage|player_total_assassinations|player_total_ground_pound_kills|player_total_shoulder_bash_kills|player_total_grenade_damage|player_total_power_weapon_damage|player_total_power_weapon_grabs|player_total_deaths|player_total_assists|player_total_grenade_kills|did_win|team_id|               mapid|is_team_game|         playlist_id|     game_variant_id|is_match_over|     completion_date|match_duration|game_mode|      map_variant_id|  medal_id|count|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|3261908037|   13|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|2078758684|    2|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|2763748638|    1|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|3710519250|    1|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...| 824733727|    2|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "                                                                                "
     ]
    }
   ],
   "source": [
    "# 3. Bucket match_details, matches, and medals_matches_players on match_id (simulate here with repartitioning)\n",
    "num_buckets = 16\n",
    "match_details_b = match_details.repartition(num_buckets, \"match_id\")\n",
    "matches_b = matches.repartition(num_buckets, \"match_id\")\n",
    "medal_matches_players_b = medal_matches_players.repartition(num_buckets, \"match_id\")\n",
    "\n",
    "# Join match_details, matches, and medals_matches_players on match_id\n",
    "bucketedjoined_df = match_details_b.join(\n",
    "    matches_b, \"match_id\"\n",
    ").join(\n",
    "    medal_matches_players_b, [\"match_id\", \"player_gamertag\"], \"left\"\n",
    ")\n",
    "\n",
    "bucketedjoined_df.explain()\n",
    "bucketedjoined_df.show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 5,
   "id": "e6fb6819-3ccc-4613-97aa-05d786ad3919",
   "metadata": {
    "jp-MarkdownHeadingCollapsed": true
   },
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "== Physical Plan ==\n",
      "AdaptiveSparkPlan isFinalPlan=false\n",
      "+- BroadcastHashJoin [medal_id#145], [medal_id#168], LeftOuter, BuildRight, false\n",
      "   :- Project [match_id#17, player_gamertag#18, previous_spartan_rank#19, spartan_rank#20, previous_total_xp#21, total_xp#22, previous_csr_tier#23, previous_csr_designation#24, previous_csr#25, previous_csr_percent_to_next_tier#26, previous_csr_rank#27, current_csr_tier#28, current_csr_designation#29, current_csr#30, current_csr_percent_to_next_tier#31, current_csr_rank#32, player_rank_on_team#33, player_finished#34, player_average_life#35, player_total_kills#36, player_total_headshots#37, player_total_weapon_damage#38, player_total_shots_landed#39, player_total_melee_kills#40, ... 23 more fields]\n",
      "   :  +- SortMergeJoin [match_id#17, player_gamertag#18], [match_id#143, player_gamertag#144], LeftOuter\n",
      "   :     :- Sort [match_id#17 ASC NULLS FIRST, player_gamertag#18 ASC NULLS FIRST], false, 0\n",
      "   :     :  +- Exchange hashpartitioning(match_id#17, player_gamertag#18, 200), ENSURE_REQUIREMENTS, [plan_id=602]\n",
      "   :     :     +- Project [match_id#17, player_gamertag#18, previous_spartan_rank#19, spartan_rank#20, previous_total_xp#21, total_xp#22, previous_csr_tier#23, previous_csr_designation#24, previous_csr#25, previous_csr_percent_to_next_tier#26, previous_csr_rank#27, current_csr_tier#28, current_csr_designation#29, current_csr#30, current_csr_percent_to_next_tier#31, current_csr_rank#32, player_rank_on_team#33, player_finished#34, player_average_life#35, player_total_kills#36, player_total_headshots#37, player_total_weapon_damage#38, player_total_shots_landed#39, player_total_melee_kills#40, ... 21 more fields]\n",
      "   :     :        +- SortMergeJoin [match_id#17], [match_id#106], Inner\n",
      "   :     :           :- Sort [match_id#17 ASC NULLS FIRST], false, 0\n",
      "   :     :           :  +- Exchange hashpartitioning(match_id#17, 200), REPARTITION_BY_NUM, [plan_id=594]\n",
      "   :     :           :     +- Filter isnotnull(match_id#17)\n",
      "   :     :           :        +- FileScan csv [match_id#17,player_gamertag#18,previous_spartan_rank#19,spartan_rank#20,previous_total_xp#21,total_xp#22,previous_csr_tier#23,previous_csr_designation#24,previous_csr#25,previous_csr_percent_to_next_tier#26,previous_csr_rank#27,current_csr_tier#28,current_csr_designation#29,current_csr#30,current_csr_percent_to_next_tier#31,current_csr_rank#32,player_rank_on_team#33,player_finished#34,player_average_life#35,player_total_kills#36,player_total_headshots#37,player_total_weapon_damage#38,player_total_shots_landed#39,player_total_melee_kills#40,... 12 more fields] Batched: false, DataFilters: [isnotnull(match_id#17)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/match_details.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id)], ReadSchema: struct<match_id:string,player_gamertag:string,previous_spartan_rank:string,spartan_rank:string,pr...\n",
      "   :     :           +- Sort [match_id#106 ASC NULLS FIRST], false, 0\n",
      "   :     :              +- Exchange hashpartitioning(match_id#106, 200), REPARTITION_BY_NUM, [plan_id=595]\n",
      "   :     :                 +- Filter isnotnull(match_id#106)\n",
      "   :     :                    +- FileScan csv [match_id#106,mapid#107,is_team_game#108,playlist_id#109,game_variant_id#110,is_match_over#111,completion_date#112,match_duration#113,game_mode#114,map_variant_id#115] Batched: false, DataFilters: [isnotnull(match_id#106)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/matches.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id)], ReadSchema: struct<match_id:string,mapid:string,is_team_game:string,playlist_id:string,game_variant_id:string...\n",
      "   :     +- Sort [match_id#143 ASC NULLS FIRST, player_gamertag#144 ASC NULLS FIRST], false, 0\n",
      "   :        +- Exchange hashpartitioning(match_id#143, player_gamertag#144, 200), REPARTITION_BY_NUM, [plan_id=603]\n",
      "   :           +- Filter (isnotnull(match_id#143) AND isnotnull(player_gamertag#144))\n",
      "   :              +- FileScan csv [match_id#143,player_gamertag#144,medal_id#145,count#146] Batched: false, DataFilters: [isnotnull(match_id#143), isnotnull(player_gamertag#144)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/medals_matches_players.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id), IsNotNull(player_gamertag)], ReadSchema: struct<match_id:string,player_gamertag:string,medal_id:string,count:string>\n",
      "   +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false]),false), [plan_id=609]\n",
      "      +- Filter isnotnull(medal_id#168)\n",
      "         +- FileScan csv [medal_id#168,sprite_uri#169,sprite_left#170,sprite_top#171,sprite_sheet_width#172,sprite_sheet_height#173,sprite_width#174,sprite_height#175,classification#176,description#177,name#178,difficulty#179] Batched: false, DataFilters: [isnotnull(medal_id#168)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/medals.csv], PartitionFilters: [], PushedFilters: [IsNotNull(medal_id)], ReadSchema: struct<medal_id:string,sprite_uri:string,sprite_left:string,sprite_top:string,sprite_sheet_width:...\n",
      "\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "[Stage 22:====================================================> (193 + 7) / 200]"
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+----------+--------------------+-----------+----------+------------------+-------------------+------------+-------------+-----------------+--------------------+-----------+----------+\n",
      "|            match_id|player_gamertag|previous_spartan_rank|spartan_rank|previous_total_xp|total_xp|previous_csr_tier|previous_csr_designation|previous_csr|previous_csr_percent_to_next_tier|previous_csr_rank|current_csr_tier|current_csr_designation|current_csr|current_csr_percent_to_next_tier|current_csr_rank|player_rank_on_team|player_finished|player_average_life|player_total_kills|player_total_headshots|player_total_weapon_damage|player_total_shots_landed|player_total_melee_kills|player_total_melee_damage|player_total_assassinations|player_total_ground_pound_kills|player_total_shoulder_bash_kills|player_total_grenade_damage|player_total_power_weapon_damage|player_total_power_weapon_grabs|player_total_deaths|player_total_assists|player_total_grenade_kills|did_win|team_id|               mapid|is_team_game|         playlist_id|     game_variant_id|is_match_over|     completion_date|match_duration|game_mode|      map_variant_id|  medal_id|count|  medal_id|          sprite_uri|sprite_left|sprite_top|sprite_sheet_width|sprite_sheet_height|sprite_width|sprite_height|   classification|         description|       name|difficulty|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+----------+--------------------+-----------+----------+------------------+-------------------+------------+-------------+-----------------+--------------------+-----------+----------+\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|3261908037|   13|3261908037|https://content.h...|        375|       525|                74|                 74|        1125|          899|WeaponProficiency|Kill an opponent ...|   Headshot|        60|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|2078758684|    2|2078758684|https://content.h...|        450|       300|                74|                 74|        1125|          899|        MultiKill|Kill 2 opponents ...|Double Kill|        45|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|2763748638|    1|2763748638|https://content.h...|          0|       600|                74|                 74|        1125|          899|        MultiKill|Kill 3 opponents ...|Triple Kill|        40|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|3710519250|    1|3710519250|https://content.h...|        525|       750|                74|                 74|        1125|          899|        MultiKill|Kill 4 opponents ...|   Overkill|        35|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...| 824733727|    2| 824733727|https://content.h...|        975|       450|                74|                 74|        1125|          899|            Style|Distract an oppon...|Distraction|       150|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+----------+--------------------+-----------+----------+------------------+-------------------+------------+-------------+-----------------+--------------------+-----------+----------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "                                                                                "
     ]
    }
   ],
   "source": [
    "# 4. Explicitly broadcast JOIN medals and maps\n",
    "medals_b = broadcast(medals)\n",
    "maps_b = broadcast(maps)\n",
    "\n",
    "# JOIN medals explicitly broadcasted\n",
    "medals_df_b = bucketedjoined_df.join(medals_b, bucketedjoined_df[\"medal_id\"] == medals_b[\"medal_id\"], \"left\")\n",
    "\n",
    "\n",
    "medals_df_b.explain()\n",
    "medals_df_b.show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 6,
   "id": "0813652b-f1ac-4098-b7dd-562ab9baa3d7",
   "metadata": {},
   "outputs": [
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "== Physical Plan ==\n",
      "AdaptiveSparkPlan isFinalPlan=false\n",
      "+- BroadcastHashJoin [mapid#107], [mapid#209], LeftOuter, BuildRight, false\n",
      "   :- BroadcastHashJoin [medal_id#145], [medal_id#168], LeftOuter, BuildRight, false\n",
      "   :  :- Project [match_id#17, player_gamertag#18, previous_spartan_rank#19, spartan_rank#20, previous_total_xp#21, total_xp#22, previous_csr_tier#23, previous_csr_designation#24, previous_csr#25, previous_csr_percent_to_next_tier#26, previous_csr_rank#27, current_csr_tier#28, current_csr_designation#29, current_csr#30, current_csr_percent_to_next_tier#31, current_csr_rank#32, player_rank_on_team#33, player_finished#34, player_average_life#35, player_total_kills#36, player_total_headshots#37, player_total_weapon_damage#38, player_total_shots_landed#39, player_total_melee_kills#40, ... 23 more fields]\n",
      "   :  :  +- SortMergeJoin [match_id#17, player_gamertag#18], [match_id#143, player_gamertag#144], LeftOuter\n",
      "   :  :     :- Sort [match_id#17 ASC NULLS FIRST, player_gamertag#18 ASC NULLS FIRST], false, 0\n",
      "   :  :     :  +- Exchange hashpartitioning(match_id#17, player_gamertag#18, 200), ENSURE_REQUIREMENTS, [plan_id=1227]\n",
      "   :  :     :     +- Project [match_id#17, player_gamertag#18, previous_spartan_rank#19, spartan_rank#20, previous_total_xp#21, total_xp#22, previous_csr_tier#23, previous_csr_designation#24, previous_csr#25, previous_csr_percent_to_next_tier#26, previous_csr_rank#27, current_csr_tier#28, current_csr_designation#29, current_csr#30, current_csr_percent_to_next_tier#31, current_csr_rank#32, player_rank_on_team#33, player_finished#34, player_average_life#35, player_total_kills#36, player_total_headshots#37, player_total_weapon_damage#38, player_total_shots_landed#39, player_total_melee_kills#40, ... 21 more fields]\n",
      "   :  :     :        +- SortMergeJoin [match_id#17], [match_id#106], Inner\n",
      "   :  :     :           :- Sort [match_id#17 ASC NULLS FIRST], false, 0\n",
      "   :  :     :           :  +- Exchange hashpartitioning(match_id#17, 200), REPARTITION_BY_NUM, [plan_id=1219]\n",
      "   :  :     :           :     +- Filter isnotnull(match_id#17)\n",
      "   :  :     :           :        +- FileScan csv [match_id#17,player_gamertag#18,previous_spartan_rank#19,spartan_rank#20,previous_total_xp#21,total_xp#22,previous_csr_tier#23,previous_csr_designation#24,previous_csr#25,previous_csr_percent_to_next_tier#26,previous_csr_rank#27,current_csr_tier#28,current_csr_designation#29,current_csr#30,current_csr_percent_to_next_tier#31,current_csr_rank#32,player_rank_on_team#33,player_finished#34,player_average_life#35,player_total_kills#36,player_total_headshots#37,player_total_weapon_damage#38,player_total_shots_landed#39,player_total_melee_kills#40,... 12 more fields] Batched: false, DataFilters: [isnotnull(match_id#17)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/match_details.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id)], ReadSchema: struct<match_id:string,player_gamertag:string,previous_spartan_rank:string,spartan_rank:string,pr...\n",
      "   :  :     :           +- Sort [match_id#106 ASC NULLS FIRST], false, 0\n",
      "   :  :     :              +- Exchange hashpartitioning(match_id#106, 200), REPARTITION_BY_NUM, [plan_id=1220]\n",
      "   :  :     :                 +- Filter isnotnull(match_id#106)\n",
      "   :  :     :                    +- FileScan csv [match_id#106,mapid#107,is_team_game#108,playlist_id#109,game_variant_id#110,is_match_over#111,completion_date#112,match_duration#113,game_mode#114,map_variant_id#115] Batched: false, DataFilters: [isnotnull(match_id#106)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/matches.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id)], ReadSchema: struct<match_id:string,mapid:string,is_team_game:string,playlist_id:string,game_variant_id:string...\n",
      "   :  :     +- Sort [match_id#143 ASC NULLS FIRST, player_gamertag#144 ASC NULLS FIRST], false, 0\n",
      "   :  :        +- Exchange hashpartitioning(match_id#143, player_gamertag#144, 200), REPARTITION_BY_NUM, [plan_id=1228]\n",
      "   :  :           +- Filter (isnotnull(match_id#143) AND isnotnull(player_gamertag#144))\n",
      "   :  :              +- FileScan csv [match_id#143,player_gamertag#144,medal_id#145,count#146] Batched: false, DataFilters: [isnotnull(match_id#143), isnotnull(player_gamertag#144)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/medals_matches_players.csv], PartitionFilters: [], PushedFilters: [IsNotNull(match_id), IsNotNull(player_gamertag)], ReadSchema: struct<match_id:string,player_gamertag:string,medal_id:string,count:string>\n",
      "   :  +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false]),false), [plan_id=1234]\n",
      "   :     +- Filter isnotnull(medal_id#168)\n",
      "   :        +- FileScan csv [medal_id#168,sprite_uri#169,sprite_left#170,sprite_top#171,sprite_sheet_width#172,sprite_sheet_height#173,sprite_width#174,sprite_height#175,classification#176,description#177,name#178,difficulty#179] Batched: false, DataFilters: [isnotnull(medal_id#168)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/medals.csv], PartitionFilters: [], PushedFilters: [IsNotNull(medal_id)], ReadSchema: struct<medal_id:string,sprite_uri:string,sprite_left:string,sprite_top:string,sprite_sheet_width:...\n",
      "   +- BroadcastExchange HashedRelationBroadcastMode(List(input[0, string, false]),false), [plan_id=1237]\n",
      "      +- Filter isnotnull(mapid#209)\n",
      "         +- FileScan csv [mapid#209,name#210,description#211] Batched: false, DataFilters: [isnotnull(mapid#209)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/iceberg/data/maps.csv], PartitionFilters: [], PushedFilters: [IsNotNull(mapid)], ReadSchema: struct<mapid:string,name:string,description:string>\n",
      "\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "[Stage 35:===================================================>  (189 + 8) / 200]"
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+----------+--------------------+-----------+----------+------------------+-------------------+------------+-------------+-----------------+--------------------+-----------+----------+--------------------+----+--------------------+\n",
      "|            match_id|player_gamertag|previous_spartan_rank|spartan_rank|previous_total_xp|total_xp|previous_csr_tier|previous_csr_designation|previous_csr|previous_csr_percent_to_next_tier|previous_csr_rank|current_csr_tier|current_csr_designation|current_csr|current_csr_percent_to_next_tier|current_csr_rank|player_rank_on_team|player_finished|player_average_life|player_total_kills|player_total_headshots|player_total_weapon_damage|player_total_shots_landed|player_total_melee_kills|player_total_melee_damage|player_total_assassinations|player_total_ground_pound_kills|player_total_shoulder_bash_kills|player_total_grenade_damage|player_total_power_weapon_damage|player_total_power_weapon_grabs|player_total_deaths|player_total_assists|player_total_grenade_kills|did_win|team_id|               mapid|is_team_game|         playlist_id|     game_variant_id|is_match_over|     completion_date|match_duration|game_mode|      map_variant_id|  medal_id|count|  medal_id|          sprite_uri|sprite_left|sprite_top|sprite_sheet_width|sprite_sheet_height|sprite_width|sprite_height|   classification|         description|       name|difficulty|               mapid|name|         description|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+----------+--------------------+-----------+----------+------------------+-------------------+------------+-------------+-----------------+--------------------+-----------+----------+--------------------+----+--------------------+\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|3261908037|   13|3261908037|https://content.h...|        375|       525|                74|                 74|        1125|          899|WeaponProficiency|Kill an opponent ...|   Headshot|        60|cd844200-f206-11e...|Eden|Only now - years ...|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|2078758684|    2|2078758684|https://content.h...|        450|       300|                74|                 74|        1125|          899|        MultiKill|Kill 2 opponents ...|Double Kill|        45|cd844200-f206-11e...|Eden|Only now - years ...|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|2763748638|    1|2763748638|https://content.h...|          0|       600|                74|                 74|        1125|          899|        MultiKill|Kill 3 opponents ...|Triple Kill|        40|cd844200-f206-11e...|Eden|Only now - years ...|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...|3710519250|    1|3710519250|https://content.h...|        525|       750|                74|                 74|        1125|          899|        MultiKill|Kill 4 opponents ...|   Overkill|        35|cd844200-f206-11e...|Eden|Only now - years ...|\n",
      "|00595f68-ff27-48f...|Indigo Ferocity|                   46|          46|           698969|  700341|                1|                       6|        1583|                                0|             NULL|               1|                      6|       1608|                               0|            NULL|                  1|          false|      PT24.6483613S|                13|                    13|         538.3333358764648|                       21|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                  9|                   3|                         0|      1|      1|cd844200-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-03 00:00:...|          NULL|     NULL|47117469-8cc9-4aa...| 824733727|    2| 824733727|https://content.h...|        975|       450|                74|                 74|        1125|          899|            Style|Distract an oppon...|Distraction|       150|cd844200-f206-11e...|Eden|Only now - years ...|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+----------+--------------------+-----------+----------+------------------+-------------------+------------+-------------+-----------------+--------------------+-----------+----------+--------------------+----+--------------------+\n",
      "only showing top 5 rows\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "                                                                                "
     ]
    }
   ],
   "source": [
    "# JOIN maps explicitly broadcasted (if available)\n",
    "maps_df_b = medals_df_b.join(maps_b, medals_df_b[\"mapid\"] == maps_b[\"mapid\"], \"left\")\n",
    "\n",
    "maps_df_b.explain()\n",
    "maps_df_b.show(5)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 7,
   "id": "1c1887ac-22bf-497c-b6ae-0d46797f74a3",
   "metadata": {},
   "outputs": [
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "                                                                                "
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+---------------+---------+\n",
      "|player_gamertag|avg_kills|\n",
      "+---------------+---------+\n",
      "|   gimpinator14|    109.0|\n",
      "|  I Johann117 I|     96.0|\n",
      "|BudgetLegendary|     83.0|\n",
      "|      GsFurreal|     75.0|\n",
      "|   Sexy is Back|     73.0|\n",
      "|   killerguy789|     68.0|\n",
      "|THC GUILTYSPARK|     67.0|\n",
      "|    HisLattice1|     66.0|\n",
      "|PrimePromethean|     66.0|\n",
      "|     taurenmonk|     64.0|\n",
      "+---------------+---------+\n",
      "only showing top 10 rows\n",
      "\n",
      "+--------------------+------------+\n",
      "|         playlist_id|games_played|\n",
      "+--------------------+------------+\n",
      "|f72e0ef0-7c4a-430...|        9350|\n",
      "|2323b76a-db98-4e0...|        3244|\n",
      "|892189e9-d712-4bd...|        2159|\n",
      "|c98949ae-60a8-43d...|        1984|\n",
      "|b50c4dc2-6c86-4d7...|        1462|\n",
      "|0e39ead4-383b-445...|         909|\n",
      "|f27a65eb-2d11-496...|         701|\n",
      "|d0766624-dbd7-453...|         643|\n",
      "|0bcf2be1-3168-4e4...|         564|\n",
      "|780cc101-005c-4fc...|         527|\n",
      "+--------------------+------------+\n",
      "only showing top 10 rows\n",
      "\n",
      "+--------------------+------------+\n",
      "|               mapid|games_played|\n",
      "+--------------------+------------+\n",
      "|c7edbf0f-f206-11e...|        8587|\n",
      "|cdb934b0-f206-11e...|        1489|\n",
      "|c74c9d0f-f206-11e...|        1461|\n",
      "|cb914b9e-f206-11e...|        1088|\n",
      "|c7805740-f206-11e...|        1052|\n",
      "|ce1dc2de-f206-11e...|        1036|\n",
      "|caacb800-f206-11e...|         996|\n",
      "|cdee4e70-f206-11e...|         982|\n",
      "|cebd854f-f206-11e...|         971|\n",
      "|cd844200-f206-11e...|         915|\n",
      "+--------------------+------------+\n",
      "only showing top 10 rows\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "[Stage 70:===============================================>      (175 + 8) / 200]"
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+--------------+\n",
      "|               mapid|killing_sprees|\n",
      "+--------------------+--------------+\n",
      "|c7edbf0f-f206-11e...|          6553|\n",
      "|c74c9d0f-f206-11e...|          4317|\n",
      "|c7805740-f206-11e...|          2611|\n",
      "|cdb934b0-f206-11e...|          1991|\n",
      "|ce1dc2de-f206-11e...|          1751|\n",
      "|cb914b9e-f206-11e...|          1733|\n",
      "|caacb800-f206-11e...|          1654|\n",
      "|cebd854f-f206-11e...|          1646|\n",
      "|cd844200-f206-11e...|          1544|\n",
      "|cdee4e70-f206-11e...|          1540|\n",
      "+--------------------+--------------+\n",
      "only showing top 10 rows\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "                                                                                "
     ]
    }
   ],
   "source": [
    "# 5. Aggregations\n",
    "\n",
    "# A. Player with the most kills per game\n",
    "most_kills_per_game = (\n",
    "    match_details_b.groupBy(\"player_gamertag\")\n",
    "    .agg(avg(\"player_total_kills\").alias(\"avg_kills\"))\n",
    "    .orderBy(desc(\"avg_kills\"))\n",
    ")\n",
    "\n",
    "# B. Playlist played the most\n",
    "most_playlist = (\n",
    "    matches_b.groupBy(\"playlist_id\")\n",
    "    .agg(count(\"*\").alias(\"games_played\"))\n",
    "    .orderBy(desc(\"games_played\"))\n",
    ")\n",
    "\n",
    "# C. Map played the most\n",
    "most_map = (\n",
    "    matches_b.groupBy(\"mapid\")\n",
    "    .agg(count(\"*\").alias(\"games_played\"))\n",
    "    .orderBy(desc(\"games_played\"))\n",
    ")\n",
    "\n",
    "# D. Map where players get most Killing Spree medals\n",
    "killing_spree_id = medals.filter(col(\"classification\") == \"KillingSpree\").select(\"medal_id\").first()[\"medal_id\"]\n",
    "\n",
    "killing_spree_map = (\n",
    "    bucketedjoined_df.filter(col(\"medal_id\") == killing_spree_id)\n",
    "    .groupBy(\"mapid\")\n",
    "    .agg(count(\"*\").alias(\"killing_sprees\"))\n",
    "    .orderBy(desc(\"killing_sprees\"))\n",
    ")\n",
    "\n",
    "# Print top players with the most kills per game\n",
    "most_kills_per_game.show(10)\n",
    "\n",
    "# Print the most played playlists\n",
    "most_playlist.show(10)\n",
    "\n",
    "# Print the most played maps\n",
    "most_map.show(10)\n",
    "\n",
    "# Print maps with the most Killing Spree medals awarded\n",
    "killing_spree_map.show(10)"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 8,
   "id": "48163ab4-7072-4363-b8c9-3b60b8ba57d6",
   "metadata": {},
   "outputs": [
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "25/09/25 04:22:22 WARN MemoryManager: Total allocation exceeds 95.00% (1,020,054,720 bytes) of heap memory\n",
      "Scaling row group sizes to 95.00% for 8 writers\n",
      "25/09/25 04:22:24 WARN MemoryManager: Total allocation exceeds 95.00% (1,020,054,720 bytes) of heap memory\n",
      "Scaling row group sizes to 95.00% for 8 writers\n",
      "25/09/25 04:22:49 WARN MemoryManager: Total allocation exceeds 95.00% (1,020,054,720 bytes) of heap memory\n",
      "Scaling row group sizes to 95.00% for 8 writers\n",
      "                                                                                "
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "|            match_id|player_gamertag|previous_spartan_rank|spartan_rank|previous_total_xp|total_xp|previous_csr_tier|previous_csr_designation|previous_csr|previous_csr_percent_to_next_tier|previous_csr_rank|current_csr_tier|current_csr_designation|current_csr|current_csr_percent_to_next_tier|current_csr_rank|player_rank_on_team|player_finished|player_average_life|player_total_kills|player_total_headshots|player_total_weapon_damage|player_total_shots_landed|player_total_melee_kills|player_total_melee_damage|player_total_assassinations|player_total_ground_pound_kills|player_total_shoulder_bash_kills|player_total_grenade_damage|player_total_power_weapon_damage|player_total_power_weapon_grabs|player_total_deaths|player_total_assists|player_total_grenade_kills|did_win|team_id|               mapid|is_team_game|         playlist_id|     game_variant_id|is_match_over|     completion_date|match_duration|game_mode|      map_variant_id|  medal_id|count|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|2782465081|    1|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|2078758684|    4|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|3261908037|   11|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|3400287617|    1|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|2838259753|    1|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|2763748638|    2|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|2287626681|    2|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...| 285057226|    1|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|2315448068|    2|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...| 250435527|    1|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|1792284502|    1|\n",
      "|ed8fadf4-b8e0-48b...|      Pitty FTW|                   29|          29|           310395|  312466|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  4|          false|      PT21.7995075S|                24|                    12|        2870.1823687553406|                      222|                       3|        217.4190026205033|                          0|                              0|                               0|          357.0308609008789|                               0|                              0|                 19|                  12|                         5|      1|      0|cc040aa1-f206-11e...|        true|0504ca3c-de41-48f...|b0df8938-0fb6-42e...|         true|2016-02-24 00:00:...|          NULL|     NULL|1f6291cc-8795-4a8...|1080468863|    1|\n",
      "|061ac6aa-cf8b-4e7...| halo homicidal|                   15|          15|            79628|   80788|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  8|          false|      PT34.3880159S|                 6|                     3|        1047.3322505950928|                      113|                       1|        92.49999809265137|                          0|                              0|                               0|           314.685791015625|               8.146467208862305|                              1|                 17|                   4|                         1|      0|      0|c7805740-f206-11e...|        true|0bcf2be1-3168-4e4...|b45854a7-e6e1-4a9...|         true|2015-12-03 00:00:...|          NULL|     NULL|a72c6f2e-9972-4a2...|3565443938|    8|\n",
      "|061ac6aa-cf8b-4e7...| halo homicidal|                   15|          15|            79628|   80788|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  8|          false|      PT34.3880159S|                 6|                     3|        1047.3322505950928|                      113|                       1|        92.49999809265137|                          0|                              0|                               0|           314.685791015625|               8.146467208862305|                              1|                 17|                   4|                         1|      0|      0|c7805740-f206-11e...|        true|0bcf2be1-3168-4e4...|b45854a7-e6e1-4a9...|         true|2015-12-03 00:00:...|          NULL|     NULL|a72c6f2e-9972-4a2...|1080468863|    1|\n",
      "|061ac6aa-cf8b-4e7...| halo homicidal|                   15|          15|            79628|   80788|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  8|          false|      PT34.3880159S|                 6|                     3|        1047.3322505950928|                      113|                       1|        92.49999809265137|                          0|                              0|                               0|           314.685791015625|               8.146467208862305|                              1|                 17|                   4|                         1|      0|      0|c7805740-f206-11e...|        true|0bcf2be1-3168-4e4...|b45854a7-e6e1-4a9...|         true|2015-12-03 00:00:...|          NULL|     NULL|a72c6f2e-9972-4a2...| 285057226|    1|\n",
      "|061ac6aa-cf8b-4e7...| halo homicidal|                   15|          15|            79628|   80788|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  8|          false|      PT34.3880159S|                 6|                     3|        1047.3322505950928|                      113|                       1|        92.49999809265137|                          0|                              0|                               0|           314.685791015625|               8.146467208862305|                              1|                 17|                   4|                         1|      0|      0|c7805740-f206-11e...|        true|0bcf2be1-3168-4e4...|b45854a7-e6e1-4a9...|         true|2015-12-03 00:00:...|          NULL|     NULL|a72c6f2e-9972-4a2...|2105198095|    4|\n",
      "|061ac6aa-cf8b-4e7...| halo homicidal|                   15|          15|            79628|   80788|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  8|          false|      PT34.3880159S|                 6|                     3|        1047.3322505950928|                      113|                       1|        92.49999809265137|                          0|                              0|                               0|           314.685791015625|               8.146467208862305|                              1|                 17|                   4|                         1|      0|      0|c7805740-f206-11e...|        true|0bcf2be1-3168-4e4...|b45854a7-e6e1-4a9...|         true|2015-12-03 00:00:...|          NULL|     NULL|a72c6f2e-9972-4a2...|2916014239|    1|\n",
      "|061ac6aa-cf8b-4e7...| halo homicidal|                   15|          15|            79628|   80788|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  8|          false|      PT34.3880159S|                 6|                     3|        1047.3322505950928|                      113|                       1|        92.49999809265137|                          0|                              0|                               0|           314.685791015625|               8.146467208862305|                              1|                 17|                   4|                         1|      0|      0|c7805740-f206-11e...|        true|0bcf2be1-3168-4e4...|b45854a7-e6e1-4a9...|         true|2015-12-03 00:00:...|          NULL|     NULL|a72c6f2e-9972-4a2...|3261908037|    2|\n",
      "|061ac6aa-cf8b-4e7...| halo homicidal|                   15|          15|            79628|   80788|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                  8|          false|      PT34.3880159S|                 6|                     3|        1047.3322505950928|                      113|                       1|        92.49999809265137|                          0|                              0|                               0|           314.685791015625|               8.146467208862305|                              1|                 17|                   4|                         1|      0|      0|c7805740-f206-11e...|        true|0bcf2be1-3168-4e4...|b45854a7-e6e1-4a9...|         true|2015-12-03 00:00:...|          NULL|     NULL|a72c6f2e-9972-4a2...|2287626681|    1|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL| 848240062|    4|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "only showing top 20 rows\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "[Stage 115:==================================================>  (191 + 8) / 200]"
     ]
    },
    {
     "name": "stdout",
     "output_type": "stream",
     "text": [
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "|            match_id|player_gamertag|previous_spartan_rank|spartan_rank|previous_total_xp|total_xp|previous_csr_tier|previous_csr_designation|previous_csr|previous_csr_percent_to_next_tier|previous_csr_rank|current_csr_tier|current_csr_designation|current_csr|current_csr_percent_to_next_tier|current_csr_rank|player_rank_on_team|player_finished|player_average_life|player_total_kills|player_total_headshots|player_total_weapon_damage|player_total_shots_landed|player_total_melee_kills|player_total_melee_damage|player_total_assassinations|player_total_ground_pound_kills|player_total_shoulder_bash_kills|player_total_grenade_damage|player_total_power_weapon_damage|player_total_power_weapon_grabs|player_total_deaths|player_total_assists|player_total_grenade_kills|did_win|team_id|               mapid|is_team_game|         playlist_id|     game_variant_id|is_match_over|     completion_date|match_duration|game_mode|      map_variant_id|  medal_id|count|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "|0283978d-1695-40d...| SmoothAsEggs53|                   14|          14|            73128|   73972|                1|                       6|        1656|                                0|             NULL|               1|                      6|       1672|                               0|            NULL|                  2|          false|      PT18.0918058S|                13|                    13|         666.6666793823242|                       27|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                 11|                   4|                         0|      1|      1|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-09 00:00:...|          NULL|     NULL|fc2a4fb8-913a-4a1...|3261908037|   13|\n",
      "|0283978d-1695-40d...| SmoothAsEggs53|                   14|          14|            73128|   73972|                1|                       6|        1656|                                0|             NULL|               1|                      6|       1672|                               0|            NULL|                  2|          false|      PT18.0918058S|                13|                    13|         666.6666793823242|                       27|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                 11|                   4|                         0|      1|      1|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-09 00:00:...|          NULL|     NULL|fc2a4fb8-913a-4a1...|2078758684|    2|\n",
      "|0283978d-1695-40d...| SmoothAsEggs53|                   14|          14|            73128|   73972|                1|                       6|        1656|                                0|             NULL|               1|                      6|       1672|                               0|            NULL|                  2|          false|      PT18.0918058S|                13|                    13|         666.6666793823242|                       27|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                 11|                   4|                         0|      1|      1|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-09 00:00:...|          NULL|     NULL|fc2a4fb8-913a-4a1...|2763748638|    1|\n",
      "|0283978d-1695-40d...| SmoothAsEggs53|                   14|          14|            73128|   73972|                1|                       6|        1656|                                0|             NULL|               1|                      6|       1672|                               0|            NULL|                  2|          false|      PT18.0918058S|                13|                    13|         666.6666793823242|                       27|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                 11|                   4|                         0|      1|      1|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-09 00:00:...|          NULL|     NULL|fc2a4fb8-913a-4a1...| 824733727|    3|\n",
      "|0283978d-1695-40d...| SmoothAsEggs53|                   14|          14|            73128|   73972|                1|                       6|        1656|                                0|             NULL|               1|                      6|       1672|                               0|            NULL|                  2|          false|      PT18.0918058S|                13|                    13|         666.6666793823242|                       27|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                 11|                   4|                         0|      1|      1|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-09 00:00:...|          NULL|     NULL|fc2a4fb8-913a-4a1...|3710519250|    1|\n",
      "|0283978d-1695-40d...| SmoothAsEggs53|                   14|          14|            73128|   73972|                1|                       6|        1656|                                0|             NULL|               1|                      6|       1672|                               0|            NULL|                  2|          false|      PT18.0918058S|                13|                    13|         666.6666793823242|                       27|                       0|                        0|                          0|                              0|                               0|                          0|                               0|                              0|                 11|                   4|                         0|      1|      1|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-11-09 00:00:...|          NULL|     NULL|fc2a4fb8-913a-4a1...|2782465081|    2|\n",
      "|05de5ec3-947e-436...| knightcrawlerr|                   37|          37|           466769|  467626|                1|                       6|        1572|                                0|             NULL|               1|                      6|       1563|                               0|            NULL|                  6|          false|      PT17.5603952S|                11|                    11|           541.03271484375|                       18|                       0|                       45|                          0|                              0|                               0|                          0|                               0|                              0|                 12|                   2|                         0|      0|      0|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-12-14 00:00:...|          NULL|     NULL|da110708-68f4-4d4...|3261908037|   11|\n",
      "|05de5ec3-947e-436...| knightcrawlerr|                   37|          37|           466769|  467626|                1|                       6|        1572|                                0|             NULL|               1|                      6|       1563|                               0|            NULL|                  6|          false|      PT17.5603952S|                11|                    11|           541.03271484375|                       18|                       0|                       45|                          0|                              0|                               0|                          0|                               0|                              0|                 12|                   2|                         0|      0|      0|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-12-14 00:00:...|          NULL|     NULL|da110708-68f4-4d4...|2078758684|    2|\n",
      "|05de5ec3-947e-436...| knightcrawlerr|                   37|          37|           466769|  467626|                1|                       6|        1572|                                0|             NULL|               1|                      6|       1563|                               0|            NULL|                  6|          false|      PT17.5603952S|                11|                    11|           541.03271484375|                       18|                       0|                       45|                          0|                              0|                               0|                          0|                               0|                              0|                 12|                   2|                         0|      0|      0|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-12-14 00:00:...|          NULL|     NULL|da110708-68f4-4d4...|2782465081|    1|\n",
      "|05de5ec3-947e-436...| knightcrawlerr|                   37|          37|           466769|  467626|                1|                       6|        1572|                                0|             NULL|               1|                      6|       1563|                               0|            NULL|                  6|          false|      PT17.5603952S|                11|                    11|           541.03271484375|                       18|                       0|                       45|                          0|                              0|                               0|                          0|                               0|                              0|                 12|                   2|                         0|      0|      0|c74c9d0f-f206-11e...|        true|f27a65eb-2d11-496...|257a305e-4dd3-41f...|         true|2015-12-14 00:00:...|          NULL|     NULL|da110708-68f4-4d4...| 824733727|    1|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL| 848240062|    4|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL|4204396686|    1|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL|3001183151|    1|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL| 352859864|    1|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL|2108880282|    1|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL|3824002610|    1|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL|3676723563|    4|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL| 515648662|    2|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL|2078758684|    3|\n",
      "|09c84726-04bb-4b4...|        JrOoD47|                   16|          16|            91725|   93903|             NULL|                    NULL|        NULL|                             NULL|             NULL|            NULL|                   NULL|       NULL|                            NULL|            NULL|                 10|          false|      PT56.5319324S|                25|                     4|        3592.4995546340942|                      170|                       2|        297.3281021118164|                          0|                              0|                               0|         143.50901794433594|               608.4471435546875|                              5|                 14|                   3|                         1|      0|      0|c74c9d0f-f206-11e...|        true|0bcf2be1-3168-4e4...|65f033d2-1303-474...|         true|2015-11-26 00:00:...|          NULL|     NULL|                NULL| 281002471|    1|\n",
      "+--------------------+---------------+---------------------+------------+-----------------+--------+-----------------+------------------------+------------+---------------------------------+-----------------+----------------+-----------------------+-----------+--------------------------------+----------------+-------------------+---------------+-------------------+------------------+----------------------+--------------------------+-------------------------+------------------------+-------------------------+---------------------------+-------------------------------+--------------------------------+---------------------------+--------------------------------+-------------------------------+-------------------+--------------------+--------------------------+-------+-------+--------------------+------------+--------------------+--------------------+-------------+--------------------+--------------+---------+--------------------+----------+-----+\n",
      "only showing top 20 rows\n",
      "\n"
     ]
    },
    {
     "name": "stderr",
     "output_type": "stream",
     "text": [
      "                                                                                "
     ]
    }
   ],
   "source": [
    "# 6. sortWithinPartitions Examples\n",
    "\n",
    "# Sort by playlist_id (low cardinality)\n",
    "sorted_by_playlist = bucketedjoined_df.sortWithinPartitions(\"playlist_id\")\n",
    "\n",
    "# Sort by map_id (also low cardinality)\n",
    "sorted_by_map = bucketedjoined_df.sortWithinPartitions(\"mapid\")\n",
    "\n",
    "#write sorted files to compare the data size\n",
    "sorted_by_playlist.write.mode(\"overwrite\").parquet(\"/home/iceberg/data/sorted_by_playlist\")\n",
    "sorted_by_map.write.mode(\"overwrite\").parquet(\"/home/iceberg/data/sorted_by_map\")\n",
    "\n",
    "sorted_by_playlist.show()\n",
    "sorted_by_map.show()\n"
   ]
  },
  {
   "cell_type": "code",
   "execution_count": 9,
   "id": "849e902e-a77c-476e-9f92-61f35796dce6",
   "metadata": {},
   "outputs": [],
   "source": [
    "# Stop Spark session\n",
    "#spark.stop()"
   ]
  }
 ],
 "metadata": {
  "kernelspec": {
   "display_name": "Python 3 (ipykernel)",
   "language": "python",
   "name": "python3"
  },
  "language_info": {
   "codemirror_mode": {
    "name": "ipython",
    "version": 3
   },
   "file_extension": ".py",
   "mimetype": "text/x-python",
   "name": "python",
   "nbconvert_exporter": "python",
   "pygments_lexer": "ipython3",
   "version": "3.10.16"
  }
 },
 "nbformat": 4,
 "nbformat_minor": 5
}
