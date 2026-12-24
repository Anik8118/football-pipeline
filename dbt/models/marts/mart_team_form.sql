/*
mart_team_form — last-5-matches form per team, computed from match results
(finished matches only), NOT copied from raw.standings.form.

form is a comma-separated string of W/D/L, oldest first, most recent last
(e.g. 'W,W' for two straight wins). A team with no finished matches yet
gets null form and zeroed counts.
*/
with team_matches as (
    -- one row per team per finished match, from the home side
    select
        competition_code,
        season,
        utc_date,
        home_team_id as team_id,
        case
            when home_score > away_score then 'W'
            when home_score = away_score then 'D'
            else 'L'
        end as result,
        home_score as goals_for,
        away_score as goals_against,
        case
            when home_score > away_score then 3
            when home_score = away_score then 1
            else 0
        end as points
    from {{ ref('stg_matches') }}
    where status = 'FINISHED'

    union all

    -- same, from the away side
    select
        competition_code,
        season,
        utc_date,
        away_team_id as team_id,
        case
            when away_score > home_score then 'W'
            when away_score = home_score then 'D'
            else 'L'
        end as result,
        away_score as goals_for,
        home_score as goals_against,
        case
            when away_score > home_score then 3
            when away_score = home_score then 1
            else 0
        end as points
    from {{ ref('stg_matches') }}
    where status = 'FINISHED'
),

ranked as (
    select
        *,
        row_number() over (
            partition by team_id
            order by utc_date desc
        ) as rn
    from team_matches
),

last_five as (
    select * from ranked where rn <= 5
)

select
    t.team_id,
    t.team_name,
    coalesce(count(lf.result), 0) as matches_played,
    coalesce(sum(case when lf.result = 'W' then 1 else 0 end), 0) as wins,
    coalesce(sum(case when lf.result = 'D' then 1 else 0 end), 0) as draws,
    coalesce(sum(case when lf.result = 'L' then 1 else 0 end), 0) as losses,
    coalesce(sum(lf.goals_for), 0) as goals_for,
    coalesce(sum(lf.goals_against), 0) as goals_against,
    coalesce(sum(lf.points), 0) as points,
    string_agg(lf.result, ',' order by lf.utc_date) as form
from {{ ref('stg_teams') }} as t
left join last_five as lf
    on lf.team_id = t.team_id
group by t.team_id, t.team_name
