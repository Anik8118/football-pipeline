/*
mart_league_table — league table recomputed from finished matches only.
Cross-check against raw.standings (the API's published table): points,
W/D/L and goals must agree once all matches for the season are loaded.
Position is ranked by points, then goal difference, then goals for.
*/
with team_matches as (
    select
        competition_code,
        season,
        home_team_id as team_id,
        case
            when home_score > away_score then 1 else 0
        end as won,
        case
            when home_score = away_score then 1 else 0
        end as drawn,
        case
            when home_score < away_score then 1 else 0
        end as lost,
        home_score as goals_for,
        away_score as goals_against
    from {{ ref('stg_matches') }}
    where status = 'FINISHED'

    union all

    select
        competition_code,
        season,
        away_team_id as team_id,
        case
            when away_score > home_score then 1 else 0
        end as won,
        case
            when away_score = home_score then 1 else 0
        end as drawn,
        case
            when away_score < home_score then 1 else 0
        end as lost,
        away_score as goals_for,
        home_score as goals_against
    from {{ ref('stg_matches') }}
    where status = 'FINISHED'
),

aggregated as (
    select
        competition_code,
        season,
        team_id,
        count(*) as played,
        sum(won) as won,
        sum(drawn) as drawn,
        sum(lost) as lost,
        sum(goals_for) as goals_for,
        sum(goals_against) as goals_against,
        sum(goals_for) - sum(goals_against) as goal_difference,
        sum(won) * 3 + sum(drawn) as points
    from team_matches
    group by competition_code, season, team_id
)

select
    a.competition_code,
    a.season,
    t.team_name,
    a.team_id,
    a.played,
    a.won,
    a.drawn,
    a.lost,
    a.goals_for,
    a.goals_against,
    a.goal_difference,
    a.points,
    rank() over (
        partition by a.competition_code, a.season
        order by a.points desc, a.goal_difference desc, a.goals_for desc
    ) as position
from aggregated as a
join {{ ref('stg_teams') }} as t
    on t.team_id = a.team_id
