/*
mart_top_scorers — top scorers per competition/season, from raw.scorers.
Ranked by goals, then assists. Goals per match is included for context.
*/
select
    s.competition_code,
    s.season,
    s.player_id,
    s.player_name,
    s.team_id,
    t.team_name,
    s.goals,
    s.assists,
    s.played_matches,
    round(
        s.goals::numeric / nullif(s.played_matches, 0), 2
    ) as goals_per_match,
    rank() over (
        partition by s.competition_code, s.season
        order by s.goals desc, s.assists desc
    ) as scorer_rank
from {{ ref('stg_scorers') }} as s
join {{ ref('stg_teams') }} as t
    on t.team_id = s.team_id
