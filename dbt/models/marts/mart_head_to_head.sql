/*
mart_head_to_head — head-to-head record per pair of teams, from finished
matches only. team_a_id is always the lower team id, so each pair appears
once. Wins are counted from team A's perspective (team_a_wins) and team
B's (team_b_wins).
*/
with pairs as (
    select
        competition_code,
        season,
        least(home_team_id, away_team_id) as team_a_id,
        greatest(home_team_id, away_team_id) as team_b_id,
        case
            when home_team_id < away_team_id then home_score
            else away_score
        end as team_a_goals,
        case
            when home_team_id < away_team_id then away_score
            else home_score
        end as team_b_goals
    from {{ ref('stg_matches') }}
    where status = 'FINISHED'
)

select
    p.competition_code,
    p.season,
    p.team_a_id,
    ta.team_name as team_a_name,
    p.team_b_id,
    tb.team_name as team_b_name,
    count(*) as matches_played,
    sum(case when p.team_a_goals > p.team_b_goals then 1 else 0 end) as team_a_wins,
    sum(case when p.team_a_goals < p.team_b_goals then 1 else 0 end) as team_b_wins,
    sum(case when p.team_a_goals = p.team_b_goals then 1 else 0 end) as draws,
    sum(p.team_a_goals) as team_a_goals,
    sum(p.team_b_goals) as team_b_goals
from pairs as p
join {{ ref('stg_teams') }} as ta
    on ta.team_id = p.team_a_id
join {{ ref('stg_teams') }} as tb
    on tb.team_id = p.team_b_id
group by
    p.competition_code, p.season,
    p.team_a_id, ta.team_name,
    p.team_b_id, tb.team_name
