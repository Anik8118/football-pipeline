select
    competition_code,
    season,
    stage,
    type,
    position,
    team_id,
    played_games,
    won,
    draw,
    lost,
    points,
    goals_for,
    goals_against,
    goal_difference,
    form
from {{ source('raw', 'standings') }}
