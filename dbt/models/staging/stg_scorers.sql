select
    competition_code,
    season,
    player_id,
    player_name,
    team_id,
    goals,
    assists,
    played_matches
from {{ source('raw', 'scorers') }}
