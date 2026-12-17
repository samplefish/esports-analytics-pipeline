-- The same sets, one row per player per set (each set appears twice: once from each side).
-- Per-player questions ("how many sets has X won?", "X's record vs Y") become a simple
-- GROUP BY on this shape instead of checking the winner and loser columns every time.

select
    set_id,
    event_id,
    tournament_id,
    played_at,
    winner_player_id                                    as player_id,
    loser_player_id                                     as opponent_id,
    true                                                as is_win,
    winner_games                                        as games_won,
    loser_games                                         as games_lost
from {{ ref('int_singles_sets') }}

union all

select
    set_id,
    event_id,
    tournament_id,
    played_at,
    loser_player_id,
    winner_player_id,
    false,
    loser_games,
    winner_games
from {{ ref('int_singles_sets') }}
