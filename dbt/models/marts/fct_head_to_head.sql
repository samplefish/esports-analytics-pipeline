-- One row per (player, opponent) pair that has played, in both directions: A-vs-B and
-- B-vs-A are separate rows. That doubles the rows but means "show me X's matchups" is
-- one filter on player_id, which is what a dashboard needs.

with records as (
    select
        player_id,
        opponent_id,
        count(*)                                        as sets_played,
        count_if(is_win)                                as sets_won,
        count_if(not is_win)                            as sets_lost,
        sum(games_won)                                  as games_won,   -- null when no set had scores reported
        sum(games_lost)                                 as games_lost,
        min(played_at)                                  as first_played_at,
        max(played_at)                                  as last_played_at,
        -- Who won their most recent set: max_by picks is_win from the row with the latest played_at.
        max_by(is_win, struct(played_at, set_id))      as won_last_set
    from {{ ref('int_player_sets') }}
    group by player_id, opponent_id
)

select
    concat(r.player_id, '-', r.opponent_id)             as head_to_head_id,
    r.player_id,
    p.gamer_tag                                         as player_tag,
    r.opponent_id,
    o.gamer_tag                                         as opponent_tag,
    r.sets_played,
    r.sets_won,
    r.sets_lost,
    round(r.sets_won / r.sets_played, 3)                as set_win_rate,
    r.games_won,
    r.games_lost,
    r.first_played_at,
    r.last_played_at,
    r.won_last_set
from records as r
left join {{ ref('stg_startgg__players') }} as p on r.player_id = p.player_id
left join {{ ref('stg_startgg__players') }} as o on r.opponent_id = o.player_id
