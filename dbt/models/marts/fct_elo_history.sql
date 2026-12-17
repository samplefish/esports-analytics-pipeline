-- One row per player per rated set: their Elo before and after, and who they played.
-- A player's current rating is their latest row; plotting rating_after over played_at
-- gives their rating history.

with all_sets as (
    -- Every set into one array, passed to the function in one call: Elo needs the whole history.
    -- Fine at regional scale (tens of thousands of sets); it all fits in one Python process.
    select collect_list(named_struct(
        'played_at', played_at,
        'set_id', set_id,
        'winner_id', winner_player_id,
        'loser_id', loser_player_id
    )) as sets
    from {{ ref('int_singles_sets') }}
),

rated as (
    -- explode turns the returned array back into one row per set; `r.*` spreads its fields into columns.
    select r.*
    from all_sets
    lateral view explode(
        {{ function('elo_ratings') }}(
            sets,
            cast({{ var('elo_initial_rating') }} as double),
            cast({{ var('elo_k_new') }} as double),
            cast({{ var('elo_k_established') }} as double),
            {{ var('elo_new_player_sets') }}
        )
    ) exploded as r      -- LATERAL VIEW syntax: table alias, then column alias
),

both_sides as (
    select
        set_id,
        winner_id                                       as player_id,
        loser_id                                        as opponent_id,
        true                                            as is_win,
        winner_rating_before                            as rating_before,
        winner_rating_after                             as rating_after,
        loser_rating_before                             as opponent_rating_before,
        winner_win_probability                          as win_probability,
        winner_set_number                               as player_set_number
    from rated
    union all
    select
        set_id, loser_id, winner_id, false,
        loser_rating_before, loser_rating_after, winner_rating_before,
        1 - winner_win_probability,
        loser_set_number
    from rated
)

select
    concat(b.set_id, '-', b.player_id)                  as elo_history_id,
    b.player_id,
    b.opponent_id,
    b.set_id,
    s.event_id,
    s.tournament_id,
    s.played_at,
    b.is_win,
    round(b.rating_before, 1)                           as rating_before,
    round(b.rating_after, 1)                            as rating_after,
    round(b.rating_after - b.rating_before, 1)          as rating_change,
    round(b.opponent_rating_before, 1)                  as opponent_rating_before,
    -- Elo's prediction for this player before the set. Wins at low probability are upsets.
    round(b.win_probability, 3)                         as win_probability,
    b.player_set_number                                 -- 1 = their first rated set
from both_sides as b
join {{ ref('int_singles_sets') }} as s
    on b.set_id = s.set_id
