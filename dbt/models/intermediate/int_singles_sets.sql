-- Sets that were actually played, in counting events, translated from entrants to players.
-- This is the one place that decides "does this set count?"; Elo, head-to-head and rankings
-- all read from here so they always agree.

with sets as (
    select s.*, ev.tournament_id, ev.event_start_at
    from {{ ref('stg_startgg__sets') }} as s
    join {{ ref('int_singles_events') }} as ev
        on s.event_id = ev.event_id
),

entrants as (
    -- Singles only: an entrant must be exactly one person to map to one player.
    select entrant_id, player_id
    from {{ ref('stg_startgg__entrants') }}
    where participant_count = 1
      and player_id is not null
),

resolved as (
    select
        sets.*,
        e1.player_id                                    as player_1_id,
        e2.player_id                                    as player_2_id
    from sets
    left join entrants as e1 on sets.entrant_1_id = e1.entrant_id
    left join entrants as e2 on sets.entrant_2_id = e2.entrant_id
)

select
    set_id,
    event_id,
    tournament_id,
    -- Order of play, needed by Elo. completedAt is the best signal, but some events don't
    -- report times; falling back to the event start keeps those sets in, ordered by event.
    coalesce(completed_at, started_at, event_start_at) as played_at,
    case when winner_entrant_id = entrant_1_id then player_1_id else player_2_id end as winner_player_id,
    case when winner_entrant_id = entrant_1_id then player_2_id else player_1_id end as loser_player_id,
    case when winner_entrant_id = entrant_1_id then entrant_1_score else entrant_2_score end as winner_games,
    case when winner_entrant_id = entrant_1_id then entrant_2_score else entrant_1_score end as loser_games,
    round_number,
    round_name,
    phase_name,
    display_score
from resolved
where is_completed
  and not is_preview
  and slot_count = 2
  -- The recorded winner must be one of the two sides (guards against half-edited brackets).
  and winner_entrant_id in (entrant_1_id, entrant_2_id)
  -- Both sides resolve to a player, and not the same one (it happens with duplicate registrations).
  and player_1_id is not null
  and player_2_id is not null
  and player_1_id <> player_2_id
  -- A -1 score is a DQ: one side didn't show up. Nothing was played, so it shouldn't move
  -- anyone's rating or head-to-head. (Null scores are fine: some TOs only report the winner.)
  and coalesce(entrant_1_score, 0) >= 0
  and coalesce(entrant_2_score, 0) >= 0
