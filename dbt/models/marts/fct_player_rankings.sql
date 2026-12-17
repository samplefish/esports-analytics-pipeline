-- One row per player: current Elo, record and results, and their rank.
-- Ranked by Elo, but only among players with enough history (vars ranking_min_sets and
-- ranking_min_events), because a rating built on three sets says little.
-- Everyone gets a row; unranked players have rank = null.

with latest_rating as (
    select player_id, rating_after as elo_rating
    from {{ ref('fct_elo_history') }}
    qualify row_number() over (partition by player_id order by player_set_number desc) = 1
),

set_stats as (
    select
        player_id,
        max(rating_after)                               as peak_elo_rating,
        count(*)                                        as sets_played,
        count_if(is_win)                                as sets_won,
        count(distinct event_id)                        as events_played,
        min(played_at)                                  as first_played_at,
        max(played_at)                                  as last_played_at,
        -- Wins Elo gave less than a 1-in-3 chance: a simple "giant killer" stat.
        count_if(is_win and win_probability < 0.33)     as upset_wins
    from {{ ref('fct_elo_history') }}
    group by player_id
),

placements as (
    -- Final placements in counting events (includes events where all their sets were DQs).
    select
        en.player_id,
        min(en.placement)                               as best_placement,
        count_if(en.placement <= 8)                     as top_8_finishes,
        count_if(en.placement = 1)                      as event_wins
    from {{ ref('stg_startgg__entrants') }} as en
    join {{ ref('int_singles_events') }} as ev on en.event_id = ev.event_id
    where en.participant_count = 1
    group by en.player_id
),

combined as (
    select
        s.player_id,
        p.gamer_tag,
        p.sponsor_prefix,
        round(r.elo_rating, 1)                          as elo_rating,
        round(s.peak_elo_rating, 1)                     as peak_elo_rating,
        s.sets_played,
        s.sets_won,
        s.sets_played - s.sets_won                      as sets_lost,
        round(s.sets_won / s.sets_played, 3)            as set_win_rate,
        s.events_played,
        s.upset_wins,
        pl.best_placement,
        coalesce(pl.top_8_finishes, 0)                  as top_8_finishes,
        coalesce(pl.event_wins, 0)                      as event_wins,
        s.first_played_at,
        s.last_played_at,
        s.sets_played >= {{ var('ranking_min_sets') }}
            and s.events_played >= {{ var('ranking_min_events') }} as is_ranked
    from set_stats as s
    join latest_rating as r on s.player_id = r.player_id
    left join placements as pl on s.player_id = pl.player_id
    left join {{ ref('stg_startgg__players') }} as p on s.player_id = p.player_id
)

select
    -- rank(): ties share a rank and the next one is skipped (1, 2, 2, 4), as in sports tables.
    case when is_ranked then rank() over (partition by is_ranked order by elo_rating desc) end as elo_rank,
    *
from combined
