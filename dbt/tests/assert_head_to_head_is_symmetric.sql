-- A singular test: a query that should return no rows. Any row it returns is a failure.
-- If A beat B 3 times, then B lost to A 3 times. A mismatch means sets were counted
-- from one side only.

select a.head_to_head_id
from {{ ref('fct_head_to_head') }} as a
left join {{ ref('fct_head_to_head') }} as b
    on a.player_id = b.opponent_id
   and a.opponent_id = b.player_id
where b.player_id is null
   or a.sets_won <> b.sets_lost
   or a.sets_played <> b.sets_played
