-- Every rated set must appear exactly twice in the Elo history (winner and loser), and
-- every set in int_singles_sets must have been rated. Returns the sets that break this.

select s.set_id, count(e.set_id) as elo_rows
from {{ ref('int_singles_sets') }} as s
left join {{ ref('fct_elo_history') }} as e
    on s.set_id = e.set_id
group by s.set_id
having count(e.set_id) <> 2
