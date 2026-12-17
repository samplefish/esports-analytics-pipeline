# Body of a Unity Catalog Python function, created by dbt (see elo_ratings.yml).
# Databricks runs this text as the inside of a Python function whose parameters are the
# arguments declared in the YAML, so it ends with a top-level `return`.
#
# Why Python and not SQL: Elo is sequential. Each set's result depends on both players'
# ratings *after every earlier set*, and SQL works on whole sets of rows at once, not
# step by step. So the model collects all sets into one array, and this walks it in order.
#
# Elo in one line: the winner takes points from the loser, more when the win was unlikely.
#   expected = 1 / (1 + 10 ** ((loser_rating - winner_rating) / 400))   # winner's win chance
#   winner += K * (1 - expected);  loser -= K * (1 - expected)
# K is how far one result moves you: larger for new players so they find their level fast.

ratings = {}       # player id -> current rating
sets_played = {}   # player id -> sets played so far


def k_factor(player_id):
    return k_new if sets_played.get(player_id, 0) < new_player_sets else k_established


out = []
# Sort here, not just in SQL: collect_list doesn't promise an order. Ties on time (sets from
# events without timestamps) fall back to set id, so reruns always give the same ratings.
for s in sorted(sets, key=lambda s: (s["played_at"], s["set_id"])):
    w, l = s["winner_id"], s["loser_id"]
    w_before = ratings.get(w, initial_rating)
    l_before = ratings.get(l, initial_rating)
    expected = 1.0 / (1.0 + 10 ** ((l_before - w_before) / 400.0))
    w_after = w_before + k_factor(w) * (1.0 - expected)
    l_after = l_before - k_factor(l) * (1.0 - expected)
    ratings[w], ratings[l] = w_after, l_after
    sets_played[w] = sets_played.get(w, 0) + 1
    sets_played[l] = sets_played.get(l, 0) + 1
    out.append({
        "set_id": s["set_id"],
        "winner_id": w,
        "loser_id": l,
        "winner_rating_before": w_before,
        "loser_rating_before": l_before,
        "winner_rating_after": w_after,
        "loser_rating_after": l_after,
        "winner_win_probability": expected,
        "winner_set_number": sets_played[w],
        "loser_set_number": sets_played[l],
    })
return out
