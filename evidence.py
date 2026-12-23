"""Measure losses from trimming local lists to five, even with exact rescoring."""

from collections import Counter, defaultdict
from datetime import date
import json
from cluster import NODES, Cluster, exclusive
from engine import DAY_GROUP, windows
from benchmark import DAY


def evidence(c):
    observed = defaultdict(lambda: {i: Counter() for i in NODES})
    for i in NODES:
        for row in c[i].execute(DAY_GROUP):
            for g, d in windows(row["period"]).items():
                observed[g, d][i][row["aid"]] += row["hits"]
    result = {}
    for grain in ("daily", "weekly", "monthly"):
        stat = Counter()
        for (g, d), parts in observed.items():
            if g != grain:
                continue
            local = {i: sorted(p, key=lambda a: (-p[a], a)) for i, p in parts.items()}
            candidates = set(local[1][:5] + local[2][:5])
            total = parts[1] + parts[2]
            truth = sorted(total, key=lambda a: (-total[a], a))[:5]
            missing = set(truth) - candidates
            stat.update(
                dict(
                    windows=1,
                    positions=len(truth),
                    missing=len(missing),
                    incomplete=int(bool(missing)),
                    winner_lost=int(truth[0] in missing),
                )
            )
            if d == windows(date.fromisoformat(DAY))[g]:
                result[g + "_volume"] = {
                    i: [sum(p.values()), len(p)] for i, p in parts.items()
                }
            if g == "daily" and d in [date(2018, 1, 11), date(2018, 1, 19)]:
                a = truth[0]
                result[str(d)] = dict(
                    top5=[[v, total[v]] for v in truth],
                    local={
                        i: dict(
                            top5=ids[:5],
                            winner_hits=parts[i][a],
                            winner_position=ids.index(a) + 1 if a in ids else None,
                        )
                        for i, ids in local.items()
                    },
                )
        result[grain] = stat
    return result


if __name__ == "__main__":
    with exclusive():
        db = Cluster()
        db.recover()
        print(json.dumps(evidence(db), indent=2))
