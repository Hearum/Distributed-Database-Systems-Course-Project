"""Recompute the operational tables, rejecting inconsistent acceptance logs."""

import json
from pathlib import Path
from statistics import median


def measured():
    def load(name):
        path = Path(__file__).resolve().parents[1] / "results" / "operations" / (name + ".json")
        return json.loads(path.read_text())

    base, ha, scale, crash, drops, migration = map(
        load, ["audit", "failover", "scale", "crash", "drop-base", "migration"]
    )
    assert (
        base["read_ids"] == 1_000_000
        and base["checked_positions"] == 695
        and not base["mismatches"]
    )
    assert load("returned") == base
    assert ha["acknowledged_write_survived"] and ha["write_after_promotion"]
    assert scale["update_checked"] and scale["unchanged"] and scale["rounds"] == 3
    moves = scale["steps"]
    assert [m["action"] for m in moves] == ["join", "drop"] * 3
    assert all(m["copies"] == moves[0]["copies"] for m in moves)
    scores, daily, other = [x["rows"] for x in moves[0]["copies"]]
    assert scores + daily + other == moves[0]["rows"] and (daily, other) == (117, 22)
    assert [(d["stage"], len(d["slots"])) for d in crash["interruptions"]] == [
        ("prepared", 2),
        ("one_committed", 3),
    ]
    assert all(d["audit"] == base and not d["prepared_remaining"] for d in crash["interruptions"])
    assert crash["after_rebuild"] == base and all(d["audit"] == base for d in drops)
    assert migration["post_audit"] == base and migration["identical"]
    start, cross, end = migration["steps"]
    assert start["copies"] == cross["copies"] == end["copies"]
    assert cross["before_dc"][1] != cross["after_dc"][1]
    assert [x["table"] for x in cross["copies"]] == [
        "users",
        "articles",
        "reads",
        "be_read",
        "media_config",
        "popular_rank",
    ]
    assert cross["copies"][2]["rows"] == base["reads_per_node"]["2"]
    data = {
        "haStop": f"{ha['stop_ms']:.2f}",
        "haRecovery": f"{ha['stop_to_verified_read_ms']:.2f}",
        "haGap": f"{ha['from_first_error_ms']:.2f}",
        "haErrors": str(ha["failed_reads"]),
        "movedRows": f"{scores + daily + other:,}",
        "movedScores": f"{scores:,}",
        "crossBytes": f"{sum(x['bytes'] for x in cross['copies']) / 1e6:.2f}",
        "crossRows": f"{sum(x['rows'] for x in cross['copies']):,}",
    }
    for name, series in (("expand", moves[::2]), ("drain", moves[1::2])):
        times = [x["through_gate_ms"] / 1000 for x in series]
        data[name + "Times"] = " & ".join(f"{v:.3f}" for v in times + [median(times)])
    for name, row in zip(
        ("removeBJ", "removeHK", "outbound", "transfer", "inbound"),
        [*drops, start, cross, end],
        strict=True,
    ):
        data[name] = f"{row['ms'] / 1000:.2f}"
    for name, suffix in (("userLocal", "local"), ("userRemote", "remote")):
        trial = load("user-" + suffix)
        assert trial["verified"] and trial["uid"] == 7 and not trial["audit"]["mismatches"]
        times = [x["ms"] for x in trial["events"] if not x["warmup"]]
        assert len(times) == 10 and all(x["reads"] == 107 for x in trial["events"])
        data[name] = " & ".join(f"{x:.2f}" for x in (min(times), median(times), max(times)))
    return data


if __name__ == "__main__":
    print(json.dumps(measured(), indent=2))
