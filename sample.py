"""Small synthetic fixture for a first run without the separately distributed course archive."""

import json
from datetime import datetime, timedelta, timezone
from dataset import DATA, HOME


def sample():
    if DATA != HOME / "data" or (DATA.exists() and any(DATA.iterdir())):
        raise ValueError(
            "Sample requires an empty, separate READLAB_HOME without READLAB_DATA"
        )
    DATA.mkdir(parents=True, exist_ok=True)
    names = [
        "Lake levels",
        "A new telescope",
        "Robot navigation",
        "Urban gardens",
        "Network delays",
        "Ocean currents",
        "Sensor design",
        "Night skies",
        "Solar storage",
        "Rail timetables",
    ]

    def store(name, rows):
        with (DATA / (name + ".dat")).open("w", encoding="utf8") as stream:
            for r in rows:
                print(json.dumps(r), file=stream)

    store(
        "user",
        [
            dict(
                id=f"u{u}",
                uid=str(u),
                name=f"user{u}",
                gender="",
                email="",
                phone="",
                dept="dept1",
                grade="1",
                language="en",
                region="Beijing" if u % 2 else "Hong Kong",
                role="reader",
                preferTags="",
                obtainedCredits="0",
                timestamp="1506328859000",
            )
            for u in range(20)
        ],
    )
    articles = []
    for a, title in enumerate(names):
        path = DATA / "articles" / f"article{a}"
        path.mkdir(parents=True)
        file = f"text_a{a}.txt"
        (path / file).write_text(
            f"{title}\n\nThis small fixture exercises the two database nodes. "
            "Use the course archive for the full text, images and videos."
        )
        articles.append(
            dict(
                id=f"a{a}",
                aid=str(a),
                title=title,
                category="science" if a % 2 == 0 else "technology",
                abstract=title,
                articleTags="",
                authors=f"author{a}",
                language="en",
                text=file,
                image="",
                video="",
                timestamp="1506000000000",
            )
        )
    store("article", articles)
    start = datetime(2017, 12, 18, 8, tzinfo=timezone(timedelta(hours=8)))
    events = []
    for i in range(1200):
        ts = int((start + timedelta(minutes=i * 30)).timestamp() * 1000)
        events.append(
            dict(
                id=f"r{i}",
                uid=str(i % 20),
                aid=str((i + i // 10) % 10),
                timestamp=str(ts),
                readTimeLength=str(i % 60),
                agreeOrNot=str(int(i % 2 == 0)),
                commentOrNot=str(int(i % 3 == 0)),
                shareOrNot=str(int(i % 5 == 0)),
                commentDetail="",
            )
        )
    store("read", events)
    (DATA / "manifest.json").write_text(
        json.dumps(dict(size="sample", reads=len(events)))
    )
