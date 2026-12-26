"""Typeset the paper and manual. Run on macOS with ReportLab installed."""

import argparse
import json
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase.pdfmetrics import registerFont, registerFontFamily, stringWidth
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.pdfgen import canvas
from reportlab.platypus import Paragraph

base = Path(__file__).resolve().parent
args = argparse.ArgumentParser()
args.add_argument("--team", type=Path)
args.add_argument("--output", type=Path, default=base.parent / "Report-and-Manual.pdf")
opt = args.parse_args()
team = json.loads(opt.team.read_text()) if opt.team else []
fontdir = Path("/System/Library/Fonts/Supplemental")
for f, file in {
    "Text": "Georgia",
    "Strong": "Georgia Bold",
    "Italic": "Georgia Italic",
    "Label": "Arial",
    "Bold": "Arial Bold",
    "Code": "Andale Mono",
    "CN": "Arial Unicode",
}.items():
    registerFont(TTFont(f, str(fontdir / (file + ".ttf"))))
registerFontFamily("Text", normal="Text", bold="Strong", italic="Italic", boldItalic="Strong")
registerFontFamily("Label", normal="Label", bold="Bold", italic="Label", boldItalic="Bold")
W, H = A4
m = 53
width = W - 2 * m
ink = "#172d2a"
green = "#145d50"
muted = "#526763"
rule = "#a4b9b2"
pale = "#edf4f0"
ochre = "#99491f"
cv = canvas.Canvas(str(opt.output), pagesize=A4)
cv.setTitle("ReadLab | Exact article rankings across regional databases")
cv.setAuthor(" and ".join(t[0] for t in team) if team else "ReadLab")
cv.setSubject("Distributed Database Systems, course project and system manual")


def col(s):
    return colors.HexColor(s)


def text(x, y, s, f="Label", size=10, c=ink, align="left"):
    cv.setFillColor(col(c))
    cv.setFont(f, size)
    {
        "left": cv.drawString,
        "center": cv.drawCentredString,
        "right": cv.drawRightString,
    }[align](x, y, str(s))


def line(x, y, xx, yy, color=rule, lw=0.6):
    cv.setStrokeColor(col(color))
    cv.setLineWidth(lw)
    cv.line(x, y, xx, yy)


def box(x, y, w, h, color=pale):
    cv.setFillColor(col(color))
    cv.rect(x, y, w, h, stroke=0, fill=1)


def gap(d):
    global y
    y -= d


def start(n, name, part="Implementation draft"):
    global y, number
    number = n
    cv.bookmarkPage("s" + str(n))
    cv.addOutlineEntry(name, "s" + str(n))
    text(m, H - 34, "TSINGHUA UNIVERSITY    /    COMPUTER SCIENCE", "Bold", 8.5, green)
    text(
        W - m,
        H - 34,
        "DISTRIBUTED DATABASE SYSTEMS     ·     FALL 2026",
        "Label",
        8.5,
        muted,
        "right",
    )
    line(m, H - 44, W - m, H - 44, green, 1)
    line(m, 44, W - m, 44)
    text(m, 28, "ReadLab     /     " + part, "Bold", 9, green)
    text(W - m, 28, f"{n:02d}    /    06", "Label", 9, muted, "right")
    y = H - 62
    if n > 1:
        text(m, y - 19, name, "Strong", 19, ink)
        gap(36)


def end():
    print(number, round(y, 1))
    cv.showPage()


def para(s, f="Text", size=10.65, ld=15.55, after=8, c=ink):
    global y
    par = Paragraph(
        s,
        ParagraphStyle(
            "p",
            fontName=f,
            fontSize=size,
            leading=ld,
            textColor=col(c),
            splitLongWords=0,
        ),
    )
    h = par.wrap(width, 1000)[1]
    par.drawOn(cv, m, y - h)
    y -= h + after


def sub(s):
    gap(5)
    text(m, y - 12, s, "Bold", 13.2, green)
    gap(20)


def cap(k, s):
    para(f"<b>{k}</b> &nbsp; {s}", "Label", 9.5, 12.6, 10, muted)


def table(headers, rows, spans, right=(), fs=10, step=21):
    global y
    gap(3)
    line(m, y, W - m, y, green, 1.15)
    for j, row in enumerate([headers] + rows):
        x = m
        for i, (v, span) in enumerate(zip(row, spans)):
            w = span * width
            ft = "Bold" if not j else "Label"
            if stringWidth(str(v), ft, fs) > w - 10:
                print("CHECK CELL", number, v, w, stringWidth(str(v), ft, fs))
            text(
                x + (w - 5 if i in right else 5),
                y - step / 2 - fs * 0.34,
                v,
                ft,
                fs,
                green if not j else ink,
                "right" if i in right else "left",
            )
            x += w
        y -= step
        if not j:
            line(m, y, W - m, y)
    line(m, y, W - m, y, green, 0.95)
    gap(9)


def code(s, fs=9.3):
    lines = s.splitlines()
    dy = fs + 4.2
    h = dy * len(lines) + 13
    box(m, y - h, width, h)
    for i, t in enumerate(lines):
        if stringWidth(t, "Code", fs) > width - 23:
            print("CHECK CODE", t)
        text(m + 11, y - 7 - fs - dy * i, t, "Code", fs)
    gap(h + 10)


def shot(name, ratio=1):
    img = ImageReader(str(base / (name + ".png")))
    w, h = img.getSize()
    h = h * width * ratio / w
    left = m + width * (1 - ratio) / 2
    cv.drawImage(img, left, y - h, width * ratio, h)
    cv.setStrokeColor(col(rule))
    cv.setLineWidth(0.45)
    cv.rect(left, y - h, width * ratio, h, stroke=1, fill=0)
    gap(h + 7)


def result(name):
    return json.loads((base.parent / "results" / "validation" / (name + ".json")).read_text())


audit, load = result("audit"), result("load")
db = result("deployment")
primary, secondary = audit["primary"], audit["secondary"]
media = load["hdfs"]
pg1, pg2 = [n["tables"] for n in db["nodes"]]
plans = result("queries")
writes = result("writes")
assert primary == audit["restored"] and secondary == audit["secondary_shuffled"]
assert all(all(checks.values()) for checks in writes.values())

start(1, "ReadLab and its data")
text(m, y - 35, "ReadLab", "Strong", 35, green)
text(m, y - 68, "Distributed reading histories and exact rankings", "Strong", 18)
gap(91)
para(
    "This draft documents the running system and its functional checks. Controlled performance comparisons and the final assignment of team responsibilities remain open.",
    "Label",
    11,
    16,
    12,
    muted,
)
sub("How a reading event reaches a global ranking")
para(
    "A user belongs to one region. Their reading events live in that same database, while an article may have a copy in both regions. The coordinator must preserve every event exactly once and obtain the right article even when its title is absent from the local database."
)
para(
    "The Python coordinator runs on the host. Docker Compose runs two independent PostgreSQL servers, one Redis container per region, and an HDFS NameNode with two DataNodes. All seven containers share one physical machine."
)
sub("Placement in the validated load")
table(
    ["Logical relation", "Beijing  /  PG1", "Hong Kong  /  PG2", "Logical rows"],
    [
        ["User", f"{pg1['users']:,} users", f"{pg2['users']:,} users", f"{primary['users']:,}"],
        [
            "Read",
            f"{pg1['reads']:,} events",
            f"{pg2['reads']:,} events",
            f"{primary['read_ids']:,}",
        ],
        [
            "Article",
            f"{pg1['articles']:,} science",
            f"{pg2['articles']:,} all categories",
            f"{primary['articles']:,}",
        ],
        [
            "Be-Read",
            f"{pg1['be_read']:,} science",
            f"{pg2['be_read']:,} all categories",
            f"{primary['articles']:,}",
        ],
        [
            "Popular-Rank",
            f"{pg1['popular_rank']:,} daily",
            f"{pg2['popular_rank']:,} week and month",
            f"{sum(primary['windows'].values()):,}",
        ],
    ],
    [0.24, 0.24, 0.31, 0.21],
    (3,),
)
cap(
    "Table 1.",
    "Row counts come from the restarted databases. The full Hong Kong catalog already includes every science article.",
)
sub("Scope and authorship")
para(
    "The course generator supplies three JSON Lines files and an article directory. Only those inputs determine the sample. New runs can have different distribution, dates, file lengths and ranking winners."
)
if team:
    from xml.sax.saxutils import escape

    for name, student_id, role in team:
        para(
            f'<font name="CN">{escape(str(name))}   {escape(str(student_id))}   {escape(str(role))}</font>'
        )
else:
    para(
        "The submission version still needs the confirmed names, student IDs and contributions.",
        "Label",
        10,
        13,
        5,
        ochre,
    )
end()

start(2, "From a request to a distributed plan")
para(
    "Users select a fixed query and supply typed business filters. Each request acquires the coordinator read lock before looking in Redis. Independent requests can share this lock and independent nodes can run in parallel. Both choices are configurable."
)
sub("Example  /  Beijing readers of technology articles")
para(
    "Beijing holds the matching users and events. Technology metadata resides in Hong Kong. An inner join against the Beijing catalog alone would discard the events. The coordinator has two ways to apply the category test before pagination."
)
table(
    ["Plan", "First step", "How the page is produced"],
    [
        ["Direct", "Fetch matching articles", "Hash by AID, filter events, then merge"],
        ["Semijoin", "Fetch matching keys", "Filter at PG1 and complete page titles"],
        ["Late join", "No category constraint", "Fill only the missing titles on this page"],
    ],
    [0.18, 0.32, 0.50],
    fs=9.5,
    step=25,
)
cap("Table 2.", "The third option applies when remote article metadata is needed only for display.")
sub("Three strategies on the same templates")
para(
    "<b>Baseline.</b> User and reading queries visit both databases. The direct plan uses a local user-to-event join and streams all matching rows to the coordinator. A hash table built from PG2 provides the article columns. PostgreSQL still uses its own optimizer and indexes."
)
para(
    "<b>Rule-based optimization.</b> The coordinator prunes by region and prefers local joins. It applies a semijoin when remote membership determines inclusion. After all inclusion predicates are resolved, each sorted branch can return at most offset plus page size plus one. An item beyond that bound already has enough predecessors in its own branch to exclude it from the global prefix."
)
para(
    "<b>Cost-based optimization.</b> The planner uses EXPLAIN row counts, estimated widths and PostgreSQL column statistics. It estimates communication along dependent stages and models the overlap of parallel scans. Plan choice is an estimate and depends on the quality of statistics."
)
sub("Measuring communication")
code("extra seconds = RTT in seconds + (request bytes + reply bytes) / bytes per second")
para(
    "The query agents measure logical JSON payloads. A node cache hit still transfers the result. Simulated waits can overlap, so their sum can exceed elapsed time. The model omits protocol overhead, congestion and disk contention.",
    size=10.2,
    ld=14,
)
end()

start(3, "Maintaining the five relations")
sub("Full load and media publication")
para(
    "The loader reads the original generator output without changing it. Each article reference has a separate HDFS path, even when two files contain the same bytes. Each FLV is retained and independently remuxed for browser playback. The loader checks byte lengths, SHA-256 values and block locations before publishing the new HDFS root in both databases."
)
table(
    ["Component", "Files", "Logical GB", "Two replicas, GB"],
    [
        [
            "Original files",
            f"{sum(media[k] for k in ('text', 'image', 'video')):,}",
            f"{media['original_bytes'] / 1e9:.3f}",
            f"{2 * media['original_bytes'] / 1e9:.3f}",
        ],
        [
            "MP4 previews",
            f"{media['preview']:,}",
            f"{media['preview_bytes'] / 1e9:.3f}",
            f"{2 * media['preview_bytes'] / 1e9:.3f}",
        ],
    ],
    [0.34, 0.14, 0.22, 0.30],
    (1, 2, 3),
)
cap(
    "Table 3.",
    "Decimal GB of payload. Disk metadata and filesystem overhead are excluded. Both DataNodes share a host, so off-host backups remain necessary.",
)
sub("Exact counts and corrections")
para(
    "Each node groups its events by day and article. PG1 sums the complete partial counts before choosing the five winners. Keeping only five local candidates could omit an article whose combined count wins globally. Week and month scores follow from daily counts. Ties favor lower article IDs. The time zone is UTC+8 and a week starts on Monday."
)
para(
    "Changing a region moves the user and their events together. Changing an article category adds or removes the Beijing article and Be-Read records. Correcting an event subtracts its old contribution, adds its new contribution and refreshes affected periods and UID lists. The latest timestamp is the maximum over all events for that article."
)
sub("Atomic database updates")
para(
    "A waiting writer prevents new readers from entering. Once admitted, it rotates both cache namespaces and prepares both database branches. A durable local commit decision precedes either commit. Restart recovery completes decided commits and rolls back undecided prepared branches before serving another read."
)
para(
    "The lock protects requests through one coordinator. PostgreSQL transactions cover the relational references. HDFS files are uploaded separately and old paths remain available for snapshots. A failed upload can leave unreferenced files."
)
end()

start(4, "Functional evidence")
para(
    "The audit independently reconstructs article counts, UID lists and ranks from the input. It matches events by ID and checks field values and owning nodes. The two large inputs came from separate runs of the course generator."
)
table(
    ["Input", "Beijing events", "HK events", "Science", "Ranks", "Errors"],
    [
        [
            label,
            f"{d['reads_per_node']['1']:,}",
            f"{d['reads_per_node']['2']:,}",
            f"{d['replicas']:,}",
            f"{d['checked_positions']:,}",
            d["mismatches"],
        ]
        for label, d in [
            ("Primary", primary),
            ("Restored", audit["restored"]),
            ("Independent", secondary),
            ("Shuffled", audit["secondary_shuffled"]),
            ("Small fixture", audit["fixture"]),
        ]
    ],
    [0.23, 0.2, 0.19, 0.14, 0.12, 0.12],
    (1, 2, 3, 4, 5),
)
cap(
    "Table 4.",
    "Shuffling changed only the input order of the independent event file. Its file references were checked locally with selected transfers to HDFS. All primary and fixture media were transferred.",
)
sub("What passed")
para(
    f"All three strategies returned the same business fields, row order and next-page indicator for {plans['primary']['queries']} query cases. The tests exercised all four parallel settings, a simulated node failure, an expired key and a Redis connection error. A failed branch published no partial result."
)
para(
    "Separate writable copies reproduced coordinator exit after prepare and after the first commit. The tests checked the owner of a migrating user, their event placement and the absence of unresolved prepared transactions. Rebuilt tables matched incremental maintenance after corrections."
)
para(
    "The web check loaded articles with the source path disabled, switched ranking periods, paged through events, opened original images and sought to the midpoint of a video. Requests with fractional or boolean IDs returned HTTP 400. The original user record was unchanged."
)
sub("One observed load")
para(
    f"The upload, per-video remux and remote file checks took {media['seconds']:.2f} seconds. The subsequent database load, indexes, derived tables and commit took {load['database']['total']:.2f} seconds. The source files already existed, so generation time is unknown. The measurements are separate and exclude the later independent audit."
)
para(
    "These checks establish functional behavior on the tested inputs. Formal performance comparisons have been deferred. The project records the underlying observations in results/validation. Earlier benchmark files refer to the previous architecture.",
    "Label",
    10,
    14,
    6,
    muted,
)
end()

start(5, "Starting and using ReadLab", "Operator manual")
para(
    "On macOS with Python 3.12 and Docker Desktop, run the commands below in the repository. Supply a clean output directory from the original genTable_mongoDB10G.py script. If the databases already contain the chosen input, skip the initial load."
)
code("""export READLAB_DATA="/path/to/db-generation"
./launch.sh start
./launch.sh load
./launch.sh verify
./launch.sh serve --open""")
para(
    "Open the loopback service on port 8765. The initial date is the latest daily ranking. Select a different period, then an article. The period count differs from the lifetime count displayed alongside likes, comments and shares."
)
shot("ranking", 1)
cap(
    "Figure 1.",
    "A daily ranking from the current input. Titles, counts, media and dates depend on the selected dataset.",
)
para(
    "For a reading history, open the second tab, filter by region or category and select a row. To play a video, select the article table and filter for videos. Use the third tab on a disposable copy to insert a reading or fetch and update an existing record."
)
end()

start(6, "Monitoring and recovery", "Operator manual")
para(
    "Open /monitor in a second tab. The page samples the database servers every five seconds. The rolling window holds up to 10,000 requests from the last minute. Monitoring polls and browser timing reports do not count as business requests."
)
shot("nodes", 0.60)
cap(
    "Figure 2.",
    "The separate monitor shows node placement, query calls, Redis activity and recent requests. The browser and coordinator durations have different measurement boundaries.",
)
sub("Recovering a pair")
para(
    "Stop the coordinator with Ctrl+C. Run ./launch.sh snapshot run/saved-pair to dump both schemas. Restore with ./launch.sh restore run/saved-pair only on two empty databases. Keep the original HDFS directory and coordinator decision files. Follow README.md for an isolated restore. Run ./launch.sh stop to stop containers without deleting their volumes.",
    size=10.2,
    ld=14,
)
cap(
    "Inputs.",
    "Course project description, tutorial and original generator. Verification records and current screenshots are included in the project repository.",
)
end()
cv.save()
