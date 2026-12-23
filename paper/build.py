"""Typeset the paper and manual. Run on macOS with ReportLab installed."""

import argparse, json
from pathlib import Path
from reportlab.pdfgen import canvas
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.pdfbase.pdfmetrics import registerFont, registerFontFamily, stringWidth
from reportlab.pdfbase.ttfonts import TTFont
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
registerFontFamily(
    "Text", normal="Text", bold="Strong", italic="Italic", boldItalic="Strong"
)
registerFontFamily(
    "Label", normal="Label", bold="Bold", italic="Label", boldItalic="Bold"
)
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


def start(n, name, part="Research report"):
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
    text(W - m, 28, f"{n:02d}    /    10", "Label", 9, muted, "right")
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
    global y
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
    global y
    img = ImageReader(str(base / (name + ".png")))
    w, h = img.getSize()
    h = h * width * ratio / w
    left = m + width * (1 - ratio) / 2
    cv.drawImage(img, left, y - h, width * ratio, h)
    cv.setStrokeColor(col(rule))
    cv.setLineWidth(0.45)
    cv.rect(left, y - h, width * ratio, h, stroke=1, fill=0)
    gap(h + 7)


def author(i):
    return (
        f'<font name="CN">{team[i][0]}</font> &nbsp; {team[i][1]}'
        if team
        else ("Member A" if i == 0 else "Member B")
    )


def result(name):
    return json.loads((base.parent / "results" / (name + ".json")).read_text())


start(1, "ReadLab and the ranking problem")
text(m, y - 23, "ReadLab", "Strong", 26, green)
text(m, y - 51, "Exact article rankings across regional databases", "Strong", 18.2)
gap(67)
para(
    author(0) + " &nbsp; &nbsp; &nbsp; &nbsp; " + author(1)
    if team
    else "Distributed Database Systems &nbsp; / &nbsp; Group project",
    "Label",
    11,
    15,
    14,
    muted,
)
line(m, y, W - m, y)
sub("Abstract")
para(
    """A regional news service can keep each reader’s history close to that reader, but a popular article may draw its audience from both regions. We built ReadLab on two PostgreSQL servers and tested it with one million reading events. Keeping only each region’s five most popular articles would have lost the global winner in 39 of 139 calendar windows. ReadLab combines counts by article before choosing five and maintains the affected rankings on each write. On a single host, the median December query fell from 55.10 ms with on-demand aggregation to 0.30 ms with a stored ranking. Building the rankings cost 7.31 seconds. An independent replay matched all 695 ranked positions.""",
    size=10.6,
    ld=15.4,
)
sub("1    Background and motivation")
para(
    """On 11 January 2018, article 247 received four reads in Beijing and three in Hong Kong. Its seven reads put it first for the day. The article belongs to the technology category, so only Hong Kong holds its metadata. Beijing holds the daily ranking. A Beijing-only inner join would therefore drop four valid events and omit the article that should appear first."""
)
para(
    """This example separates two questions. Where can a request find a complete article, and how much information must each region send to find the most popular articles? The course placement rules [1] give us a complete catalogue on one node. The second determines both the accuracy of the answer and the work required on each request."""
)
sub("2    Existing approaches")
para(
    """Horizontal fragmentation and derived fragmentation place related rows together [2]. Co-locating a user and that user’s reads makes a local history query inexpensive. The same rule scatters an article’s audience. A direct distributed query groups matching events on both servers and adds their counts. It gives an exact baseline without maintaining a separate ranking."""
)
para(
    """Materialized views move some work to updates [3]. Here we store period counts as well as the five winners. The extra counts matter when an edit demotes a winner. Its replacement may be an article that the old list never mentioned. Sections 4 and 6 examine the accuracy and cost of this choice."""
)
sub("2.1    Scope of the prototype")
para(
    """The implementation supports the course operations through a browser and a JSON API. We evaluate regional reads, full and filtered page queries, inserts, edits and recovery from coordinator failure. The two databases run independently on one host. This setting isolates the effect of data placement and gives a reproducible local demonstration. It leaves network delay between sites as a separate research question."""
)
end()

start(2, "3    Placement and query execution")
para(
    """A reading event has a unique ID, a user ID, an article ID and a millisecond timestamp. Each valid event contributes one read, including a repeat visit by the same user. The system must preserve event identity across region changes and expose one logical article even when two physical copies exist."""
)
sub("3.1    Physical design")
table(
    ["Logical relation", "DBMS 1 · Beijing", "DBMS 2 · Hong Kong", "Logical rows"],
    [
        ["User", "5,956 Beijing", "4,044 Hong Kong", "10,000"],
        ["Read", "565,340 local events", "434,660 local events", "1,000,000"],
        ["Article", "4,497 science", "10,000 all categories", "10,000"],
        ["Be-Read", "4,497 science", "10,000 all categories", "10,000"],
        ["Popular-Rank", "117 daily", "17 weekly, 5 monthly", "139"],
    ],
    [0.222, 0.268, 0.318, 0.192],
    (3,),
)
cap(
    "Table 1.",
    "Post-load placement. Science rows occur twice physically. The complete article set on DBMS 2 supplies an unfiltered scan. Read and User are disjoint across the two nodes.",
)
para(
    """Each server has its own data directory, write-ahead log, process and TCP port. A Python coordinator sends parameterized SQL over two persistent connections. The web interface calls the coordinator. The same process serves the course files from an immutable directory by article ID, keeping the media bytes out of database joins."""
)
sub("3.2    Following a Beijing event to a Hong Kong article")
# The arrows below trace an actual row through the implementation.
top = y
for j, (head, a, b) in enumerate(
    [
        ("DBMS 1", "r935006  /  user 7579", "aid 247, local title absent"),
        ("Coordinator", "Merge the requested page", "Collect missing article IDs"),
        ("DBMS 2", "aid 247  /  technology", "title247, author1724"),
    ]
):
    w = (width - 40) / 3
    x = m + j * (w + 20)
    box(x, top - 63, w, 60, pale if j != 1 else "#e9eef3")
    text(x + 9, top - 18, head, "Bold", 10.4, green)
    text(x + 9, top - 36, a, "Label", 9.2)
    text(x + 9, top - 50, b, "Label", 9.2)
    if j < 2:
        x += w
        line(x + 2, top - 33, x + 17, top - 33, green, 1.1)
        for d in (3, -3):
            line(x + 13, top - 33 + d, x + 17, top - 33, green, 1.1)
gap(71)
cap(
    "Figure 1.",
    "The local left join preserves the event. The coordinator requests all missing titles for a page in one batch and fills each result by article ID.",
)
para(
    """Event r935006 records an 80-unit read with a comment and a share. The reader and event join on DBMS 1. Only the article lookup crosses the boundary. A category filter first retrieves matching IDs from the complete catalogue, so it cannot discard a Beijing technology read before that lookup."""
)
code("""SELECT r.*, u.name, u.region, a.title, a.category FROM reads r
JOIN users u ON r.uid = u.uid LEFT JOIN articles a ON r.aid = a.aid
WHERE r.uid = %s ORDER BY r.ts DESC, r.id COLLATE "C" LIMIT %s""")
para(
    """The coordinator requests offset plus page size plus one from each eligible shard. Sorting the union by the same timestamp and ID order yields the requested slice and a next-page indicator. A later local row cannot precede that many local predecessors in the merged order. Deep offsets still make this strategy expensive."""
)
end()

start(3, "4    Computing exact article rankings")
para(
    """A daily, weekly or monthly window starts at midnight in Beijing time. Weeks begin on Monday. The start is inclusive and the next period’s start is exclusive. The score of article a in window w is the sum of its two regional event counts. Higher totals rank first. A smaller numeric article ID breaks ties."""
)
sub("4.1    How much information can a shard discard?")
para(
    """We tried a shortcut. Each region sent only its local top five. We gave this candidate set the best possible second step by looking up the exact two-region total for every retained article. An article missing from both lists remains unreachable even with this extra lookup."""
)
table(
    [
        "19 January 2018",
        "Local top five, in order",
        "Reads of 2660",
        "Position of 2660",
    ],
    [
        ["Beijing", "6531, 159, 861, 1297, 1410", "3", "9"],
        ["Hong Kong", "444, 1493, 1773, 2916, 3832", "2", "40"],
        ["Both regions", "2660, 3832, 1297, 5892, 6531", "5", "1"],
    ],
    [0.21, 0.4, 0.18, 0.21],
    (2, 3),
    9.8,
)
cap(
    "Table 2.",
    "A real counterexample from the final partial day. Articles 2660 and 3832 both received five reads. The smaller ID wins, yet neither shard selected 2660.",
)
para(
    """We repeated the comparison for every nonempty window, including the first and last partial periods. A missed position counts an exact top-five article absent from the candidate union. An incomplete list loses at least one such article. The last column counts windows that lose their winner."""
)
e = result("evidence")
table(
    ["Period", "Windows", "Incomplete lists", "Missed positions", "Lost winners"],
    [
        [
            g.title(),
            e[g]["windows"],
            e[g]["incomplete"],
            str(e[g]["missing"]) + " / " + str(e[g]["positions"]),
            e[g]["winner_lost"],
        ]
        for g in ("daily", "weekly", "monthly")
    ]
    + [["All", "139", "136", "365 / 695", "39"]],
    [0.16, 0.15, 0.225, 0.255, 0.21],
    (1, 2, 3, 4),
)
cap(
    "Table 3.",
    "Local truncation loses 52.5% of the exact positions. The monthly count covers only five windows. It gives little evidence about a typical month outside this trace.",
)
sub("4.2    The implemented aggregation")
para(
    """Each shard first groups its reads by calendar day and article. DBMS 2 streams these groups through binary COPY to a helper table on DBMS 1. DBMS 1 adds its local counts on key conflicts. It sums daily counts into weeks and months, then assigns row numbers within each period [4]."""
)
code("""row_number() OVER (
    PARTITION BY grain, period ORDER BY hits DESC, aid
) AS pos""")
para(
    """Only positions one through five enter Popular-Rank. Each row retains the ordered article IDs and their period counts. A lookup joins those IDs with Article and Be-Read on DBMS 2 and restores the stored order. The interface shows period reads separately from lifetime activity."""
)
end()
start(4, "5    Write consistency and failure recovery")
sub("5.1    Keeping the derived tables current")
para(
    """Be-Read stores one row per article, including articles with no events. Each shard groups by article and produces four lists of user IDs. The first covers all reads. The remaining lists filter by the comment, agreement and share flags. The coordinator combines each pair of lists, sorts the IDs and records the list length. A repeated action contributes another entry. A nonempty comment string alone cannot prove that a user commented because the generator fills that field even for negative flags."""
)
para(
    """Inserting a read verifies both foreign IDs, routes the event through its user and refreshes only that article’s Be-Read row and any science replica. An edit subtracts the old event and adds the new one. Equal changes cancel. The coordinator revisits only the affected day, week and month keys. A descending count index lets it find five winners even if an old winner leaves. Empty windows disappear."""
)
code("""INSERT INTO scores VALUES (%s, %s, %s, %s)
ON CONFLICT (grain, period, aid)
DO UPDATE SET hits = scores.hits + excluded.hits RETURNING hits""")
para(
    """Changing a user’s region moves the user and every associated read in one transaction. This leaves global counts unchanged. Recategorizing a science article as technology removes its Beijing copy and the dependent Be-Read copy. Changing it back recreates both from the complete state."""
)
sub("5.2    Commit and restart")
para(
    """One coordinator serializes application requests. For a write it opens a transaction on each server and prepares both under a unique ID [5]. Only after both succeed does it flush a commit decision to a local file, rename it atomically and sync the directory. It commits both branches and removes the decision. Restart commits a matching prepared branch and rolls back an undecided one. The coordinator must retain its decision directory and exclusive ownership of the two databases."""
)
table(
    [
        "Forced process exit",
        "Decision on disk",
        "Owner after restart",
        "Reads",
        "In doubt",
    ],
    [
        ["After both prepares", "Absent", "DBMS 1", "31", "0"],
        ["After first commit", "Present", "DBMS 2", "31", "0"],
    ],
    [0.29, 0.21, 0.25, 0.12, 0.13],
    (3, 4),
    9.9,
)
cap(
    "Table 4.",
    "Two abrupt exits during the same test user’s move. Each restart found one owner, all 31 events and no unresolved prepared branch.",
)
para(
    """On a restored copy we also changed an event’s user, article and time to 29 February 2020. The new day, week and month all contained one event. Reversing the edit removed those three windows. A complete rebuild then matched every incrementally maintained Be-Read and Popular-Rank row on both servers."""
)
sub("5.3    Consistency boundary")
para(
    """The web service waits for both branches before it acknowledges a write. A failure after the durable decision can still hide the outcome from a client. Supplying an event ID lets the client read the result before retrying. Reusing an existing ID as a new event is rejected."""
)
end()

start(5, "6    Evaluation on one million reads")
sub("6.1    Dataset and audit")
para(
    """We ran two PostgreSQL 16.2 instances on one Apple M5 host with 32 GiB of memory, a Python 3.12 coordinator and loopback TCP. Each instance used 128 MiB of shared buffers and 32 MiB of work memory. The seeded generator (2026) follows the course 10G variant [1], sorting source filenames to stabilize selection. It produced 10,000 users, 10,000 articles and 1,000,000 events at ten-second intervals from 25 September 2017 through 19 January 2018, Beijing time."""
)
para(
    """An independent Python pass merged both ordered event streams and compared every field, ID and owning region with the source files. It rebuilt all four UID lists per article and all time windows using Python counters. There were zero mismatches in 1,000,000 unique events, 14,497 physical Be-Read rows and 695 ranked positions. A fresh pair restored from the two logical dumps passed the same audit."""
)
sub("6.2    What does storing the winners save?")
para(
    """We chose 19 December 2017 so all three surrounding periods were complete. The baseline groups matching reads on each node, adds the results and sorts the totals. The stored path reads one Popular-Rank row. Both fetch the same article metadata and lifetime counts, with equality checked on every pair. After three warm-ups we alternated order for 31 measured pairs per period."""
)
b = result("benchmark")


def ms(row):
    return f"{row['median_ms']:.3f}", f"{row['p95_ms']:.3f}"


def benchrow(g):
    return [
        g.title(),
        f"{sum(i[0] for i in e[g + '_volume'].values()):,}",
        *ms(b[g]["direct"]),
        *ms(b[g]["rank"]),
        f"{b[g]['direct']['median_ms'] / b[g]['rank']['median_ms']:.1f}×",
    ]


table(
    [
        "Period",
        "Events",
        "Direct p50",
        "Direct p95",
        "Stored p50",
        "Stored p95",
        "Ratio",
    ],
    [benchrow(g) for g in ["daily", "weekly", "monthly"]],
    [0.14, 0.135, 0.15, 0.15, 0.15, 0.15, 0.125],
    (1, 2, 3, 4, 5, 6),
    9.7,
)
cap(
    "Table 5.",
    "Elapsed milliseconds at the coordinator, including database round trips and result assembly. The ratio divides direct by stored medians. The nearest-rank p95 is the 30th sorted observation of 31. HTTP, media transfer and rendering are excluded.",
)
para(
    """The month covers 31 times as many events as the day. Its direct median rises sixfold. The number of partial counts crossing the connection also matters. The two shards send 6,987 groups for the day and 20,000 for the month. A stored query retrieves at most five IDs and returns the corresponding five articles regardless of period length."""
)
sub("6.3    Browsing a page")
table(
    ["Operation", "Filter", "Rows returned", "Median (ms)", "p95 (ms)"],
    [
        [title, cond, "12", *ms(b[k])]
        for title, cond, k in [
            ("User", "None", "user"),
            ("Article", "None", "article"),
            ("Read with user and article", "None", "join"),
            ("Read with user and article", "Beijing, UID 1", "filtered"),
        ]
    ],
    [0.32, 0.20, 0.165, 0.165, 0.15],
    (2, 3, 4),
    9.6,
    19,
)
cap(
    "Table 6.",
    "First-page latency on the same connections, with three warm-ups and 31 timed requests per case. Restricting the user and region permits an indexed lookup on one shard. Each request returns a page of 12 rows.",
)
end()

start(6, "6.4    Construction and update costs")
para(
    """We measured one fresh load from the generated JSON lines to a committed pair of databases. The coordinator normalizes “Hong Kong” to “HongKong”, builds the user routing map and checks event IDs before streaming each shard through COPY. Secondary read indexes follow the bulk transfer. All five relations become visible to the application together."""
)
load = result("load")
durations = [
    ("Schema and catalogue", sum(load[k] for k in ["schema", "user", "article"])),
    ("Read events", load["read"]),
    ("Indexes and statistics", load["indexes"]),
    ("Be-Read", load["be_read"]),
    ("Counts and rankings", load["popular_rank"]),
    ("Two-phase commit", load["commit"]),
]
top = y - 12
for j, (label, v) in enumerate(durations):
    yy = top - j * 19.4
    text(m, yy, label, "Label", 10)
    startx = m + 132
    line(startx, yy + 3, W - m - 55, yy + 3, "#e5ece8", 0.8)
    box(
        startx,
        yy - 1.5,
        max(0.8, (width - 190) * v / 8),
        9.6,
        green if j in (3, 4) else "#78958e",
    )
    text(W - m - 4, yy, f"{v:.3f} s", "Bold", 9.8, ink, "right")
gap(128)
cap(
    "Figure 2.",
    "Sequential wall time for a 16.673 s load. Each bar starts at zero. The catalogue combines schema creation and loading User and Article. Rounding accounts for small differences in the total.",
)
para(
    """The ranking stage alone took 7.314 s. Dividing this by the 54.795 ms saved on one December request gives about 134 monthly queries to recover that work. This estimate charges the entire ranking build to one query type and ignores subsequent maintenance. The helper table holds 888,573 nonzero period and article pairs and used 141.2 MiB including indexes at measurement time."""
)
sub("6.5    Writes and replica maintenance")
test = result("integration")
table(
    ["Operation", "Insert p50", "Insert p95", "Update p50", "Update p95"],
    [
        [label, *ms(test["insert_" + k]), *ms(test["update_" + k])]
        for k, label in [
            ("users", "User"),
            ("articles", "Science article"),
            ("reads", "Reading event"),
        ]
    ],
    [0.28, 0.17, 0.17, 0.19, 0.19],
    (1, 2, 3, 4),
)
cap(
    "Table 7.",
    "Milliseconds per committed operation on a restored copy. Each cell summarizes 31 sequential transactions, including preparation and decision logging. No warm-up observations were removed.",
)
para(
    """The test inserted 31 Beijing users and 31 science articles, then wrote 31 reads by one user of one article. Updates changed credits, article titles or comment flags. A new event changes all three periods. Flipping the comment flag leaves the rank inputs unchanged, which helps explain the lower event update time. The repeated keys favor cache reuse and do not characterize a concurrent client population."""
)
sub("6.6    Media footprint")
para(
    """The generated tree contained 10,000 texts, 19,919 images and 466 FLV videos. We checked that every referenced file existed and was nonempty. The 10G script actually samples one to three images per article, although the handout says up to five. Summed file lengths total 16.14 GB before deduplication. ReadLab hard-links repeated assets and remuxes the two source videos to MP4 for browser playback. Generation took 30.17 s separately from database loading."""
)
end()

start(7, "7    Conclusions and project responsibilities")
para(
    """The January 19 winner illustrates the central result. A score of three in Beijing and two in Hong Kong was enough to lead the combined ranking even though neither local top five mentioned the article. Exact aggregation before truncation recovered every position in the course trace. Keeping those results available for lookup reduced the median monthly query to 0.304 ms, at the cost of a larger count table and additional work on writes."""
)
sub("7.1    Limits and future work")
para(
    """Both PostgreSQL processes share a host, so these measurements omit wide-area latency and independent machine failures. The coordinator serializes requests and holds full UID lists during a rebuild. Very popular articles make those lists expensive to refresh. A next experiment would split the lists into per-article blocks and compare write latency under a skewed workload while keeping the same exact replay test."""
)
para(
    """The snapshot procedure can rebuild a cold pair of databases, but service waits for manual recovery. A lost coordinator disk can destroy the commit decision. Direct database clients can also observe the gap between local commits. Replicating the decision log and fencing competing coordinators would be necessary before allowing automatic failover. The media directory needs its own backup or replication."""
)
sub("7.2    Work allocation")
para(author(0) + " &nbsp; <b>Project lead</b>", "Label", 10.8, 15, 4, green)
para(
    """System architecture, schema and placement rules, distributed query execution, two-phase commit, incremental ranking maintenance and the performance comparison."""
)
para(author(1) + " &nbsp; <b>Data and demonstration</b>", "Label", 10.8, 15, 4, green)
para(
    """Reproducible data generation, media handling, browser interface, node monitoring, independent correctness checks, demonstration workflow and the operation manual."""
)
sub("References")
for t in [
    "[1] Distributed Database Systems course staff. <i>Group Project Description</i>, <i>Project Tutorial</i>, <i>Description of Data Generation</i> and the distributed genTable_mongoDB10G.py generator. Course materials.",
    "[2] M. Tamer Özsu and Patrick Valduriez. <i>Principles of Distributed Database Systems.</i> 4th ed., Springer, 2020. <link href='https://doi.org/10.1007/978-3-030-26253-2'>doi.org/10.1007/978-3-030-26253-2</link>.",
    "[3] Ashish Gupta, Inderpal Singh Mumick and V. S. Subrahmanian. Maintaining views incrementally. <i>ACM SIGMOD</i>, 1993, pp. 157–166. <link href='https://doi.org/10.1145/170035.170066'>doi.org/10.1145/170035.170066</link>.",
    "[4] PostgreSQL Global Development Group. <i>PostgreSQL 16 documentation.</i> <link href='https://www.postgresql.org/docs/16/sql-copy.html'>COPY</link> and <link href='https://www.postgresql.org/docs/16/functions-window.html'>Window Functions</link>. www.postgresql.org/docs/16/.",
    "[5] PostgreSQL Global Development Group. <i>PostgreSQL 16 documentation.</i> <link href='https://www.postgresql.org/docs/16/two-phase.html'>Two-Phase Transactions</link>, <link href='https://www.postgresql.org/docs/16/sql-prepare-transaction.html'>PREPARE TRANSACTION</link> and <link href='https://www.postgresql.org/docs/16/monitoring-stats.html'>Monitoring Database Activity</link>.",
]:
    para(t, "Text", 9.55, 13.5, 6, muted)
end()
start(8, "A    Installation and configuration", "System manual")
para(
    """Use a regular user account on macOS with Apple Silicon and Python 3.12. The tested setup used PostgreSQL 16.2 from pgserver 0.1.4, Psycopg 3.3.11 and imageio-ffmpeg 0.6.0. The first run needs internet access for wheels. macOS provides bsdtar for RAR extraction. There is no separate system PostgreSQL installation. Run commands from the project directory."""
)
sub("A.1    Start a full course run")
para(
    """Place the original db-generation.rar beside the project folder, or set READLAB_SOURCE to its absolute path or the extracted folder containing bbc_news_texts, image and video. Reserve several GiB of free space on a hard-link-capable volume. If links are unavailable the media copies alone can exceed 16 GB."""
)
code("""export READLAB_SOURCE="/absolute/path/to/db-generation.rar"
bash launch.sh serve --open""")
para(
    """The launcher creates a virtual environment, initializes two private PostgreSQL data directories and imports the full dataset if both databases are empty. Subsequent starts reuse the committed state. Open http://127.0.0.1:8765/ if a tab does not open. Press Ctrl+C in the foreground terminal to stop the web server and both managed nodes."""
)
sub("A.2    Run a small example without the archive")
code("""READLAB_HOME="$PWD/../sample-run" bash launch.sh serve --sample --open""")
para(
    """Stop the full server first. This separate example has 20 users, 10 text articles and 1,200 events. It exercises both nodes without the course media. Use the full dataset to reproduce the figures and the video example on page 9."""
)
sub("A.3    Configuration and data ownership")
table(
    ["Variable", "Default", "Meaning"],
    [
        ["READLAB_HOME", "../run", "Runtime, credentials and decision log"],
        ["READLAB_DATA", "$READLAB_HOME/data", "Existing .dat files and articles tree"],
        ["READLAB_PG_PORT", "57431", "First server port, second uses the next"],
        ["READLAB_PORT", "8765", "Loopback web port"],
        ["READLAB_DSN1, DSN2*", "Unset", "Two external PostgreSQL connections"],
    ],
    [0.276, 0.286, 0.438],
    (),
    9.4,
    20,
)
cap(
    "External mode.",
    "* Set both READLAB_DSN1 and READLAB_DSN2. Use two distinct dedicated PostgreSQL 16 databases with schema creation rights, matching encodings and max_prepared_transactions of at least 8. The launcher leaves their lifecycle to the operator.",
)
para(
    """Choose managed ports before initialization. Keep the same settings on later starts. Only one coordinator may own the pair. Keep its runtime directory private and persistent. Never remove the decision file or swap databases during recovery. The HTTP interface has no login and is intended for local use."""
)
end()

start(9, "B    Live demonstration", "System manual")
shot("ranking")
cap(
    "Figure 3.",
    "The 11 January 2018 daily ranking. Select any row to inspect its text, images and available video. The generated images are random and may be unrelated to the text.",
)
sub("B.1    Read the ranking and follow an event")
para(
    """In the first tab, choose 2018-01-11 and the daily selector. Article 247 leads with seven reads. Its lifetime count is 117, with 26 agreements, 33 comments and 27 shares. Expand the article, open an image and scroll down to play the MP4 or download the original FLV. Switch to week and month. The period starts should change to January 8 and January 1."""
)
para(
    """In the second tab, open the reading history with no conditions. Search for r935006 in the event ID field. Select the row to see user 7579 in Beijing, article 247 in technology and the comment and share flags. Switch to Be-Read and filter AID 247 to inspect all four UID arrays."""
)
sub("B.2    Observe a committed change")
para(
    """Use a disposable copy for writes. In the third tab, add a read with ID demo-01, UID 1, AID 247, time 2018-01-11 14:00 Beijing time and agreement enabled. Submit once. Returning to the daily view should show eight period reads, 118 lifetime reads and 27 agreements. Repeating the ID should fail."""
)
para(
    """Select user update, enter UID 1 and fetch the record before changing Beijing to Hong Kong. The receipt should show 92 moved reads, including the new one. The global count remains eight for the day. In the query tab the rebuild button recomputes both derived tables from the current events. It retains any edits made during the demo."""
)
end()

start(10, "C    Monitoring, verification and recovery", "System manual")
shot("nodes", 0.86)
cap(
    "Figure 4.",
    "The last tab polls both nodes every five seconds while visible. Row counts include replicas. Database size includes indexes. Commit counters include monitoring queries. Buffer hit rate is hits divided by hits plus blocks read, measured since the statistics reset.",
)
sub("C.1    Check and reproduce results")
para(
    """Stop the web server first. Verify against the original dataset before making edits. The benchmark uses read-only queries. Raw timings appear in results/."""
)
code("""bash launch.sh status && bash launch.sh verify && bash launch.sh bench
../run/env/bin/python evidence.py
bash launch.sh stop""")
sub("C.2    Restore a separate pair")
para(
    """The coordinator locks the pair and dumps both schemas. Preserve the .dat files and media separately. Restore trusted snapshots into a fresh runtime and verify before use."""
)
code(
    """bash launch.sh snapshot ../saved-pair && bash launch.sh stop
export READLAB_DATA="$PWD/../run/data" READLAB_HOME="$PWD/../restored"
export READLAB_PG_PORT=57531
bash launch.sh restore ../saved-pair
bash launch.sh verify
bash launch.sh serve --open""",
    9.1,
)
para(
    """If a node fails, inspect node1.log or node2.log. Restart the same pair to recover pending decisions. If a write lost its response, look up its ID before retrying.""",
    size=10.2,
    ld=14.5,
)
end()
cv.save()
