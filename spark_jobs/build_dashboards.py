"""
Step 7c (v2): A small dashboard WEBSITE - one page per audience.

  reports/index.html     Overview         - everyone (headline numbers + links)
  reports/quality.html   Device Quality   - MedPulse quality team   (which lot is failing?)
  reports/claims.html    Claims           - HealthShield claims team (what did we decide?)
  reports/finance.html   Finance          - HealthShield finance     (how much to set aside?)
  reports/pipeline.html  Pipeline Health  - data engineering          (is the data trustworthy?)

Only small aggregated results leave Spark; the charts get summaries, not raw rows.
Open reports/index.html in a browser, or publish the reports/ folder with GitHub Pages.

Run: python spark_jobs/build_dashboards.py
"""
from datetime import datetime, timezone
from pathlib import Path

import plotly.graph_objects as go
from pyspark.sql import functions as F
from common import get_spark, LAKE

OUT_DIR = Path("reports")
RED, GREY, BLUE, AMBER, GREEN = "#C8414B", "#B8C0CA", "#2E6FBA", "#E0A030", "#3E9A6B"
INK, MUTED = "#1F2933", "#616E7C"
DECISION_COLORS = {"APPROVED": BLUE, "PENDING_REVIEW": AMBER, "DENIED": GREY}
PAGES = [("index.html", "Overview"), ("quality.html", "Device Quality"),
         ("claims.html", "Claims"), ("finance.html", "Finance"),
         ("pipeline.html", "Pipeline Health")]


# ---------------------------------------------------------------- helpers
def style(fig, title, height=360, legend=True):
    fig.update_layout(title=dict(text=title, x=0, font=dict(size=16, color=INK)),
                      height=height, autosize=True, margin=dict(l=10, r=20, t=50, b=40),
                      plot_bgcolor="white", paper_bgcolor="white",
                      font=dict(family="Inter, Segoe UI, Arial", size=12, color=INK),
                      showlegend=legend, legend=dict(orientation="h", y=-0.2))
    fig.update_xaxes(showgrid=False, linecolor="#D9DEE3")
    fig.update_yaxes(gridcolor="#EEF1F4", zeroline=False)
    return fig


def money(v):
    sign = "-" if v < 0 else ""
    v = abs(v)
    return f"{sign}${v / 1e6:,.2f}M" if v >= 1e6 else f"{sign}${v / 1e3:,.0f}K"


def page(filename, title, subtitle, kpis, charts, built, extra_html=""):
    nav = "".join(f'<a class="{"on" if f == filename else ""}" href="{f}">{name}</a>'
                  for f, name in PAGES)
    kpi_html = "".join(f'<div class="kpi"><div class="v">{v}</div><div class="l">{l}</div></div>'
                       for v, l in kpis)
    chart_html = "".join(
        '<div class="card">' + f.to_html(full_html=False, include_plotlyjs=("cdn" if i == 0 else False),
                                         default_width="100%",
                                         config={"displaylogo": False, "responsive": True}) + "</div>"
        for i, f in enumerate(charts))
    html = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} - Medical Telemetry & Claims Engine</title>
<style>
 body {{ margin:0; font-family: Inter, 'Segoe UI', Arial, sans-serif; background:#F5F7FA; color:{INK}; }}
 nav {{ background:{INK}; padding:0 32px; display:flex; gap:4px; flex-wrap:wrap; }}
 nav a {{ color:#C9D1D9; text-decoration:none; padding:14px 14px; font-size:14px; border-bottom:3px solid transparent; }}
 nav a:hover {{ color:white; }}
 nav a.on {{ color:white; border-bottom-color:{BLUE}; font-weight:600; }}
 header {{ padding:24px 32px 4px; }}
 h1 {{ margin:0; font-size:24px; }}
 .sub {{ color:{MUTED}; margin-top:6px; font-size:14px; max-width:980px; }}
 .kpis {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(170px,1fr)); gap:12px; padding:16px 32px; }}
 .kpi {{ background:white; border:1px solid #E4E7EB; border-radius:10px; padding:14px 16px; }}
 .kpi .v {{ font-size:24px; font-weight:700; }}
 .kpi .l {{ color:{MUTED}; font-size:13px; margin-top:2px; }}
 .grid {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(460px,1fr)); gap:16px; padding:8px 32px 24px; }}
 .card {{ background:white; border:1px solid #E4E7EB; border-radius:10px; padding:8px 12px; min-width:0; overflow:hidden; }}
 .links {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(220px,1fr)); gap:16px; padding:8px 32px 24px; }}
 .links a {{ background:white; border:1px solid #E4E7EB; border-radius:10px; padding:18px; text-decoration:none; color:{INK}; }}
 .links a:hover {{ border-color:{BLUE}; }}
 .links h3 {{ margin:0 0 6px; font-size:16px; }}
 .links .big {{ font-size:22px; font-weight:700; margin:8px 0 4px; }}
 .links p {{ margin:0; color:{MUTED}; font-size:13px; }}
 .flow {{ margin:0 32px 8px; background:white; border:1px solid #E4E7EB; border-radius:10px; padding:14px 16px;
          font-family: Consolas, monospace; font-size:13px; color:{INK}; white-space:pre; overflow-x:auto; }}
 footer {{ color:{MUTED}; font-size:12px; padding:0 32px 32px; }}
</style></head><body>
<nav>{nav}</nav>
<header><h1>{title}</h1><div class="sub">{subtitle}</div></header>
<section class="kpis">{kpi_html}</section>
{extra_html}
<section class="grid">{chart_html}</section>
<footer>Real-Time Medical Telemetry &amp; Dynamic Claims Engine · all data simulated ·
patient identifiers tokenized (keyed SHA-256) before Silver · built {built}</footer>
<script>window.addEventListener("load", () => document.querySelectorAll(".plotly-graph-div")
  .forEach(el => Plotly.Plots.resize(el)));</script>
</body></html>"""
    (OUT_DIR / filename).write_text(html, encoding="utf-8")
    print(f"  wrote reports/{filename}")


def delta_history(spark, name, path):
    try:
        h = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "operation").collect()
        return name, len(h), h[0].operation if h else "-"
    except Exception:
        return name, 0, "n/a"


# ---------------------------------------------------------------- main
def main():
    spark = get_spark("dashboards")
    load = lambda p: spark.read.format("delta").load(f"{LAKE}/{p}")
    bronze, silver = load("bronze/telemetry"), load("silver/telemetry")
    lots = load("gold/lot_health").orderBy("pct_pumps_overheating").collect()
    claims = load("gold/claims")
    reserve_rows = load("gold/loss_reserve").collect()
    built = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    defective_ids = [l.lot_id for l in lots if l.lot_status == "DEFECTIVE"]
    n_bronze, n_silver = bronze.count(), silver.count()
    n_claims = claims.count()
    tot = {k: float(sum(getattr(r, k) for r in reserve_rows)) for k in
           ["approved_usd", "pending_expected_usd", "ibnr_usd", "total_reserve_usd",
            "expected_recovery_usd", "net_exposure_usd"]}
    recovery_rate = float(reserve_rows[0].assumed_recovery_rate)
    review_rate = float(reserve_rows[0].assumed_review_approval_rate)

    # ============================================================ QUALITY
    per_min = (silver.groupBy("lot_id", F.date_trunc("minute", "event_time").alias("minute"))
               .agg(F.avg("battery_temp_c").alias("temp"), F.avg("dose_accuracy_pct").alias("dose"))
               .orderBy("minute").collect())

    q1 = go.Figure(go.Bar(
        x=[l.pct_pumps_overheating for l in lots], y=[f"{l.lot_id} · {l.battery_supplier}" for l in lots],
        orientation="h", marker_color=[RED if l.lot_status == "DEFECTIVE" else GREY for l in lots],
        text=[f"{l.pct_pumps_overheating:.0f}%" for l in lots], textposition="outside",
        hovertemplate="%{y}<br>%{x:.1f}% of pumps overheated<extra></extra>"))
    style(q1, "Share of pumps that overheated, by lot", legend=False)
    q1.update_xaxes(title="% of pumps with a reading above 45 °C", range=[0, 115])

    def lot_lines(metric, title, ytitle, threshold=None):
        fig = go.Figure()
        shown_other = False
        for lot in sorted({r.lot_id for r in per_min}, key=lambda x: x in defective_ids):
            pts = [r for r in per_min if r.lot_id == lot]
            bad = lot in defective_ids
            fig.add_trace(go.Scatter(
                x=[r.minute for r in pts], y=[getattr(r, metric) for r in pts], mode="lines",
                name=lot if bad else "Other lots", legendgroup="bad" if bad else "ok",
                showlegend=bad or not shown_other,
                line=dict(color=RED if bad else GREY, width=2.5 if bad else 1.2),
                hovertemplate=lot + "<br>%{x|%H:%M}<br>%{y:.1f}<extra></extra>"))
            shown_other = shown_other or not bad
        if threshold:
            fig.add_hline(y=threshold, line=dict(color=MUTED, dash="dot", width=1),
                          annotation_text=f"threshold {threshold}", annotation_position="top left")
        style(fig, title)
        fig.update_yaxes(title=ytitle)
        return fig

    q2 = lot_lines("temp", "Average battery temperature per minute, by lot", "°C", 45)
    q3 = lot_lines("dose", "Insulin dose accuracy per minute, by lot", "% of requested dose delivered")

    sup = (silver.groupBy("battery_supplier")
           .agg(F.countDistinct("device_id").alias("pumps"),
                F.countDistinct(F.when(F.col("is_overheat"), F.col("device_id"))).alias("hot"))
           .orderBy(F.desc("hot")).collect())
    bad_suppliers = {l.battery_supplier for l in lots if l.lot_status == "DEFECTIVE"}
    q4 = go.Figure(go.Bar(
        x=[s.battery_supplier for s in sup], y=[100 * s.hot / s.pumps for s in sup],
        marker_color=[RED if s.battery_supplier in bad_suppliers else GREY for s in sup],
        text=[f"{s.hot}/{s.pumps} pumps" for s in sup], textposition="outside",
        hovertemplate="%{x}<br>%{y:.1f}% of pumps overheated<extra></extra>"))
    style(q4, "Root cause: overheating by battery supplier", legend=False)
    q4.update_yaxes(title="% of pumps overheated", range=[0, 115])

    bad_lot = [l for l in lots if l.lot_status == "DEFECTIVE"]
    first = bad_lot[0].first_overheat_at.strftime("%H:%M UTC") if bad_lot and bad_lot[0].first_overheat_at else "-"
    ok_dose = [l.avg_dose_accuracy_pct for l in lots if l.lot_status != "DEFECTIVE"]
    page("quality.html", "Device Quality",
         "For the MedPulse quality team: is any factory lot failing, since when, and why? "
         "A single hot reading is noise; many different pumps from one lot is a defect.",
         [(f"{silver.select('device_id').distinct().count():,}", "pumps monitored"),
          (f"{len(defective_ids)}", "defective lot(s): " + (", ".join(defective_ids) or "none")),
          (f"{sum(l.pumps_overheating for l in bad_lot):,}", "pumps overheating in defective lot"),
          (first, "first overheat detected"),
          (f"{bad_lot[0].avg_dose_accuracy_pct:.1f}%" if bad_lot else "-", "dose accuracy, defective lot"),
          (f"{sum(ok_dose) / len(ok_dose):.1f}%" if ok_dose else "-", "dose accuracy, healthy lots")],
         [q1, q2, q3, q4], built)

    # ============================================================ CLAIMS
    dec = (claims.groupBy("decision", "decision_reason")
           .agg(F.count("*").alias("n"), F.sum("approved_amount").alias("usd"))
           .orderBy(F.desc("n")).collect())
    labels = {"AUTO_APPROVED": "Auto-approved", "POLICY_NOT_ACTIVE": "Denied:<br>policy lapsed",
              "POLICY_NOT_FOUND": "Denied:<br>no policy", "HIGH_DOLLAR_REVIEW": "Review:<br>over $20K",
              "REPLACEMENT_NO_KNOWN_DEFECT": "Review:<br>replacement,<br>no known defect"}
    c1 = go.Figure(go.Bar(
        x=[labels.get(r.decision_reason, r.decision_reason) for r in dec], y=[r.n for r in dec],
        marker_color=[DECISION_COLORS.get(r.decision, GREY) for r in dec],
        text=[r.n for r in dec], textposition="outside",
        hovertemplate="%{x}<br>%{y} claims<extra></extra>"))
    style(c1, "Claim decisions and reasons", legend=False)
    c1.update_yaxes(title="claims", range=[0, max(r.n for r in dec) * 1.15])
    c1.update_xaxes(tickangle=0)

    by_type = (claims.groupBy("claim_type", "decision").count().collect())
    types = ["ER_VISIT", "DEVICE_REPLACEMENT", "OFFICE_VISIT"]
    type_label = {"ER_VISIT": "ER visit", "DEVICE_REPLACEMENT": "Pump replacement",
                  "OFFICE_VISIT": "Office visit"}
    c2 = go.Figure()
    for d in ["APPROVED", "PENDING_REVIEW", "DENIED"]:
        c2.add_trace(go.Bar(
            x=[type_label[t] for t in types],
            y=[sum(r["count"] for r in by_type if r.claim_type == t and r.decision == d) for t in types],
            name=d.replace("_", " ").title(), marker_color=DECISION_COLORS[d],
            marker_line=dict(color="white", width=2)))
    style(c2, "Claims by type and decision")
    c2.update_layout(barmode="stack")
    c2.update_yaxes(title="claims")

    money_type = (claims.groupBy("claim_type")
                  .agg(F.sum("billed_amount").alias("billed"), F.sum("approved_amount").alias("approved"))
                  .collect())
    c3 = go.Figure()
    for col, name, color in [("billed", "Billed by provider", GREY), ("approved", "Insurer pays", BLUE)]:
        c3.add_trace(go.Bar(x=[type_label.get(r.claim_type, r.claim_type) for r in money_type],
                            y=[getattr(r, col) for r in money_type], name=name, marker_color=color))
    style(c3, "Billed vs paid, by claim type (USD)")
    c3.update_layout(barmode="group")
    c3.update_yaxes(tickprefix="$", tickformat=".2~s")

    defect = (claims.groupBy("is_defect_related")
              .agg(F.count("*").alias("n"), F.sum("approved_amount").alias("usd")).collect())
    c4 = go.Figure(go.Bar(
        x=["Defect-related" if r.is_defect_related else "Unrelated (routine)" for r in defect],
        y=[r.usd for r in defect],
        marker_color=[RED if r.is_defect_related else GREY for r in defect],
        text=[f"{money(r.usd)} · {r.n} claims" for r in defect], textposition="outside"))
    style(c4, "Approved dollars: caused by the defect or not?", legend=False)
    c4.update_yaxes(tickprefix="$", tickformat=".2~s", range=[0, max(r.usd for r in defect) * 1.2 + 1])

    n_by = {d: sum(r.n for r in dec if r.decision == d) for d in DECISION_COLORS}
    versions = claims.filter("claim_version > 1").count()
    page("claims.html", "Claims",
         "For the HealthShield claims team: every claim is adjudicated automatically with Spark SQL rules "
         "and upserted with Delta MERGE (corrections update, resends are ignored).",
         [(f"{n_claims:,}", "claims adjudicated"),
          (f"{100 * n_by['APPROVED'] / n_claims:.0f}%", "auto-approved"),
          (f"{n_by['PENDING_REVIEW']}", "sent to human review"),
          (f"{n_by['DENIED']}", "denied (policy not active)"),
          (money(sum(r.usd for r in dec)), "approved to pay"),
          (f"{versions}", "claims corrected by MERGE")],
         [c1, c2, c3, c4], built)

    # ============================================================ FINANCE
    f1 = go.Figure(go.Waterfall(
        x=["Approved", "Pending review", "IBNR", "Total reserve", "Manufacturer recovery", "Net exposure"],
        measure=["relative", "relative", "relative", "total", "relative", "total"],
        y=[tot["approved_usd"], tot["pending_expected_usd"], tot["ibnr_usd"], 0,
           -tot["expected_recovery_usd"], 0],
        text=[money(v) for v in [tot["approved_usd"], tot["pending_expected_usd"], tot["ibnr_usd"],
                                 tot["total_reserve_usd"], -tot["expected_recovery_usd"],
                                 tot["net_exposure_usd"]]],
        textposition="outside", increasing=dict(marker_color=BLUE),
        decreasing=dict(marker_color=GREEN), totals=dict(marker_color=INK),
        connector=dict(line=dict(color="#D9DEE3"))))
    style(f1, "Loss reserve build-up", legend=False)
    f1.update_yaxes(tickprefix="$", tickformat=".2~s", range=[0, tot["total_reserve_usd"] * 1.15])
    f1.update_xaxes(tickangle=0, tickvals=["Approved", "Pending review", "IBNR", "Total reserve",
                                           "Manufacturer recovery", "Net exposure"],
                    ticktext=["Approved", "Pending<br>review", "IBNR", "Total<br>reserve",
                              "Manufacturer<br>recovery", "Net<br>exposure"])

    with_money = sorted([r for r in reserve_rows if r.total_reserve_usd > 0],
                        key=lambda r: r.total_reserve_usd)
    f2 = go.Figure()
    for col, name, color in [("approved_usd", "Approved", BLUE),
                             ("pending_expected_usd", "Pending (expected)", AMBER),
                             ("ibnr_usd", "IBNR", RED)]:
        f2.add_trace(go.Bar(y=[r.lot_id for r in with_money], x=[getattr(r, col) for r in with_money],
                            name=name, orientation="h", marker_color=color,
                            marker_line=dict(color="white", width=2)))
    for r in with_money:
        f2.add_annotation(x=float(r.total_reserve_usd), y=r.lot_id, text=money(float(r.total_reserve_usd)),
                          showarrow=False, xanchor="left", xshift=6, font=dict(color=INK))
    style(f2, "Reserve by factory lot")
    f2.update_layout(barmode="stack", legend_traceorder="normal")
    f2.update_xaxes(range=[0, tot["total_reserve_usd"] * 1.2])
    f2.update_xaxes(tickprefix="$", tickformat=".2~s")

    defect_total = tot["expected_recovery_usd"] / recovery_rate if recovery_rate else 0
    rates = [i / 20 for i in range(21)]
    f3 = go.Figure(go.Scatter(
        x=[r * 100 for r in rates], y=[tot["total_reserve_usd"] - defect_total * r for r in rates],
        mode="lines", line=dict(color=BLUE, width=2),
        hovertemplate="recover %{x:.0f}%<br>net exposure $%{y:,.0f}<extra></extra>"))
    f3.add_trace(go.Scatter(x=[recovery_rate * 100], y=[tot["net_exposure_usd"]], mode="markers+text",
                            marker=dict(color=INK, size=10), text=[f"assumed {recovery_rate:.0%}"],
                            textposition="top right", hoverinfo="skip"))
    style(f3, "What if we recover less from the manufacturer?", legend=False)
    f3.update_xaxes(title="% of defect-related cost recovered", ticksuffix="%")
    f3.update_yaxes(title="net exposure", tickprefix="$", tickformat=".2~s")

    bad_res = [r for r in reserve_rows if r.lot_status == "DEFECTIVE"]
    f4 = go.Figure()
    if bad_res:
        r = bad_res[0]
        f4.add_trace(go.Bar(x=["Have claimed", "Not yet claimed"],
                            y=[r.defect_claimants, r.active_members - r.defect_claimants],
                            marker_color=[BLUE, RED],
                            text=[r.defect_claimants, r.active_members - r.defect_claimants],
                            textposition="outside"))
        style(f4, f"IBNR basis: active members in {r.lot_id}", legend=False)
        f4.update_yaxes(title="members", range=[0, r.active_members * 1.15])

    page("finance.html", "Finance",
         "For HealthShield finance: money to hold today for this defect. IBNR = members not yet claimed × "
         "claim rate so far × average cost per claimant. "
         f"Assumptions: {review_rate:.0%} of pending reviews approved, {recovery_rate:.0%} recovered "
         "from the manufacturer (subrogation).",
         [(money(tot["total_reserve_usd"]), "total loss reserve"),
          (money(tot["approved_usd"]), "approved claims"),
          (money(tot["pending_expected_usd"]), "pending review (expected)"),
          (money(tot["ibnr_usd"]), "IBNR (not yet reported)"),
          (money(tot["expected_recovery_usd"]), "expected manufacturer recovery"),
          (money(tot["net_exposure_usd"]), "net exposure")],
         [f1, f2, f3, f4], built)

    # ============================================================ PIPELINE
    late = [r.upload_delay_min for r in silver.filter("is_late_upload").select("upload_delay_min").collect()]
    p1 = go.Figure(go.Bar(
        x=["Bronze<br>(raw)", "Silver<br>(clean)", "Duplicates<br>removed", "Late readings<br>kept"],
        y=[n_bronze, n_silver, n_bronze - n_silver, len(late)],
        marker_color=[GREY, BLUE, RED, AMBER],
        text=[f"{v:,}" for v in [n_bronze, n_silver, n_bronze - n_silver, len(late)]],
        textposition="outside"))
    style(p1, "Records through the Medallion layers", legend=False)
    p1.update_yaxes(title="rows", range=[0, n_bronze * 1.15])
    p1.update_xaxes(tickangle=0)

    vol = (silver.groupBy(F.date_trunc("minute", "event_time").alias("minute")).count()
           .orderBy("minute").collect())
    p2 = go.Figure(go.Scatter(x=[r.minute for r in vol], y=[r["count"] for r in vol], mode="lines",
                              line=dict(color=BLUE, width=2), fill="tozeroy",
                              fillcolor="rgba(46,111,186,0.10)",
                              hovertemplate="%{x|%H:%M}<br>%{y:,} readings<extra></extra>"))
    style(p2, "Readings per minute (event time)", legend=False)
    p2.update_yaxes(title="readings", rangemode="tozero")

    p3 = go.Figure(go.Histogram(x=late, nbinsx=15, marker_color=AMBER,
                                marker_line=dict(color="white", width=1)))
    p3.add_vline(x=30, line=dict(color=RED, dash="dot"),
                 annotation_text="watermark 30 min", annotation_position="top")
    style(p3, "How late were late uploads? (all kept by the watermark)", legend=False)
    p3.update_xaxes(title="minutes between reading and upload", range=[0, 35])
    p3.update_yaxes(title="readings")

    hist = [delta_history(spark, n, f"{LAKE}/{p}") for n, p in
            [("bronze.telemetry", "bronze/telemetry"), ("silver.telemetry", "silver/telemetry"),
             ("silver.dim_policy", "silver/dim_policy"), ("gold.lot_health", "gold/lot_health"),
             ("gold.claims", "gold/claims"), ("gold.loss_reserve", "gold/loss_reserve")]]
    p4 = go.Figure(go.Bar(x=[h[0].replace(".", "<br>") for h in hist], y=[h[1] for h in hist],
                          marker_color=BLUE,
                          text=[f"{h[1]}<br>{h[2].lower()}" for h in hist], textposition="outside"))
    style(p4, "Delta table versions (every write is a version)", legend=False)
    p4.update_yaxes(title="versions", range=[0, max(h[1] for h in hist) * 1.3 + 1])
    p4.update_xaxes(tickangle=0)

    page("pipeline.html", "Pipeline Health",
         "For data engineering: did every record make it through, were duplicates removed, "
         "and were late readings kept? (Kinesis → S3 → Bronze → Silver → Gold, all Delta Lake.)",
         [(f"{n_bronze:,}", "Bronze rows"),
          (f"{n_silver:,}", "Silver rows"),
          (f"{n_bronze - n_silver:,}", "duplicates removed"),
          (f"{len(late):,}", "late readings kept"),
          (f"{max(late):.0f} min" if late else "-", "latest upload delay"),
          (f"{silver.filter('lot_id IS NULL').count()}", "readings missing a lot")],
         [p1, p2, p3, p4], built)

    # ============================================================ OVERVIEW
    cards = [
        ("quality.html", "Device Quality", f"{len(defective_ids)} defective lot",
         f"{', '.join(defective_ids) or 'none'} · {', '.join(sorted(bad_suppliers)) or ''} batteries"),
        ("claims.html", "Claims", f"{n_claims:,} claims",
         f"{100 * n_by['APPROVED'] / n_claims:.0f}% auto-approved · {money(sum(r.usd for r in dec))} to pay"),
        ("finance.html", "Finance", money(tot["total_reserve_usd"]),
         f"total reserve · {money(tot['net_exposure_usd'])} net after recovery"),
        ("pipeline.html", "Pipeline Health", f"{n_silver:,} clean readings",
         f"{n_bronze - n_silver:,} duplicates removed · {len(late):,} late readings kept"),
    ]
    links = '<section class="links">' + "".join(
        f'<a href="{f}"><h3>{t} →</h3><div class="big">{b}</div><p>{s}</p></a>' for f, t, b, s in cards
    ) + "</section>"
    flow = ('<div class="flow">2,000 insulin pumps ─► Kinesis ─► S3 raw zone ─► BRONZE ─► SILVER ─► GOLD\n'
            '                                                     (raw)   (deduped,   ├─ lot_health\n'
            'factory lots + insurance policies ──────────────────────────► joined,    ├─ claims  (MERGE)\n'
            'claim files (837-style batches) ──────────────────────────────► no PHI)  └─ loss_reserve</div>')
    page("index.html", "Real-Time Medical Telemetry & Dynamic Claims Engine",
         "A recall story from three companies: an insulin-pump maker, its factory, and a health insurer. "
         "Pick a dashboard below.",
         [(f"{n_bronze:,}", "readings ingested"),
          (f"{silver.select('device_id').distinct().count():,}", "pumps monitored"),
          (f"{len(defective_ids)}", "defective lot"),
          (f"{n_claims:,}", "claims adjudicated"),
          (money(tot["total_reserve_usd"]), "total loss reserve"),
          (money(tot["net_exposure_usd"]), "net exposure after recovery")],
         [], built, extra_html=flow + links)
    print("Open reports/index.html in your browser.")
    spark.stop()


if __name__ == "__main__":
    main()
