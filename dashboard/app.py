"""
Industrial maintenance dashboard (Dash + Plotly), reads PostgreSQL.

IDBI BOURASS & NEBACH — Pure Dark Command Center:
- Top horizontal navigation bar
- Space Grotesk + JetBrains Mono typography
- Dark-native Plotly charts (zero white backgrounds)
- Fixed-height Risk Overview chart (never grows on refresh)
- Sleek card/feed lists replacing raw CSV-style tables
"""

import json
import os
import re
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

import pandas as pd
import plotly.graph_objects as go
from dash import Dash, Input, Output, callback_context, dcc, html

# ----------------------------------------------------------------------------
# configuration
# ----------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
REPORT_DIR = Path(os.getenv("ML_DIR", PROJECT_ROOT / "ml")) / "reports"
DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://postgres:postgres123@localhost:5433/maintanence_industry",
)
SCHEMA = os.getenv("WAREHOUSE_SCHEMA", "industrial")
if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", SCHEMA):
    raise SystemExit(f"invalid WAREHOUSE_SCHEMA: {SCHEMA!r}")
REFRESH_SECONDS = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "60"))
CACHE_SECONDS = 20

MODELS = {
    "machine_failure": {"label": "Machine failure", "table": "pred_machine_failure"},
    "equipment_fault": {"label": "Equipment fault", "table": "pred_equipment_fault"},
    "sensor_anomaly": {"label": "Sensor anomaly", "table": "pred_sensor_anomaly"},
}

C_BLUE, C_ORANGE, C_AQUA = "#38bdf8", "#f59e0b", "#14b8a6"
MODEL_COLOR = {"machine_failure": C_BLUE, "equipment_fault": C_ORANGE, "sensor_anomaly": C_AQUA}
RISK_COLOR = {"high": "#ef4444", "medium": "#f59e0b", "low": "#334155"}
RISK_ORDER = ["high", "medium", "low"]
BG_CARD, INK, INK2, GRID = "#0c1322", "#f8fafc", "#94a3b8", "rgba(148,163,184,0.14)"

_cache = {}


class DashboardError(Exception):
    """A problem to show to the user as a message (not a crash)."""


def query(sql, params=None):
    key = (sql, tuple(params or ()))
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < CACHE_SECONDS:
        return hit[1].copy()
    try:
        import psycopg2
    except ImportError as error:
        raise DashboardError("psycopg2 is not installed: pip install psycopg2-binary") from error
    try:
        conn = psycopg2.connect(DATABASE_URL, connect_timeout=8)
    except psycopg2.OperationalError as error:
        raise DashboardError(f"cannot connect to PostgreSQL (check DATABASE_URL): {error}") from error
    try:
        with conn, conn.cursor() as cur:
            try:
                cur.execute(sql, params)
            except psycopg2.errors.UndefinedTable as error:
                raise DashboardError(
                    f"table missing: {error}. Run the load and prediction steps first."
                ) from error
            df = pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])
    finally:
        conn.close()
    _cache[key] = (time.time(), df)
    return df.copy()


def tbl(name):
    return f'"{SCHEMA}"."{name}"'


def where(source, unseen, extra=None):
    parts = []
    if source in ("batch", "stream"):
        parts.append(f"source = '{source}'")
    if unseen:
        parts.append("NOT used_in_training")
    if extra:
        parts.append(extra)
    return ("WHERE " + " AND ".join(parts)) if parts else ""


def load_metrics(model):
    path = REPORT_DIR / f"{model}_metrics.json"
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


# ----------------------------------------------------------------------------
# chart & UI helpers (100% dark, fixed heights)
# ----------------------------------------------------------------------------
def style(fig, title=None, height=300, legend=True):
    fig.update_layout(
        template="plotly_dark",
        autosize=False,
        height=height,
        title=dict(text=title, x=0, font=dict(size=13, color=INK, family="Space Grotesk, sans-serif"))
        if title else None,
        margin=dict(l=48, r=18, t=42 if title else 16, b=42),
        paper_bgcolor=BG_CARD,
        plot_bgcolor=BG_CARD,
        font=dict(color=INK2, size=11.5, family="Space Grotesk, sans-serif"),
        showlegend=legend,
        legend=dict(orientation="h", y=-0.24, x=0, font=dict(color=INK)),
        hoverlabel=dict(bgcolor="#05080f", bordercolor=C_BLUE, font=dict(color="#fff", size=12)),
    )
    fig.update_xaxes(showgrid=False, linecolor=GRID, zeroline=False, tickcolor=GRID)
    fig.update_yaxes(gridcolor="rgba(148,163,184,0.10)", zeroline=False, linecolor="rgba(0,0,0,0)")
    return fig


def card(title, figure=None, children=None, width="100%", height=300):
    if figure is not None:
        body = html.Div(
            className="chart-box",
            style={"height": f"{height}px"},
            children=dcc.Graph(
                figure=figure,
                style={"height": f"{height}px", "width": "100%"},
                config={"displayModeBar": False, "responsive": True},
            ),
        )
    else:
        body = children
    return html.Div(
        className="panel tilt-3d",
        style={"flex": f"1 1 {width}", "minWidth": "300px"},
        children=[html.H3(title), body],
    )


def kpi(label, value, note=None, color=None):
    return html.Div(
        className="kpi tilt-3d",
        style={"--kpi-accent": color or C_BLUE},
        children=[
            html.Div(label, className="kpi-label"),
            html.Div(value, className="kpi-value"),
            html.Div(note or "", className="kpi-note"),
        ],
    )


def icon(inner, cls="ico", color="#94a3b8"):
    svg = (
        f"<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' "
        f"stroke='{color}' stroke-width='1.8' stroke-linecap='round' stroke-linejoin='round'>"
        + inner
        + "</svg>"
    )
    return html.Img(src="data:image/svg+xml;utf8," + quote(svg), className=cls, alt="")


def fmt_int(v):
    return "-" if v is None or pd.isna(v) else f"{int(v):,}"


def fmt_num(v, nd=1):
    return "-" if v is None or pd.isna(v) else f"{float(v):,.{nd}f}"


def risk_badge(level):
    lv = str(level or "low").lower()
    cls = "badge-high" if lv == "high" else ("badge-medium" if lv == "medium" else "badge-low")
    return html.Span(lv.upper(), className=f"badge {cls}")


def score_meter(score, level):
    val = max(0.0, min(1.0, float(score))) if pd.notna(score) else 0.0
    color = RISK_COLOR.get(str(level).lower(), "#38bdf8")
    return html.Div(
        className="score-wrap",
        children=[
            html.Div(
                className="score-bar",
                children=html.Div(className="score-fill", style={"width": f"{val * 100:.0f}%", "background": color}),
            ),
            html.Span(f"{val:.3f}", className="score-num"),
        ],
    )


def feed_list(items):
    if not items:
        return html.Div("No items match the current filters.", className="note")
    return html.Div(className="feed", children=items)


def chip(k, v):
    return html.Span(className="metric-chip", children=[html.B(k), str(v)])


# ----------------------------------------------------------------------------
# tab content
# ----------------------------------------------------------------------------
def tab_overview(source, unseen):
    health_cards, frames, totals = [], [], {}
    for name, m in MODELS.items():
        df = query(
            f"SELECT risk_level, count(*) AS n FROM {tbl(m['table'])} "
            f"{where(source, unseen)} GROUP BY 1"
        )
        df["model"] = m["label"]
        frames.append(df)
        counts = dict(zip(df.risk_level, df.n))
        total = sum(counts.values())
        denom = max(total, 1)
        totals[m["label"]] = denom
        hi, med, lo = counts.get("high", 0), counts.get("medium", 0), counts.get("low", 0)
        hi_pct = (hi / total * 100) if total else 0.0

        health_cards.append(
            html.Div(
                className="health-card tilt-3d",
                style={"--kpi-accent": MODEL_COLOR[name]},
                children=[
                    html.Div(
                        className="health-top",
                        children=[
                            html.Span(m["label"], className="health-label"),
                            html.Span(f"{hi_pct:.1f}% high risk", className="health-pct"),
                        ],
                    ),
                    html.Div(fmt_int(hi), className="health-val"),
                    html.Div(f"of {total:,} scored rows", className="health-sub"),
                    html.Div(
                        className="meter-track",
                        children=[
                            html.Div(className="meter-seg", style={"width": f"{hi / denom * 100:.1f}%", "background": RISK_COLOR["high"]}),
                            html.Div(className="meter-seg", style={"width": f"{med / denom * 100:.1f}%", "background": RISK_COLOR["medium"]}),
                            html.Div(className="meter-seg", style={"width": f"{lo / denom * 100:.1f}%", "background": RISK_COLOR["low"]}),
                        ],
                    ),
                ],
            )
        )

    risk = pd.concat(frames, ignore_index=True)

    fig = go.Figure()
    labels = [m["label"] for m in MODELS.values()]
    for level in RISK_ORDER:
        sub = risk[risk.risk_level == level].set_index("model")["n"]
        raw = [int(sub.get(l, 0)) for l in labels]
        pct = [v / totals[l] for v, l in zip(raw, labels)]
        fig.add_bar(
            y=labels,
            x=pct,
            name=level.capitalize(),
            orientation="h",
            customdata=raw,
            marker=dict(color=RISK_COLOR[level], line=dict(color=BG_CARD, width=2), cornerradius=5),
            text=[f"{p:.0%}" if p >= 0.07 else "" for p in pct],
            textposition="inside",
            hovertemplate="%{y} (" + level + "): %{x:.1%} — %{customdata:,} rows<extra></extra>",
        )
    fig.update_layout(barmode="stack")
    style(fig, "Normalized risk share across models", height=250)
    fig.update_xaxes(tickformat=".0%", range=[0, 1], showgrid=True, gridcolor="rgba(148,163,184,0.08)")
    fig.update_yaxes(autorange="reversed")

    alerts = query(
        f"SELECT model, source, entity, round(score::numeric, 3)::float AS score, risk_level, "
        f"predicted_at FROM {tbl('v_alerts')} {where(source, unseen)} "
        f"ORDER BY score DESC, entity LIMIT 8"
    )
    alert_items = [
        html.Div(
            className="feed-item",
            children=[
                html.Div(
                    className="feed-main",
                    children=[
                        risk_badge(r.risk_level),
                        html.Div([
                            html.Div(str(r.entity), className="feed-title"),
                            html.Div(f"{r.model} · {r.source} · {str(r.predicted_at)[:19]}", className="feed-sub"),
                        ]),
                    ],
                ),
                score_meter(r.score, r.risk_level),
            ],
        )
        for r in alerts.itertuples()
    ]

    total_high = int(risk[risk.risk_level == "high"]["n"].sum())
    last = query(f"SELECT max(predicted_at) AS t FROM {tbl('pred_machine_failure')}")["t"].iloc[0]
    banner = html.Div(
        className="alert-banner " + ("is-warn" if total_high else "is-ok"),
        children=[
            html.Div("!", className="bang-badge"),
            html.Span(
                f"{total_high:,} CRITICAL ALERTS ACTIVE" if total_high else "ALL SYSTEMS NOMINAL",
                className="alert-title",
            ),
            html.Span("ACTION REQUIRED" if total_high else "HEALTHY", className="alert-pill"),
            html.Span(f"Last run: {str(last)[:19] if pd.notna(last) else 'never'}", className="alert-meta"),
        ],
    )

    return [
        banner,
        html.Div(className="row", children=health_cards),
        html.Div(
            className="row",
            children=[
                card("Risk share overview", fig, width="48%", height=250),
                card("Priority alerts (top 8)", children=feed_list(alert_items), width="48%"),
            ],
        ),
    ]


def tab_models():
    metric_cards, panels = [], []
    for name, m in MODELS.items():
        met = load_metrics(name)
        if not met:
            continue
        if "test" in met:
            t = met["test"]
            metric_cards.append(
                html.Div(
                    className="model-stat-card tilt-3d",
                    style={"--kpi-accent": MODEL_COLOR[name]},
                    children=[
                        html.Div(
                            className="model-stat-head",
                            children=[
                                html.Span(m["label"], className="model-stat-name"),
                                html.Span(met["algorithm"], className="model-stat-algo"),
                            ],
                        ),
                        html.Div(
                            className="stat-pair-grid",
                            children=[
                                html.Div(className="stat-cell", children=[html.Div("ROC-AUC", className="stat-cell-k"), html.Div(f"{t['roc_auc']:.3f}", className="stat-cell-v")]),
                                html.Div(className="stat-cell", children=[html.Div("PR-AUC", className="stat-cell-k"), html.Div(f"{t['pr_auc']:.3f}", className="stat-cell-v")]),
                                html.Div(className="stat-cell", children=[html.Div("F1", className="stat-cell-k"), html.Div(f"{t['f1']:.3f}", className="stat-cell-v")]),
                                html.Div(className="stat-cell", children=[html.Div("Precision", className="stat-cell-k"), html.Div(f"{t['precision']:.3f}", className="stat-cell-v")]),
                                html.Div(className="stat-cell", children=[html.Div("Recall", className="stat-cell-k"), html.Div(f"{t['recall']:.3f}", className="stat-cell-v")]),
                                html.Div(className="stat-cell", children=[html.Div("Missed", className="stat-cell-k"), html.Div(fmt_int(t["fn"]), className="stat-cell-v")]),
                            ],
                        ),
                    ],
                )
            )
            cm = [[t["tn"], t["fp"]], [t["fn"], t["tp"]]]
            fig = go.Figure(
                go.Heatmap(
                    z=cm,
                    x=["no alert", "alert"],
                    y=["normal", "positive"],
                    colorscale=[[0, "#0c1322"], [0.5, "#0284c7"], [1, "#ef4444"]],
                    showscale=False,
                    text=[[f"{v:,}" for v in r] for r in cm],
                    texttemplate="%{text}",
                    textfont=dict(size=15, color="#fff"),
                )
            )
            fig.update_yaxes(autorange="reversed", gridcolor="rgba(0,0,0,0)")
            style(fig, f"{m['label']}: confusion matrix", height=280, legend=False)
            imp = sorted(met["permutation_importance_test"].items(), key=lambda kv: kv[1])
            fig2 = go.Figure(go.Bar(x=[v for _, v in imp], y=[k for k, _ in imp], orientation="h", marker=dict(color=MODEL_COLOR[name], cornerradius=4)))
            style(fig2, f"{m['label']}: feature importance", height=280, legend=False)
            panels.append(html.Div(className="row", children=[card("", fig, width="46%", height=280), card("", fig2, width="46%", height=280)]))
        else:
            det = met["synthetic_detection_rate"]
            labels = ["no shift"] + [k.replace("shift_", "+").replace("_std", " std") for k in det]
            vals = [met["test_false_alarm_rate"]] + list(det.values())
            fig = go.Figure(go.Bar(x=labels, y=vals, marker=dict(color=["#475569"] + [C_AQUA] * len(det), cornerradius=4), text=[f"{v:.1%}" for v in vals], textposition="outside"))
            fig.update_yaxes(tickformat=".0%", range=[0, max(vals) * 1.3 + 0.02])
            style(fig, "Sensor anomaly: synthetic stress test", height=280, legend=False)
            panels.append(html.Div(className="row", children=[card("", fig, width="46%", height=280), card("About this model", children=html.P(met["note"], className="note"), width="46%")]))
    if not metric_cards and not panels:
        return [html.Div("No metrics found. Run: python -m pipeline.ML.training all", className="msg")]
    out = [html.Div(className="row", children=[card("Held-out model scorecards", children=html.Div(className="model-grid", children=metric_cards))])] if metric_cards else []
    return out + panels


def tab_machine(source, unseen):
    df = query(
        f"SELECT product_id, type, rotational_speed_rpm, torque_nm, tool_wear_min, score, risk_level "
        f"FROM {tbl('pred_machine_failure')} {where(source, unseen)}"
    )
    if df.empty:
        return [html.Div("No rows for these filters.", className="msg")]
    sample = df.sample(min(len(df), 3500), random_state=1)
    fig = go.Figure()
    for level in reversed(RISK_ORDER):
        s = sample[sample.risk_level == level]
        fig.add_scatter(x=s.rotational_speed_rpm, y=s.torque_nm, mode="markers", name=level, marker=dict(size=6 if level != "high" else 8, color=RISK_COLOR[level], opacity=0.85))
    style(fig, "Operating envelope by risk", height=320)
    hist = go.Figure(go.Histogram(x=df.score, nbinsx=40, marker=dict(color=C_BLUE)))
    hist.update_yaxes(type="log", title="rows (log)")
    style(hist, "Failure probability distribution", height=320, legend=False)
    top = df.sort_values("score", ascending=False).head(6)
    items = [
        html.Div(
            className="feed-item",
            children=[
                html.Div(className="feed-main", children=[risk_badge(r.risk_level), html.Div([html.Div(str(r.product_id), className="feed-title"), html.Div(f"Type {r.type}", className="feed-sub")])]),
                html.Div(className="chips", children=[chip("RPM", f"{r.rotational_speed_rpm:.0f}"), chip("Nm", f"{r.torque_nm:.1f}"), chip("Wear", f"{r.tool_wear_min:.0f}m")]),
                score_meter(r.score, r.risk_level),
            ],
        )
        for r in top.itertuples()
    ]
    return [
        html.Div(className="row", children=[card("", fig, width="55%", height=320), card("", hist, width="40%", height=320)]),
        html.Div(className="row", children=[card("Highest-risk machines (top 6)", children=feed_list(items))]),
    ]


def tab_equipment(source, unseen):
    df = query(
        f"SELECT equipment, location, temperature, pressure, vibration, score, risk_level "
        f"FROM {tbl('pred_equipment_fault')} {where(source, unseen)}"
    )
    if df.empty:
        return [html.Div("No rows for these filters.", className="msg")]
    df["high"] = (df.risk_level == "high").astype(int)
    pivot = df.pivot_table(index="equipment", columns="location", values="high", aggfunc="mean")
    fig = go.Figure(go.Heatmap(z=pivot.values, x=list(pivot.columns), y=list(pivot.index), colorscale=[[0, "#0c1322"], [0.5, "#f59e0b"], [1, "#ef4444"]], colorbar=dict(title="alert %", tickformat=".0%")))
    style(fig, "Fault share by equipment & location", height=320, legend=False)
    sample = df.sample(min(len(df), 3500), random_state=1)
    sc = go.Figure()
    for level in reversed(RISK_ORDER):
        s = sample[sample.risk_level == level]
        sc.add_scatter(x=s.temperature, y=s.vibration, mode="markers", name=level, marker=dict(size=6 if level != "high" else 8, color=RISK_COLOR[level]))
    style(sc, "Temperature vs vibration by risk", height=320)
    top = df.sort_values("score", ascending=False).head(6)
    items = [
        html.Div(
            className="feed-item",
            children=[
                html.Div(className="feed-main", children=[risk_badge(r.risk_level), html.Div([html.Div(str(r.equipment), className="feed-title"), html.Div(str(r.location), className="feed-sub")])]),
                html.Div(className="chips", children=[chip("Temp", f"{r.temperature:.1f}"), chip("Vib", f"{r.vibration:.2f}"), chip("Press", f"{r.pressure:.1f}")]),
                score_meter(r.score, r.risk_level),
            ],
        )
        for r in top.itertuples()
    ]
    return [
        html.Div(className="row", children=[card("", fig, width="46%", height=320), card("", sc, width="48%", height=320)]),
        html.Div(className="row", children=[card("Highest-risk readings (top 6)", children=feed_list(items))]),
    ]


def tab_sensors(source, unseen):
    df = query(
        f"SELECT datetime, source, score, risk_level FROM {tbl('pred_sensor_anomaly')} "
        f"{where(source, unseen)} ORDER BY datetime"
    )
    if df.empty:
        return [html.Div("No rows for these filters.", className="msg")]
    met = load_metrics("sensor_anomaly") or {}
    fig = go.Figure()
    fig.add_scatter(x=df.datetime, y=df.score, mode="lines", name="anomaly score", line=dict(color=C_AQUA, width=1.6))
    hi = df[df.risk_level == "high"]
    fig.add_scatter(x=hi.datetime, y=hi.score, mode="markers", name="alert", marker=dict(color=RISK_COLOR["high"], size=8))
    if "alert_threshold" in met:
        fig.add_hline(y=met["alert_threshold"], line=dict(color="#ef4444", dash="dash"), annotation_text="alert", annotation_font_color="#fca5a5")
        fig.add_hline(y=met["watch_threshold"], line=dict(color="#f59e0b", dash="dot"), annotation_text="watch", annotation_font_color="#fcd34d")
    style(fig, "Sensor anomaly trajectory", height=320)
    latest = df[df.risk_level != "low"].sort_values("datetime", ascending=False).head(6)
    items = [
        html.Div(
            className="feed-item",
            children=[
                html.Div(className="feed-main", children=[risk_badge(r.risk_level), html.Div([html.Div(str(r.datetime)[:19], className="feed-title"), html.Div(f"Source: {r.source}", className="feed-sub")])]),
                score_meter(r.score, r.risk_level),
            ],
        )
        for r in latest.itertuples()
    ]
    return [
        html.Div(className="row", children=[card("", fig, height=320)]),
        html.Div(className="row", children=[card("Latest alert & watch signals (top 6)", children=feed_list(items))]),
    ]


def tab_maintenance():
    t = tbl("maintenance_history_latest")
    k = query(
        f"SELECT count(*) AS orders, avg(is_corrective::float) AS corrective, "
        f"avg(repair_days) AS repair_days, avg(start_delay_days) AS start_delay, "
        f"sum((order_status IN ('OPEN','CRTD','REL'))::int) AS open_orders FROM {t}"
    )
    if k.empty or not k.orders.iloc[0]:
        return [html.Div("maintenance_history is empty. Run the load step.", className="msg")]
    r = k.iloc[0]
    kpis = [
        kpi("Work orders", fmt_int(r.orders), color=C_BLUE),
        kpi("Corrective share", f"{r.corrective:.1%}" if pd.notna(r.corrective) else "-", "unplanned repairs", C_ORANGE),
        kpi("Avg repair time", f"{fmt_num(r.repair_days)} days", color=C_AQUA),
        kpi("Avg start delay", f"{fmt_num(r.start_delay)} days", "scheduled vs actual", C_BLUE),
        kpi("Open orders", fmt_int(r.open_orders), "OPEN / CRTD / REL", "#ef4444"),
    ]
    status = query(f"SELECT coalesce(order_status, 'unknown') AS status, count(*) AS n FROM {t} GROUP BY 1 ORDER BY 2 DESC")
    f1 = go.Figure(go.Bar(x=status.status, y=status.n, marker=dict(color=C_BLUE, cornerradius=4)))
    style(f1, "Orders by status", height=280, legend=False)
    month = query(f"SELECT date_trunc('month', created_date)::date AS month, count(*) AS n, avg(is_corrective::float) AS corrective FROM {t} WHERE created_date IS NOT NULL GROUP BY 1 ORDER BY 1")
    f2 = go.Figure(go.Bar(x=month.month, y=month.n, marker=dict(color=C_BLUE, cornerradius=3)))
    style(f2, "Orders created per month", height=280, legend=False)
    return [
        html.Div(className="row", children=kpis),
        html.Div(className="row", children=[card("", f2, width="55%", height=280), card("", f1, width="38%", height=280)]),
    ]


# ----------------------------------------------------------------------------
# pages and top navigation
# ----------------------------------------------------------------------------
ICONS = {
    "overview": "<rect x='3' y='3' width='7' height='7'/><rect x='14' y='3' width='7' height='7'/><rect x='3' y='14' width='7' height='7'/><rect x='14' y='14' width='7' height='7'/>",
    "machine": "<circle cx='12' cy='12' r='3'/><path d='M12 2v3M12 19v3M2 12h3M19 12h3'/>",
    "equipment": "<path d='M14 14.76V4a2 2 0 0 0-4 0v10.76a4 4 0 1 0 4 0z'/>",
    "sensors": "<polyline points='22 12 18 12 15 21 9 3 6 12 2 12'/>",
    "models": "<line x1='18' y1='20' x2='18' y2='10'/><line x1='12' y1='20' x2='12' y2='4'/><line x1='6' y1='20' x2='6' y2='14'/>",
    "maintenance": "<path d='M9 4h6v3H9z'/><path d='M7 5H5v16h14V5h-2'/>",
}

PAGES = {
    "overview": ("Overview", "/", "Plant overview", "Live model health, risk share & priority alerts.", True, tab_overview),
    "machine": ("Machines", "/machine", "Machine failure risk", "Operating envelope & highest-risk machines.", True, tab_machine),
    "equipment": ("Equipment", "/equipment", "Equipment fault detection", "Site fault heatmap & critical readings.", True, tab_equipment),
    "sensors": ("Sensors", "/sensors", "Sensor anomaly watch", "Live anomaly trajectory with alert thresholds.", True, tab_sensors),
    "models": ("Models", "/models", "Model performance", "Scorecards, confusion matrices & feature importance.", False, lambda s, u: tab_models()),
    "maintenance": ("History", "/maintenance", "Maintenance history", "Work orders, corrective ratios & open queue.", False, lambda s, u: tab_maintenance()),
}
PATH_TO_KEY = {p[1]: k for k, p in PAGES.items()}


def page_for(pathname):
    return PATH_TO_KEY.get((pathname or "/").rstrip("/") or "/", "overview")


app = Dash(__name__, title="Industrial maintenance — IDBI BOURASS & NEBACH", suppress_callback_exceptions=True)

app.layout = html.Div(
    className="shell",
    children=[
        dcc.Location(id="url"),
        html.Header(
            className="topnav",
            children=[
                html.Div(
                    className="brand",
                    children=[
                        html.Div(icon(ICONS["machine"], "brand-ico", color="#ffffff"), className="brand-mark"),
                        html.Div([
                            html.Div("Industrial Maintenance", className="brand-name"),
                            html.Div("IDBI BOURASS & NEBACH", className="brand-sub"),
                        ]),
                    ],
                ),
                html.Nav(
                    className="nav-pills",
                    children=[
                        dcc.Link(href=p[1], id=f"nav-{k}", className="nav-link", children=[icon(ICONS[k]), html.Span(p[0])])
                        for k, p in PAGES.items()
                    ],
                ),
                html.Div(
                    className="nav-right",
                    children=[
                        html.Div(className="live-pill", children=[html.Span(className="live-dot"), html.Span(id="clock")]),
                        html.Button("Refresh", id="refresh", n_clicks=0, className="btn"),
                    ],
                ),
            ],
        ),
        html.Div(
            className="subbar",
            children=[
                html.Div(
                    className="page-head",
                    children=[
                        html.Div([html.H1(id="page-title", style={"display": "inline"}), html.Span(id="updated", className="page-meta")]),
                        html.Div(id="page-sub", className="page-sub"),
                    ],
                ),
                html.Div(
                    id="filters",
                    className="filters",
                    children=[
                        html.Span("Source", className="flabel"),
                        dcc.RadioItems(
                            id="source",
                            value="all",
                            inline=True,
                            className="seg",
                            options=[{"label": "All", "value": "all"}, {"label": "Batch", "value": "batch"}, {"label": "Stream", "value": "stream"}],
                        ),
                        dcc.Checklist(id="unseen", value=[], inline=True, className="check", options=[{"label": " Unseen rows only", "value": "yes"}]),
                    ],
                ),
            ],
        ),
        html.Main(id="content", className="content"),
        dcc.Interval(id="tick", interval=REFRESH_SECONDS * 1000, n_intervals=0),
    ],
)


@app.callback([Output(f"nav-{k}", "className") for k in PAGES], Input("url", "pathname"))
def highlight_menu(pathname):
    current = page_for(pathname)
    return ["nav-link active" if k == current else "nav-link" for k in PAGES]


@app.callback(
    Output("content", "children"),
    Output("updated", "children"),
    Output("page-title", "children"),
    Output("page-sub", "children"),
    Output("filters", "style"),
    Input("url", "pathname"),
    Input("source", "value"),
    Input("unseen", "value"),
    Input("tick", "n_intervals"),
    Input("refresh", "n_clicks"),
)
def render(pathname, source, unseen, _tick, _clicks):
    if any(t["prop_id"].startswith("refresh") for t in callback_context.triggered):
        _cache.clear()
    key = page_for(pathname)
    label, _, title, sub, uses_filters, builder = PAGES[key]
    stamp = f"· updated {datetime.now():%H:%M:%S}"
    filters_style = {} if uses_filters else {"display": "none"}
    try:
        content = builder(source, bool(unseen))
    except DashboardError as error:
        content = [html.Div(f"{error}", className="msg err")]
    except Exception as error:
        content = [html.Div(f"Unexpected error in '{label}': {type(error).__name__}: {error}", className="msg err")]
    return content, stamp, title, sub, filters_style


if __name__ == "__main__":
    run = getattr(app, "run", None) or app.run_server
    run(host="127.0.0.1", port=int(os.getenv("DASHBOARD_PORT", "8050")), debug=False)