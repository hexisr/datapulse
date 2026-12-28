"""DataPulse Streamlit dashboard.

Reads only from the Gold marts (plus the persisted quality report), so the UI
stays decoupled from raw/Bronze structure. Launch with:

    datapulse dashboard --db data/warehouse.duckdb
"""

from __future__ import annotations

import json
import os
from datetime import date
from pathlib import Path
from typing import Any

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

DEFAULT_DB = "data/warehouse.duckdb"
DEFAULT_QUALITY_REPORT = "data/reports/quality/quality_report.json"

STAGE_ORDER = ["page_view", "product_view", "add_to_cart", "checkout_started", "order_paid"]
STAGE_LABELS = {
    "page_view": "浏览",
    "product_view": "商详",
    "add_to_cart": "加购",
    "checkout_started": "结算",
    "order_paid": "支付",
}
STAGE_LABELS_ORDER = [STAGE_LABELS[stage] for stage in STAGE_ORDER]

COLOR_PRIMARY = "#2563eb"
COLOR_BAR = "#bfdbfe"
COLOR_TEXT = "#0f172a"


@st.cache_data(ttl=30, show_spinner=False)
def load_coverage(db_path: str) -> tuple[date, date, date] | None:
    conn = duckdb.connect(db_path, read_only=True)
    try:
        row = conn.execute(
            "SELECT MIN(date), MAX(date) FROM gold.daily_metrics"
        ).fetchone()
        default_start = conn.execute(
            "SELECT MIN(date) FROM gold.daily_metrics "
            "WHERE created_orders > 0 OR paid_orders > 0"
        ).fetchone()[0]
    finally:
        conn.close()
    if row is None or row[0] is None or row[1] is None:
        return None
    return row[0], row[1], default_start or row[0]


@st.cache_data(ttl=30, show_spinner=False)
def load_dashboard_data(
    db_path: str, start_date: date, end_date: date
) -> dict[str, pd.DataFrame]:
    conn = duckdb.connect(db_path, read_only=True)
    try:
        params = [start_date, end_date]
        return {
            "daily": conn.execute(
                "SELECT * FROM gold.daily_metrics "
                "WHERE date BETWEEN ? AND ? ORDER BY date",
                params,
            ).df(),
            "funnel": conn.execute(
                "SELECT * FROM gold.funnel_daily "
                "WHERE date BETWEEN ? AND ? ORDER BY date, stage_order",
                params,
            ).df(),
            "retention": conn.execute(
                "SELECT * FROM gold.retention_cohort "
                "WHERE cohort_date BETWEEN ? AND ? ORDER BY cohort_date, day_number",
                params,
            ).df(),
            "hourly": conn.execute(
                "SELECT * FROM gold.hourly_metrics "
                "WHERE date BETWEEN ? AND ? ORDER BY date, hour",
                params,
            ).df(),
        }
    finally:
        conn.close()


@st.cache_data(ttl=30, show_spinner=False)
def load_quality_report(path: str) -> dict[str, Any] | None:
    report_path = Path(path)
    if not report_path.exists():
        return None
    try:
        return json.loads(report_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def _money(cents: float) -> str:
    return f"¥{cents / 100:,.0f}"


def _percent(value: float) -> str:
    return f"{value * 100:.1f}%"


def _daily_trend_chart(daily: pd.DataFrame) -> Any:
    trend = daily.copy()
    trend["date"] = pd.to_datetime(trend["date"])
    trend["gmv_yuan"] = trend["gmv_cents"] / 100
    base = alt.Chart(trend)
    area = base.mark_area(color=COLOR_PRIMARY, opacity=0.10).encode(
        x=alt.X("date:T", title="日期"),
        y=alt.Y("gmv_yuan:Q", title="GMV（元）"),
    )
    line = base.mark_line(
        color=COLOR_PRIMARY,
        strokeWidth=2.6,
        point=alt.OverlayMarkDef(color=COLOR_PRIMARY, filled=True, size=55),
    ).encode(
        x=alt.X("date:T", title="日期"),
        y=alt.Y("gmv_yuan:Q", title="GMV（元）"),
        tooltip=[
            alt.Tooltip("date:T", title="日期", format="%Y-%m-%d"),
            alt.Tooltip("gmv_yuan:Q", title="GMV（元）", format=",.2f"),
            alt.Tooltip("paid_orders:Q", title="支付订单"),
            alt.Tooltip("paying_users:Q", title="付费用户"),
            alt.Tooltip("aov_cents:Q", title="客单价（分）"),
        ],
    )
    return alt.layer(area, line).properties(
        height=310, title="每日 GMV 趋势（按支付日归属）"
    )


def _funnel_chart(funnel_agg: pd.DataFrame) -> Any:
    chart_data = funnel_agg.copy()
    chart_data["sessions_label"] = chart_data["sessions"].map(lambda v: f"{int(v):,}")
    base = alt.Chart(chart_data)
    bars = base.mark_bar(
        color="#3b82f6", cornerRadiusTopLeft=5, cornerRadiusTopRight=5
    ).encode(
        x=alt.X(
            "stage_label:N",
            title=None,
            sort=STAGE_LABELS_ORDER,
            axis=alt.Axis(labelAngle=0),
        ),
        y=alt.Y("sessions:Q", title="会话数"),
        tooltip=[
            alt.Tooltip("stage_label:N", title="环节"),
            alt.Tooltip("sessions:Q", title="会话数", format=","),
        ],
    )
    labels = base.mark_text(dy=-10, color=COLOR_TEXT, fontSize=11).encode(
        x=alt.X("stage_label:N", sort=STAGE_LABELS_ORDER),
        y=alt.Y("sessions:Q"),
        text=alt.Text("sessions_label:N"),
    )
    return alt.layer(bars, labels).properties(
        height=310, title="会话转化漏斗（所选期间）"
    )


def _retention_heatmap(retention: pd.DataFrame) -> Any:
    data = retention.copy()
    data["cohort_date"] = pd.to_datetime(data["cohort_date"])
    data["cohort_label"] = data["cohort_date"].dt.strftime("%m-%d")
    cohort_order = sorted(data["cohort_label"].unique().tolist())
    data["day_label"] = "D" + data["day_number"].astype(int).astype(str)
    data["retention_pct"] = data["retention_rate"] * 100
    day_sort = [f"D{index}" for index in range(8)]
    base = alt.Chart(data)
    heat = base.mark_rect(stroke="#ffffff", strokeWidth=1.2).encode(
        x=alt.X(
            "cohort_label:N",
            title="首购日队列",
            sort=cohort_order,
            axis=alt.Axis(labelAngle=-30),
        ),
        y=alt.Y("day_label:N", title=None, sort=day_sort),
        color=alt.Color(
            "retention_pct:Q",
            title="留存率 (%)",
            scale=alt.Scale(scheme="blues", domain=[0, 100]),
            legend=alt.Legend(format=".0f"),
        ),
        tooltip=[
            alt.Tooltip("cohort_date:T", title="首购日", format="%Y-%m-%d"),
            alt.Tooltip("day_label:N", title="距首购"),
            alt.Tooltip("cohort_size:Q", title="队列人数"),
            alt.Tooltip("retained_users:Q", title="留存人数"),
            alt.Tooltip("retention_pct:Q", title="留存率 (%)", format=".2f"),
        ],
    )
    labels = base.mark_text(fontSize=10).encode(
        x=alt.X("cohort_label:N", sort=cohort_order),
        y=alt.Y("day_label:N", sort=day_sort),
        text=alt.Text("retention_pct:Q", format=".1f"),
        color=alt.condition(
            alt.datum.retention_pct > 55,
            alt.value("#ffffff"),
            alt.value("#0f172a"),
        ),
    )
    return alt.layer(heat, labels).properties(
        height=330, title="首次支付队列留存（D0–D7）"
    )


def _hourly_chart(hourly: pd.DataFrame) -> Any:
    data = hourly.groupby("hour", as_index=False)[
        ["events", "paid_orders", "gmv_cents"]
    ].sum()
    data = data.set_index("hour").reindex(range(24), fill_value=0).reset_index()
    data["gmv_yuan"] = data["gmv_cents"] / 100
    base = alt.Chart(data)
    x_axis = alt.X(
        "hour:Q",
        title="小时（Asia/Shanghai）",
        scale=alt.Scale(domain=[0, 23]),
        axis=alt.Axis(values=list(range(0, 24, 2))),
    )
    bars = base.mark_bar(color=COLOR_BAR).encode(
        x=x_axis,
        y=alt.Y("gmv_yuan:Q", title="GMV（元）", axis=alt.Axis(orient="left")),
        tooltip=[
            alt.Tooltip("hour:Q", title="小时", format="d"),
            alt.Tooltip("gmv_yuan:Q", title="GMV（元）", format=",.2f"),
            alt.Tooltip("paid_orders:Q", title="支付订单"),
        ],
    )
    line = base.mark_line(
        color="#1d4ed8",
        strokeWidth=2.4,
        point=alt.OverlayMarkDef(color="#1d4ed8", size=40),
    ).encode(
        x=x_axis,
        y=alt.Y("events:Q", title="事件数", axis=alt.Axis(orient="right")),
        tooltip=[
            alt.Tooltip("hour:Q", title="小时", format="d"),
            alt.Tooltip("events:Q", title="事件数", format=","),
        ],
    )
    return alt.layer(bars, line).resolve_scale(y="independent").properties(
        height=330, title="分时流量与成交（所选期间合计）"
    )


def _sidebar(
    db_path: str,
    min_date: date,
    max_date: date,
    default_start: date,
    quality: dict[str, Any] | None,
) -> tuple[date, date]:
    st.sidebar.markdown("## DataPulse")
    st.sidebar.caption("本地优先的电商数据管道与指标平台")
    st.sidebar.markdown("---")
    selected = st.sidebar.date_input(
        "业务日期范围",
        value=(default_start, max_date),
        min_value=min_date,
        max_value=max_date,
        format="YYYY-MM-DD",
    )
    if isinstance(selected, (tuple, list)):
        if len(selected) == 2:
            start_date, end_date = selected
        elif len(selected) == 1:
            start_date = end_date = selected[0]
        else:
            start_date, end_date = min_date, max_date
    else:
        start_date = end_date = selected

    if st.sidebar.button("刷新数据", width="stretch"):
        st.cache_data.clear()
        st.rerun()

    st.sidebar.markdown("---")
    if quality:
        status = str(quality.get("status", "fail")).upper()
        color = "#15803d" if status == "PASS" else "#b91c1c"
        st.sidebar.markdown(
            f"**质量门禁** <span style='color:{color};font-weight:700'>{status}</span>",
            unsafe_allow_html=True,
        )
        datasets = quality.get("datasets", [])
        checks = [check for dataset in datasets for check in dataset.get("checks", [])]
        failed_errors = sum(
            1
            for check in checks
            if check.get("status") == "fail" and check.get("severity") == "error"
        )
        st.sidebar.caption(
            f"{len(datasets)} 张表 · {len(checks)} 项检查 · "
            f"{failed_errors} 项阻断失败"
        )
    else:
        st.sidebar.warning("尚未找到质量报告，请运行 `datapulse quality`。")

    st.sidebar.markdown("---")
    st.sidebar.caption(
        "口径提示：GMV / 支付订单按 paid_date 归属；流量、漏斗按 event_date "
        "归属；迟到事件已归入正确业务日。"
    )
    st.sidebar.caption(f"数据库：`{Path(db_path).name}`")
    return start_date, end_date


def _quality_panel(report: dict[str, Any] | None) -> None:
    st.markdown("## 数据质量门禁")
    if not report:
        st.info("尚未生成质量报告。请运行 `datapulse quality` 后刷新。")
        return
    datasets = report.get("datasets", [])
    checks = [check for dataset in datasets for check in dataset.get("checks", [])]
    failed_errors = sum(
        1
        for check in checks
        if check.get("status") == "fail" and check.get("severity") == "error"
    )
    failed_warnings = sum(
        1
        for check in checks
        if check.get("status") == "fail" and check.get("severity") == "warn"
    )
    cols = st.columns(4)
    cols[0].metric("门禁状态", str(report.get("status", "unknown")).upper(), border=True)
    cols[1].metric("受检数据集", f"{len(datasets)}", border=True)
    cols[2].metric("检查项", f"{len(checks)}", border=True)
    cols[3].metric(
        "阻断失败 / 告警", f"{failed_errors} / {failed_warnings}", border=True
    )

    rows: list[dict[str, Any]] = []
    for dataset in datasets:
        dataset_checks = dataset.get("checks", [])
        rows.append(
            {
                "数据集": dataset.get("dataset", "-"),
                "状态": str(dataset.get("status", "-")).upper(),
                "行数": dataset.get("total_rows", 0),
                "检查项": len(dataset_checks),
                "失败项": sum(
                    1 for check in dataset_checks if check.get("status") == "fail"
                ),
            }
        )
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
    st.caption(f"报告生成时间：{report.get('generated_at', '-')}（UTC）")


def main() -> None:
    st.set_page_config(
        page_title="DataPulse · 数据驾驶舱",
        page_icon="📊",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    st.markdown(
        """
        <style>
        .block-container { padding-top: 2.2rem; padding-bottom: 2.5rem; }
        h1 { letter-spacing: -0.02em; }
        </style>
        """,
        unsafe_allow_html=True,
    )

    db_path = os.environ.get("DATAPULSE_DB", DEFAULT_DB)
    report_path = os.environ.get("DATAPULSE_QUALITY_REPORT", DEFAULT_QUALITY_REPORT)
    quality = load_quality_report(report_path)

    try:
        coverage = load_coverage(db_path)
    except (duckdb.Error, OSError) as exc:
        st.error(f"无法读取 Gold 指标表：{exc}")
        st.markdown(
            "请先在项目根目录依次运行：\n\n"
            "```powershell\ndatapulse generate\n"
            "datapulse ingest\n"
            "datapulse transform\n"
            "datapulse gold\n"
            "datapulse quality\n```"
        )
        st.stop()

    if coverage is None:
        st.warning("Gold 指标表为空。请先运行 `datapulse gold`。")
        st.stop()

    min_date, max_date, default_start = coverage
    start_date, end_date = _sidebar(
        db_path, min_date, max_date, default_start, quality
    )
    if start_date > end_date:
        st.error("开始日期不能晚于结束日期。")
        st.stop()

    try:
        data = load_dashboard_data(db_path, start_date, end_date)
    except (duckdb.Error, OSError) as exc:
        st.error(f"加载指标数据失败：{exc}")
        st.stop()

    daily = data["daily"]
    funnel_daily = data["funnel"]
    retention = data["retention"]
    hourly = data["hourly"]
    if daily.empty:
        st.warning("所选日期范围内没有数据，请调整日期范围。")
        st.stop()

    st.title("DataPulse · 电商数据驾驶舱")
    st.caption(
        f"数据区间：{start_date} ~ {end_date} ｜ 本地 Parquet + DuckDB ｜ "
        "Landing → Bronze → Silver → Gold ｜ 金额单位：人民币元"
    )

    funnel_agg = (
        funnel_daily.groupby(["stage_order", "stage"], as_index=False)["sessions"]
        .sum()
        .sort_values("stage_order")
    )
    funnel_agg["stage_label"] = funnel_agg["stage"].map(STAGE_LABELS)
    funnel_counts = {
        str(row.stage): int(row.sessions)
        for row in funnel_agg.itertuples(index=False)
    }
    page_sessions = funnel_counts.get("page_view", 0)
    paid_sessions = funnel_counts.get("order_paid", 0)
    paid_orders = int(daily["paid_orders"].sum())
    gmv_cents = int(daily["gmv_cents"].sum())
    units_sold = int(daily["units_sold"].sum())
    created_orders = int(daily["created_orders"].sum())
    cancelled_orders = int(daily["cancelled_orders"].sum())
    aov_cents = gmv_cents / paid_orders if paid_orders else 0
    conversion = paid_sessions / page_sessions if page_sessions else 0.0
    cancel_rate = cancelled_orders / created_orders if created_orders else 0.0

    kpi = st.columns(6)
    kpi[0].metric(
        "GMV",
        _money(gmv_cents),
        help="已支付订单金额合计，按支付日 paid_date 归属。",
        border=True,
    )
    kpi[1].metric(
        "支付订单",
        f"{paid_orders:,}",
        help="所选期间内状态为 paid 的订单数，按支付日归属。",
        border=True,
    )
    kpi[2].metric(
        "销售件数",
        f"{units_sold:,}",
        help="已支付订单中的商品件数合计。",
        border=True,
    )
    kpi[3].metric(
        "客单价（AOV）",
        _money(aov_cents),
        help="GMV ÷ 支付订单数。",
        border=True,
    )
    kpi[4].metric(
        "会话支付转化率",
        _percent(conversion),
        help="完成支付的会话数 ÷ 有 page_view 的会话数（会话级漏斗）。",
        border=True,
    )
    kpi[5].metric(
        "订单取消率",
        _percent(cancel_rate),
        help="cancelled 订单数 ÷ 所选期间创建的订单数。",
        border=True,
    )

    left, right = st.columns([1.55, 1], gap="large")
    with left:
        st.altair_chart(_daily_trend_chart(daily), width="stretch")
    with right:
        if not funnel_agg.empty:
            st.altair_chart(_funnel_chart(funnel_agg), width="stretch")
            steps = []
            for index in range(1, len(funnel_agg)):
                previous = int(funnel_agg.iloc[index - 1]["sessions"])
                current = int(funnel_agg.iloc[index]["sessions"])
                rate = current / previous if previous else 0.0
                prev_label = funnel_agg.iloc[index - 1]["stage_label"]
                cur_label = funnel_agg.iloc[index]["stage_label"]
                steps.append(f"{prev_label}→{cur_label} {rate:.1%}")
            st.caption("相邻环节转化：" + " · ".join(steps))
        else:
            st.info("所选期间没有漏斗数据。")

    left2, right2 = st.columns(2, gap="large")
    with left2:
        if not retention.empty:
            st.altair_chart(_retention_heatmap(retention), width="stretch")
            st.caption(
                "队列：用户在数据窗口内的首次支付日（筛选按队列日期）；"
                "Dn = 首购后第 n 天再次支付；仅展示可观测到的日期偏移。"
            )
        else:
            st.info("所选期间没有可展示的留存队列。")
    with right2:
        if not hourly.empty:
            st.altair_chart(_hourly_chart(hourly), width="stretch")
            st.caption("柱：按小时汇总的 GMV；线：按小时汇总的事件数。")
        else:
            st.info("所选期间没有分时数据。")

    with st.expander("日指标明细与导出"):
        detail = pd.DataFrame(
            {
                "日期": pd.to_datetime(daily["date"]).dt.strftime("%Y-%m-%d"),
                "GMV（元）": (daily["gmv_cents"] / 100).round(2),
                "支付订单": daily["paid_orders"],
                "付费用户": daily["paying_users"],
                "销售件数": daily["units_sold"],
                "客单价（元）": (daily["aov_cents"] / 100).round(2),
                "创建订单": daily["created_orders"],
                "取消订单": daily["cancelled_orders"],
                "取消率": (daily["cancel_rate"] * 100).round(2),
                "事件数": daily["events"],
                "会话数": daily["sessions"],
                "会话支付转化率": (daily["session_conversion_rate"] * 100).round(2),
            }
        )
        st.dataframe(detail, hide_index=True, width="stretch")
        st.download_button(
            "下载日指标 CSV",
            data=detail.to_csv(index=False).encode("utf-8-sig"),
            file_name="datapulse_daily_metrics.csv",
            mime="text/csv",
        )

    _quality_panel(quality)
    st.markdown("---")
    st.caption(
        "DataPulse · 本地优先的数据工程作品集 · "
        "数据源为合成电商数据，所有指标均来自 Gold 指标表。"
    )


main()
