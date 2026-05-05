import os
import time

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(
    page_title="ETL Pipeline — Cotações B3",
    page_icon="📈",
    layout="wide",
)

REFRESH_INTERVAL = 30


@st.cache_resource
def get_conn():
    conn = psycopg2.connect(os.environ["POSTGRES_DSN"])
    conn.autocommit = True
    return conn


def load_quotes() -> pd.DataFrame:
    conn = get_conn()
    df = pd.read_sql(
        """
        SELECT
            symbol,
            price,
            currency,
            to_timestamp(timestamp_epoch)::timestamp AS time,
            inserted_at::timestamp AS inserted_at
        FROM stock_quotes
        ORDER BY inserted_at DESC
        """,
        conn,
    )
    df["time"] = pd.to_datetime(df["time"])
    df["inserted_at"] = pd.to_datetime(df["inserted_at"])
    return df


def load_latest() -> pd.DataFrame:
    conn = get_conn()
    df = pd.read_sql(
        """
        SELECT DISTINCT ON (symbol)
            symbol, price, currency,
            to_timestamp(timestamp_epoch)::timestamp AS time
        FROM stock_quotes
        ORDER BY symbol, timestamp_epoch DESC
        """,
        conn,
    )
    df["time"] = pd.to_datetime(df["time"])
    return df


# ── Header ────────────────────────────────────────────────────────────────────

st.title("📈 Real-time ETL Pipeline — Cotações B3")
st.caption(
    "Dados ingeridos da [Brapi](https://brapi.dev) via Kafka → PostgreSQL. "
    f"Atualização automática a cada {REFRESH_INTERVAL}s."
)

st.divider()

# ── Load data ─────────────────────────────────────────────────────────────────

try:
    df = load_quotes()
    latest = load_latest()
except Exception as exc:
    st.error(f"Erro ao conectar ao banco de dados: {exc}")
    st.stop()

if df.empty:
    st.warning("Nenhuma cotação registrada ainda. O pipeline está rodando?")
    time.sleep(REFRESH_INTERVAL)
    st.rerun()

# ── Metric cards ──────────────────────────────────────────────────────────────

cols = st.columns(len(latest))
for col, (_, row) in zip(cols, latest.iterrows()):
    col.metric(
        label=f"**{row['symbol']}**",
        value=f"R$ {row['price']:.2f}",
        help=f"Última atualização: {row['time']}",
    )

st.divider()

# ── Price chart ───────────────────────────────────────────────────────────────

st.subheader("Histórico de Preços por Ticker")

chart_data = df[["time", "symbol", "price"]].copy()
chart_data["time"] = pd.to_datetime(chart_data["time"])
if chart_data["time"].dt.tz is not None:
    chart_data["time"] = chart_data["time"].dt.tz_convert("UTC").dt.tz_localize(None)

if chart_data["time"].nunique() > 1:
    chart = (
        alt.Chart(chart_data)
        .mark_line(point=True)
        .encode(
            x=alt.X("time:T", title="Horário", axis=alt.Axis(format="%H:%M")),
            y=alt.Y(
                "price:Q",
                title="Preço (R$)",
                scale=alt.Scale(zero=False, padding=10),
            ),
            color=alt.Color("symbol:N", title="Ticker"),
            tooltip=[
                alt.Tooltip("time:T", title="Horário", format="%H:%M:%S"),
                alt.Tooltip("symbol:N", title="Ticker"),
                alt.Tooltip("price:Q", title="Preço (R$)", format=".2f"),
            ],
        )
        .properties(height=350)
        .interactive()
    )
    st.altair_chart(chart, use_container_width=True)
else:
    st.info(
        "Histórico disponível quando o pregão estiver aberto e múltiplas cotações "
        "forem registradas (timestamps distintos)."
    )

st.divider()

# ── Data table ────────────────────────────────────────────────────────────────

st.subheader(f"Registros no PostgreSQL ({len(df)} total)")

st.dataframe(
    df.rename(columns={
        "symbol": "Ticker",
        "price": "Preço (R$)",
        "currency": "Moeda",
        "time": "Horário da Cotação",
        "inserted_at": "Inserido em",
    }),
    use_container_width=True,
    hide_index=True,
)

# ── Footer & auto-refresh ─────────────────────────────────────────────────────

st.divider()

placeholder = st.empty()
for remaining in range(REFRESH_INTERVAL, 0, -1):
    placeholder.caption(f"Próxima atualização em {remaining}s...")
    time.sleep(1)

st.rerun()
