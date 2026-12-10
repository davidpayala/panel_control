"""
views/estadisticas.py — Módulo ESTADÍSTICAS.

Pestañas:
  📌 Resumen   — el año en curso de un vistazo: ventas, clientes y web vs año anterior.
  💰 Ventas    — año o últimos 12 meses: por mes, por línea, productos, envíos, días.
  👥 Clientes  — nuevos / que vuelven / de años anteriores, recompra, mejores clientes.
  🔎 SEO y web — Google orgánico (Search Console), visitas (Analytics), Google Shopping.
  📣 Redes     — TikTok, Facebook e Instagram por mes.
  📦 Stock     — almacén actual y evolución histórica.
  🗂️ Histórico — años 2020 → hoy (registros en Excel + panel) y comparación mes a mes.

Los datos de ventas del panel están completos desde enero de 2026; los de años anteriores
vienen de los Excel de pedidos (ventas_historicas): 2020–2023 completos, 2024–2025 parciales.
Las métricas web las guarda recurrente/web_metricas.py (cron diario 06:40).
"""
from datetime import date

import altair as alt
import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine

try:
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE DetalleVenta ADD COLUMN IF NOT EXISTS macro_categoria VARCHAR(50)"))
        conn.execute(text("ALTER TABLE Productos ADD COLUMN IF NOT EXISTS macro_categoria VARCHAR(100)"))
except Exception:
    pass

# ------------------------------------------------------------------------------
# Constantes y estilo
# ------------------------------------------------------------------------------
DATOS_COMPLETOS_DESDE = date(2026, 1, 1)        # ventas del panel completas desde aquí
ANIOS_HIST_COMPLETOS = {2020, 2021, 2022, 2023}  # Excel de pedidos completos
MESES = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"]
DIAS = ["Lunes", "Martes", "Miércoles", "Jueves", "Viernes", "Sábado", "Domingo"]

# Paleta categórica validada (orden fijo; el color sigue a la entidad, no al rango)
C_AZUL, C_NARANJA, C_AQUA, C_AMARILLO, C_MAGENTA, C_VERDE = (
    "#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300")
C_GRIS = "#a3a29c"                                # año anterior / dato incompleto
COLOR_MACRO = {"Lentes": C_AZUL, "Pelucas": C_NARANJA, "Otros": C_AQUA}
COLOR_CLIENTE = {"Nuevo": C_AZUL, "Ya compró en 2026": C_AQUA, "Cliente de años anteriores": C_NARANJA}

CASE_MACRO = """
    CASE
        WHEN prod.macro_categoria ILIKE 'peluca%' OR d.sku ILIKE 'WB-%' OR d.sku ILIKE 'WIG-%'
             OR d.descripcion ILIKE '[Pelucas]%' THEN 'Pelucas'
        WHEN d.descripcion ILIKE '[Otros]%' OR d.sku IS NULL THEN 'Otros'
        ELSE 'Lentes'
    END
"""


def _sumar_meses(d, n):
    m = d.month - 1 + n
    return date(d.year + m // 12, m % 12 + 1, 1)


def _mes_txt(d):
    return f"{MESES[d.month - 1]} {str(d.year)[2:]}"


def _soles(v):
    return f"S/ {v:,.0f}"


def _num(v):
    return f"{v:,.0f}"


def _pct(act, prev):
    if not prev:
        return None
    return f"{(act - prev) / prev * 100:+.0f}%"


def _periodo(opcion, hoy):
    """(inicio, fin_exclusivo, etiqueta) para 'Año AAAA' o 'Últimos 12 meses'."""
    mes_actual = date(hoy.year, hoy.month, 1)
    if opcion == "Últimos 12 meses":
        ini = _sumar_meses(mes_actual, -12)
        nota = " · antes de ene 26 los datos del panel están incompletos" if ini < DATOS_COMPLETOS_DESDE else ""
        return ini, mes_actual, f"{_mes_txt(ini)} → {_mes_txt(_sumar_meses(mes_actual, -1))} (12 meses completos){nota}"
    anio = int(opcion.split()[-1])
    fin = min(date(anio + 1, 1, 1), _sumar_meses(mes_actual, 1))
    etiqueta = f"Año {anio}" + (f" (al {hoy.day} de {MESES[hoy.month - 1]})" if anio == hoy.year else "")
    return date(anio, 1, 1), fin, etiqueta


# ------------------------------------------------------------------------------
# Datos (cacheados 5 min)
# ------------------------------------------------------------------------------
@st.cache_data(ttl=300, show_spinner=False)
def _ventas():
    q = text("""
        SELECT v.id_venta, v.id_cliente, v.fecha_venta AS fecha, v.total_venta AS total,
               COALESCE(v.costo_envio, 0) AS envio, COALESCE(v.tipo_envio, 'Otros') AS tipo_envio
        FROM ventas v WHERE v.anulado = FALSE""")
    with engine.connect() as c:
        df = pd.read_sql(q, c)
    df["fecha"] = pd.to_datetime(df["fecha"])
    df["total"] = df["total"].astype(float)
    df["mes"] = df["fecha"].dt.to_period("M").dt.to_timestamp()
    return df


@st.cache_data(ttl=300, show_spinner=False)
def _detalle():
    q = text(f"""
        SELECT v.id_venta, v.fecha_venta AS fecha, d.sku, d.descripcion,
               {CASE_MACRO} AS macro, COALESCE(prod.categoria, 'Otros') AS categoria,
               d.cantidad, d.subtotal
        FROM ventas v
        JOIN detalleventa d ON v.id_venta = d.id_venta
        LEFT JOIN variantes var ON d.sku = var.sku
        LEFT JOIN productos prod ON var.id_producto = prod.id_producto
        WHERE v.anulado = FALSE""")
    with engine.connect() as c:
        df = pd.read_sql(q, c)
    df["fecha"] = pd.to_datetime(df["fecha"])
    df["subtotal"] = df["subtotal"].astype(float)
    df["mes"] = df["fecha"].dt.to_period("M").dt.to_timestamp()
    return df


@st.cache_data(ttl=600, show_spinner=False)
def _clientes_antiguos():
    """id_cliente que ya compraban antes de 2026 (Excel de pedidos, por id o por teléfono)."""
    q = text("""
        SELECT DISTINCT id_cliente FROM ventas_historicas WHERE id_cliente IS NOT NULL
        UNION
        SELECT DISTINCT t.id_cliente FROM telefonoscliente t
        JOIN ventas_historicas h ON h.telefono ~ '\\d{9}'
         AND right(regexp_replace(h.telefono, '\\D', '', 'g'), 9) = right(regexp_replace(t.telefono, '\\D', '', 'g'), 9)""")
    with engine.connect() as c:
        return {r[0] for r in c.execute(q)}


@st.cache_data(ttl=600, show_spinner=False)
def _nombres_clientes():
    with engine.connect() as c:
        df = pd.read_sql(text("""SELECT id_cliente, COALESCE(NULLIF(nombre_corto, ''), NULLIF(TRIM(CONCAT(nombre, ' ', apellido)), ''),
                                        'Cliente ' || id_cliente) AS nombre FROM clientes"""), c)
    return dict(zip(df.id_cliente, df.nombre))


@st.cache_data(ttl=600, show_spinner=False)
def _historico_anual():
    with engine.connect() as c:
        df = pd.read_sql(text("""SELECT fecha, monto, lentes, pelucas, accesorios, snacks FROM ventas_historicas
                                 WHERE fecha < :d"""), c, params={"d": DATOS_COMPLETOS_DESDE})
    df["fecha"] = pd.to_datetime(df["fecha"])
    df["monto"] = df["monto"].astype(float)
    return df


@st.cache_data(ttl=300, show_spinner=False)
def _web():
    with engine.connect() as c:
        if not c.execute(text("SELECT to_regclass('public.web_metricas_mensual')")).scalar():
            return pd.DataFrame(columns=["mes", "fuente", "clave", "valor"]), {}, None
        df = pd.read_sql(text("SELECT mes, fuente, clave, valor FROM web_metricas_mensual"), c)
        tops = {r.clave: r.datos for r in c.execute(text("SELECT clave, datos FROM web_metricas_top"))}
        act = c.execute(text("SELECT MAX(actualizado) FROM web_metricas_mensual")).scalar()
    df["mes"] = pd.to_datetime(df["mes"])
    df["valor"] = df["valor"].astype(float)
    return df, tops, act


@st.cache_data(ttl=300, show_spinner=False)
def _redes():
    with engine.connect() as c:
        tk = pd.read_sql(text("SELECT video_id, publicado, titulo, vistas, me_gusta, comentarios, compartidos, url "
                              "FROM tiktok_videos"), c)
        mp = pd.read_sql(text("SELECT fecha, red, tipo, metricas FROM meta_posts"), c)
    tk["publicado"] = pd.to_datetime(tk["publicado"])
    mp["fecha"] = pd.to_datetime(mp["fecha"])
    return tk, mp


def _serie_web(df, fuente, clave):
    s = df[(df.fuente == fuente) & (df.clave == clave)].set_index("mes")["valor"].sort_index()
    s.index = [d.date() for d in s.index]
    return s


def _yoy(serie, anio, hoy):
    """Compara el año con el anterior SOLO en meses completos con datos en ambos años.
    Devuelve (total_año_hasta_hoy, actual_comparable, anterior_comparable, meses_comunes)."""
    mes_actual = date(hoy.year, hoy.month, 1)
    total = sum(v for m, v in serie.items() if m.year == anio)
    comunes = [m for m in serie.index if m.year == anio and m < mes_actual
               and date(anio - 1, m.month, 1) in serie.index and serie[date(anio - 1, m.month, 1)] > 0]
    act = sum(serie[m] for m in comunes)
    prev = sum(serie[date(anio - 1, m.month, 1)] for m in comunes)
    return total, act, prev, comunes


def _rango_meses(meses):
    if not meses:
        return ""
    meses = sorted(meses)
    return MESES[meses[0].month - 1] if len(meses) == 1 else f"{MESES[meses[0].month - 1]}–{MESES[meses[-1].month - 1]}"


# ------------------------------------------------------------------------------
# Gráficos (Altair; marcas finas, esquinas redondeadas, tooltip siempre)
# ------------------------------------------------------------------------------
def _mostrar(chart):
    st.altair_chart(chart.configure_view(stroke=None).configure_axis(grid=True, gridOpacity=0.25, domain=False,
                                                                    labelFontSize=11, titleFontSize=11),
                    width="stretch")


def _barras_mensuales(df, y, titulo, fmt=",.0f", color=C_AZUL, alto=240):
    """df con columnas 'mes' (Timestamp) y y."""
    d = df.copy()
    d["Mes"] = d["mes"].apply(lambda x: _mes_txt(x.date() if hasattr(x, "date") else x))
    orden = d.sort_values("mes")["Mes"].tolist()
    return (alt.Chart(d, title=titulo).mark_bar(color=color, cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
            .encode(x=alt.X("Mes:N", sort=orden, title=None, axis=alt.Axis(labelAngle=0)),
                    y=alt.Y(f"{y}:Q", title=None, axis=alt.Axis(format=fmt)),
                    tooltip=[alt.Tooltip("Mes:N"), alt.Tooltip(f"{y}:Q", format=fmt)])
            .properties(height=alto))


def _barras_apiladas(df, color_col, y, titulo, colores, fmt=",.0f", alto=260):
    d = df.copy()
    d["Mes"] = d["mes"].apply(lambda x: _mes_txt(x.date()))
    orden = sorted(d["mes"].unique())
    orden = [_mes_txt(pd.Timestamp(x).date()) for x in orden]
    dominio = [k for k in colores if k in set(d[color_col])]
    return (alt.Chart(d, title=titulo).mark_bar()
            .encode(x=alt.X("Mes:N", sort=orden, title=None, axis=alt.Axis(labelAngle=0)),
                    y=alt.Y(f"{y}:Q", title=None, stack="zero", axis=alt.Axis(format=fmt)),
                    color=alt.Color(f"{color_col}:N", title=None,
                                    scale=alt.Scale(domain=dominio, range=[colores[k] for k in dominio]),
                                    legend=alt.Legend(orient="top")),
                    order=alt.Order(f"{color_col}:N"),
                    tooltip=[alt.Tooltip("Mes:N"), alt.Tooltip(f"{color_col}:N"), alt.Tooltip(f"{y}:Q", format=fmt)])
            .properties(height=alto))


def _comparar_anios(serie, anio, titulo, fmt=",.0f", alto=240, nota_parcial=None):
    """Barras agrupadas por mes: año (azul) vs año anterior (gris). serie: {date: valor}."""
    filas = []
    for m in range(1, 13):
        for a in (anio - 1, anio):
            v = serie.get(date(a, m, 1))
            if v is not None:
                filas.append({"Mes": MESES[m - 1], "Año": str(a), "Valor": float(v)})
    if not filas:
        return None
    d = pd.DataFrame(filas)
    return (alt.Chart(d, title=titulo).mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
            .encode(x=alt.X("Mes:N", sort=MESES, title=None, axis=alt.Axis(labelAngle=0)),
                    xOffset=alt.XOffset("Año:N", sort=[str(anio - 1), str(anio)]),
                    y=alt.Y("Valor:Q", title=None, axis=alt.Axis(format=fmt)),
                    color=alt.Color("Año:N", title=None, sort=[str(anio - 1), str(anio)],
                                    scale=alt.Scale(domain=[str(anio - 1), str(anio)], range=[C_GRIS, C_AZUL]),
                                    legend=alt.Legend(orient="top")),
                    tooltip=["Año:N", "Mes:N", alt.Tooltip("Valor:Q", format=fmt)])
            .properties(height=alto))


def _barras_h(df, cat, val, titulo=None, fmt=",.0f", color=C_AZUL):
    d = df.copy()
    alto = max(120, 24 * len(d))
    base = alt.Chart(d, title=titulo).encode(
        y=alt.Y(f"{cat}:N", sort="-x", title=None, axis=alt.Axis(labelLimit=220)),
        x=alt.X(f"{val}:Q", title=None, axis=alt.Axis(format=fmt)),
        tooltip=[alt.Tooltip(f"{cat}:N"), alt.Tooltip(f"{val}:Q", format=fmt)])
    barras = base.mark_bar(color=color, cornerRadiusTopRight=4, cornerRadiusBottomRight=4)
    etiquetas = base.mark_text(align="left", dx=4, fontSize=11).encode(text=alt.Text(f"{val}:Q", format=fmt))
    return (barras + etiquetas).properties(height=alto)


def _tabla(df, **kw):
    st.dataframe(df, hide_index=True, width="stretch", **kw)


# ------------------------------------------------------------------------------
# Render principal
# ------------------------------------------------------------------------------
def render_estadisticas():
    if "ESTADISTICAS" not in st.session_state.get('modulos', []) and st.session_state.get('rol') != 'Admin':
        st.error("No tienes acceso a este módulo.")
        return

    st.title("📊 Estadísticas")
    hoy = date.today()
    ventas, detalle = _ventas(), _detalle()

    anios = sorted({d.year for d in ventas["fecha"]} | {hoy.year}, reverse=True)
    anios = [a for a in anios if a >= DATOS_COMPLETOS_DESDE.year]
    opciones_periodo = [f"Año {a}" for a in anios] + ["Últimos 12 meses"]

    tabs = st.tabs(["📌 Resumen", "💰 Ventas", "👥 Clientes", "🔎 SEO y web", "📣 Redes", "📦 Stock", "🗂️ Histórico"])
    with tabs[0]:
        _tab_resumen(ventas, detalle, hoy)
    with tabs[1]:
        _tab_ventas(ventas, detalle, hoy, opciones_periodo)
    with tabs[2]:
        _tab_clientes(ventas, hoy, opciones_periodo)
    with tabs[3]:
        _tab_seo(hoy)
    with tabs[4]:
        _tab_redes(hoy)
    with tabs[5]:
        _tab_stock()
    with tabs[6]:
        _tab_historico(ventas, hoy)


# ------------------------------------------------------------------------------
# 📌 Resumen
# ------------------------------------------------------------------------------
def _tab_resumen(ventas, detalle, hoy):
    anio = hoy.year
    ini = date(anio, 1, 1)
    v = ventas[ventas.fecha.dt.date >= ini]
    d = detalle[detalle.fecha.dt.date >= ini]
    antiguos = _clientes_antiguos()

    st.subheader(f"🗓️ {anio} hasta hoy ({hoy.day} de {MESES[hoy.month - 1]})")
    prev = ventas[(ventas.fecha.dt.date >= date(anio - 1, 1, 1)) & (ventas.fecha.dt.date < date(anio - 1, hoy.month, hoy.day))]
    hay_prev = date(anio - 1, 1, 1) >= DATOS_COMPLETOS_DESDE

    def kpi(col, etiqueta, act, ant, fmt):
        col.metric(etiqueta, fmt(act), _pct(act, ant) if hay_prev else None,
                   help=None if hay_prev else f"Sin comparación: las ventas del panel están completas desde enero de {DATOS_COMPLETOS_DESDE.year}.")

    c = st.columns(5)
    kpi(c[0], "Ventas", v.total.sum(), prev.total.sum(), _soles)
    kpi(c[1], "Pedidos", len(v), len(prev), _num)
    kpi(c[2], "Ticket medio", v.total.mean() if len(v) else 0, prev.total.mean() if len(prev) else 0, _soles)
    kpi(c[3], "Unidades vendidas", d.cantidad.sum(), 0, _num)
    cli = v.id_cliente.dropna().unique()
    kpi(c[4], "Clientes", len(cli), prev.id_cliente.nunique(), _num)
    if not hay_prev:
        st.caption(f"La comparación de ventas con {anio - 1} no es posible (el panel tiene datos completos desde enero "
                   f"de {DATOS_COMPLETOS_DESDE.year}). En la pestaña 🗂️ Histórico puedes comparar con los años 2020–2023.")

    # Web vs año anterior (estas fuentes sí tienen 2025)
    web, _, _ = _web()
    if not web.empty:
        st.subheader(f"🌐 Web y Google: {anio} vs {anio - 1}")
        metr = [("Visitas a la web", "ga4", "sessions"), ("Visitantes", "ga4", "totalUsers"),
                ("Clics desde Google", "gsc", "clics"), ("Apariciones en Google", "gsc", "impresiones"),
                ("Clics en Google Shopping", "shopping", "clics")]
        c = st.columns(len(metr))
        for col, (etq, fuente, clave) in zip(c, metr):
            s = _serie_web(web, fuente, clave)
            total, act, ant, comunes = _yoy(s, anio, hoy)
            col.metric(etq, _num(total), _pct(act, ant) if comunes else None,
                       help=(f"Variación {anio} vs {anio - 1} comparando {_rango_meses(comunes)} (meses completos con "
                             f"datos en ambos años)." if comunes else f"Sin datos de {anio - 1} para comparar."))
        st.caption("La variación compara solo los meses completos que tienen datos en ambos años (pasa el ratón por el ❔).")

    st.divider()
    # Gráficos de los últimos 12 meses
    mes_actual = date(hoy.year, hoy.month, 1)
    ini12 = _sumar_meses(mes_actual, -11)
    vm = ventas[ventas.fecha.dt.date >= ini12].groupby("mes", as_index=False).agg(Ventas=("total", "sum"),
                                                                                    Pedidos=("id_venta", "count"))
    c1, c2 = st.columns(2)
    with c1:
        if not vm.empty:
            _mostrar(_barras_mensuales(vm, "Ventas", "Ventas por mes (S/) · últimos 12 meses"))
    with c2:
        s = _serie_web(web, "ga4", "sessions") if not web.empty else pd.Series(dtype=float)
        if len(s):
            sm = pd.DataFrame({"mes": [pd.Timestamp(m) for m in s.index if m >= ini12],
                               "Visitas": [v for m, v in s.items() if m >= ini12]})
            _mostrar(_barras_mensuales(sm, "Visitas", "Visitas a la web por mes · últimos 12 meses", color=C_AQUA))
    st.caption(f"El mes en curso ({_mes_txt(mes_actual)}) va hasta hoy, por eso se ve más bajo.")

    # Destacados del año
    st.subheader("⭐ Destacados del año")
    c = st.columns(4)
    vm_anio = v.groupby("mes")["total"].sum()
    vm_anio = vm_anio[[m.date() < mes_actual for m in vm_anio.index]] if len(vm_anio) else vm_anio
    if len(vm_anio):
        mejor = vm_anio.idxmax()
        c[0].metric("Mejor mes", _mes_txt(mejor.date()), _soles(vm_anio.max()), delta_color="off")
    if not d.empty:
        top_cat = d[d.macro != "Otros"].groupby("categoria")["subtotal"].sum().sort_values(ascending=False)
        if len(top_cat):
            c[1].metric("Subcategoría líder", top_cat.index[0], f"{top_cat.iloc[0] / top_cat.sum() * 100:.0f}% de lentes y pelucas",
                        delta_color="off")
        prod = d[d.sku.notna() & (d.macro != "Otros")]
        top_sku = prod.groupby("sku")["cantidad"].sum().sort_values(ascending=False)
        if len(top_sku):
            desc = prod[prod.sku == top_sku.index[0]].descripcion.iloc[-1] or top_sku.index[0]
            c[2].metric("Producto más vendido", top_sku.index[0], f"{int(top_sku.iloc[0])} unidades", delta_color="off",
                        help=desc)
    nuevos = [x for x in cli if x not in antiguos and ventas[ventas.id_cliente == x].fecha.min().date() >= ini]
    c[3].metric("Clientes nuevos", _num(len(nuevos)), f"{len(nuevos) / len(cli) * 100:.0f}% del total" if len(cli) else None,
                delta_color="off")


# ------------------------------------------------------------------------------
# 💰 Ventas
# ------------------------------------------------------------------------------
def _agrupar_envio(t):
    t = (t or "").lower()
    if "agencia" in t:
        return "Agencia (provincia)"
    if any(k in t for k in ("motorizado", "moto", "lima")):
        return "Delivery Lima"
    if "gratis" in t:
        return "Gratis / recojo"
    return "Otros"


def _tab_ventas(ventas, detalle, hoy, opciones):
    f1, f2, f3 = st.columns([1.2, 1, 1])
    periodo = f1.selectbox("🗓️ Periodo", opciones, key="est_v_periodo")
    ini, fin, etiqueta = _periodo(periodo, hoy)
    macros = ["Todas"] + sorted(detalle["macro"].unique().tolist())
    macro = f2.selectbox("📂 Línea", macros, key="est_v_macro")
    d = detalle[(detalle.fecha.dt.date >= ini) & (detalle.fecha.dt.date < fin)]
    if macro != "Todas":
        d = d[d.macro == macro]
    cats = ["Todas"] + sorted(d["categoria"].unique().tolist())
    cat = f3.selectbox("📑 Subcategoría", cats, key="est_v_cat")
    if cat != "Todas":
        d = d[d.categoria == cat]
    v = ventas[(ventas.fecha.dt.date >= ini) & (ventas.fecha.dt.date < fin)]
    filtrado = macro != "Todas" or cat != "Todas"
    if filtrado:
        v = v[v.id_venta.isin(d.id_venta)]
    st.caption(f"{etiqueta}" + (" · con filtro, los montos son de los productos (sin envío)." if filtrado else
                                " · montos con envío incluido."))
    if v.empty:
        st.info("No hay ventas en este periodo.")
        return

    monto = d.subtotal.sum() if filtrado else v.total.sum()
    c = st.columns(5)
    c[0].metric("Ventas", _soles(monto))
    c[1].metric("Pedidos", _num(len(v)))
    c[2].metric("Ticket medio", _soles(monto / len(v)))
    c[3].metric("Unidades", _num(d.cantidad.sum()))
    meses_con_venta = v["mes"].nunique()
    c[4].metric("Promedio mensual", _soles(monto / max(meses_con_venta, 1)))

    # Por mes
    if filtrado:
        pm = d.groupby("mes", as_index=False).agg(Ventas=("subtotal", "sum"), Unidades=("cantidad", "sum"))
        pm = pm.merge(d.groupby("mes")["id_venta"].nunique().rename("Pedidos").reset_index(), on="mes")
    else:
        pm = v.groupby("mes", as_index=False).agg(Ventas=("total", "sum"), Pedidos=("id_venta", "count"))
    c1, c2 = st.columns(2)
    with c1:
        _mostrar(_barras_mensuales(pm, "Ventas", "Ventas por mes (S/)"))
    with c2:
        _mostrar(_barras_mensuales(pm, "Pedidos", "Pedidos por mes", color=C_AQUA))

    if macro == "Todas":
        pmac = d.groupby(["mes", "macro"], as_index=False)["subtotal"].sum().rename(columns={"macro": "Línea", "subtotal": "Ventas"})
        _mostrar(_barras_apiladas(pmac, "Línea", "Ventas", "Ventas de productos por línea (S/)", COLOR_MACRO))

    st.divider()
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Subcategorías**")
        sc = d.groupby("categoria", as_index=False).agg(Ventas=("subtotal", "sum"), Unidades=("cantidad", "sum"))
        sc["% ventas"] = (sc.Ventas / sc.Ventas.sum() * 100).round(1)
        sc = sc.sort_values("Ventas", ascending=False).rename(columns={"categoria": "Subcategoría"})
        _tabla(sc, column_config={"Ventas": st.column_config.NumberColumn(format="S/ %.0f"),
                                  "% ventas": st.column_config.ProgressColumn(format="%.1f%%", min_value=0, max_value=100)})
    with c2:
        st.markdown("**Productos más vendidos**")
        tp = (d[d.sku.notna()].groupby("sku", as_index=False)
              .agg(Producto=("descripcion", "last"), Unidades=("cantidad", "sum"), Ventas=("subtotal", "sum"))
              .sort_values(["Unidades", "Ventas"], ascending=False).head(20).rename(columns={"sku": "SKU"}))
        _tabla(tp, height=min(36 * (len(tp) + 1), 560),
               column_config={"Ventas": st.column_config.NumberColumn(format="S/ %.0f")})

    st.divider()
    c1, c2 = st.columns(2)
    with c1:
        dia = v.assign(Día=v.fecha.dt.dayofweek.map(lambda i: DIAS[i])).groupby("Día", as_index=False)["id_venta"].count()
        dia = dia.rename(columns={"id_venta": "Pedidos"})
        dia["orden"] = dia["Día"].map(DIAS.index)
        _mostrar(alt.Chart(dia, title="Pedidos por día de la semana")
                 .mark_bar(color=C_AZUL, cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
                 .encode(x=alt.X("Día:N", sort=DIAS, title=None, axis=alt.Axis(labelAngle=0)),
                         y=alt.Y("Pedidos:Q", title=None), tooltip=["Día:N", "Pedidos:Q"]).properties(height=240))
    with c2:
        env = v.assign(Envío=v.tipo_envio.map(_agrupar_envio)).groupby("Envío", as_index=False).agg(
            Pedidos=("id_venta", "count"), Ventas=("total", "sum"))
        _mostrar(_barras_h(env, "Envío", "Pedidos", "Pedidos por tipo de envío"))

    with st.expander("🔍 Inspeccionar un mes"):
        meses = sorted(detalle["mes"].unique(), reverse=True)
        mes_sel = st.selectbox("Mes", meses, format_func=lambda m: _mes_txt(pd.Timestamp(m).date()), key="est_v_mes")
        dm = detalle[detalle.mes == mes_sel]
        a, b = st.columns(2)
        with a:
            st.markdown("**Por línea**")
            _tabla(dm.groupby("macro", as_index=False).agg(Unidades=("cantidad", "sum"), Ventas=("subtotal", "sum"))
                   .rename(columns={"macro": "Línea"}),
                   column_config={"Ventas": st.column_config.NumberColumn(format="S/ %.0f")})
        with b:
            st.markdown("**Por subcategoría**")
            _tabla(dm.groupby("categoria", as_index=False).agg(Unidades=("cantidad", "sum"), Ventas=("subtotal", "sum"))
                   .sort_values("Ventas", ascending=False).rename(columns={"categoria": "Subcategoría"}),
                   column_config={"Ventas": st.column_config.NumberColumn(format="S/ %.0f")})


# ------------------------------------------------------------------------------
# 👥 Clientes
# ------------------------------------------------------------------------------
def _tab_clientes(ventas, hoy, opciones):
    periodo = st.selectbox("🗓️ Periodo", opciones, key="est_c_periodo")
    ini, fin, etiqueta = _periodo(periodo, hoy)
    st.caption(etiqueta)
    antiguos = _clientes_antiguos()
    vc = ventas.dropna(subset=["id_cliente"])
    primera = vc.groupby("id_cliente")["fecha"].min()

    def tipo(idc, desde):
        if idc in antiguos:
            return "Cliente de años anteriores"
        return "Ya compró en 2026" if primera[idc].date() < desde else "Nuevo"

    v = vc[(vc.fecha.dt.date >= ini) & (vc.fecha.dt.date < fin)]
    if v.empty:
        st.info("No hay ventas en este periodo.")
        return
    por_cli = v.groupby("id_cliente").agg(Compras=("id_venta", "count"), Gasto=("total", "sum"), Última=("fecha", "max"))
    por_cli["Tipo"] = [tipo(i, ini) for i in por_cli.index]
    n = len(por_cli)
    recurrentes = int((por_cli.Compras >= 2).sum())

    c = st.columns(5)
    c[0].metric("Clientes que compraron", _num(n))
    c[1].metric("Nuevos", _num((por_cli.Tipo == "Nuevo").sum()), f"{(por_cli.Tipo == 'Nuevo').mean() * 100:.0f}%", delta_color="off")
    c[2].metric("De años anteriores", _num((por_cli.Tipo == "Cliente de años anteriores").sum()),
                f"{(por_cli.Tipo == 'Cliente de años anteriores').mean() * 100:.0f}%", delta_color="off",
                help="Clientes que ya aparecían en los Excel de pedidos (2020–2025).")
    c[3].metric("Compraron 2+ veces", _num(recurrentes), f"{recurrentes / n * 100:.0f}% recompra", delta_color="off")
    c[4].metric("Gasto medio por cliente", _soles(por_cli.Gasto.mean()))

    # Clientes por mes según tipo (el tipo se evalúa al inicio de cada mes)
    filas = []
    for mes, g in v.groupby("mes"):
        for idc in g.id_cliente.unique():
            filas.append({"mes": mes, "Tipo": tipo(idc, mes.date())})
    pm = pd.DataFrame(filas).groupby(["mes", "Tipo"], as_index=False).size().rename(columns={"size": "Clientes"})
    c1, c2 = st.columns([2, 1])
    with c1:
        _mostrar(_barras_apiladas(pm, "Tipo", "Clientes", "Clientes por mes", COLOR_CLIENTE))
    with c2:
        dist = por_cli.Compras.clip(upper=5).map(lambda x: "5 o más" if x >= 5 else f"{x} compra" + ("s" if x > 1 else ""))
        dist = dist.value_counts().rename_axis("Compras").reset_index(name="Clientes")
        _mostrar(_barras_h(dist, "Compras", "Clientes", "Compras por cliente en el periodo"))

    st.markdown("**Mejores clientes del periodo**")
    nombres = _nombres_clientes()
    top = por_cli.sort_values("Gasto", ascending=False).head(15).reset_index()
    top.insert(0, "Cliente", top.id_cliente.map(lambda i: nombres.get(i, f"Cliente {i}")))
    top["Última"] = top["Última"].dt.strftime("%d/%m/%Y")
    _tabla(top.drop(columns=["id_cliente"]), column_config={"Gasto": st.column_config.NumberColumn(format="S/ %.0f")})


# ------------------------------------------------------------------------------
# 🔎 SEO y web
# ------------------------------------------------------------------------------
def _tab_seo(hoy):
    web, tops, actualizado = _web()
    c1, c2 = st.columns([3, 1])
    c1.caption("Fuentes: Google Search Console (búsquedas orgánicas, guarda 16 meses), Google Analytics (visitas, desde "
               "mar-2025) y Google Shopping (listados gratuitos). " +
               (f"Actualizado: {actualizado:%d/%m/%Y %H:%M}." if actualizado else "Aún sin datos."))
    if c2.button("🔄 Actualizar datos de Google", width="stretch"):
        from recurrente import web_metricas
        with st.spinner("Consultando Google (≈40 s)…"):
            res = web_metricas.actualizar()
        _web.clear()
        for k, val in res.items():
            (st.success if val.startswith("ok") else st.error)(f"{k}: {val}")
        web, tops, actualizado = _web()
    if web.empty:
        st.info("Pulsa «Actualizar datos de Google» para descargar las métricas.")
        return

    anios = sorted({m.year for m in web.mes}, reverse=True)
    anio = st.selectbox("🗓️ Año", anios, key="est_s_anio")

    # ---------------- Google orgánico ----------------
    st.subheader("🔍 Google orgánico (Search Console)")
    clics, imp, pos = (_serie_web(web, "gsc", k) for k in ("clics", "impresiones", "posicion"))
    c = st.columns(4)
    t_c, a_c, p_c, mc = _yoy(clics, anio, hoy)
    t_i, a_i, p_i, mi = _yoy(imp, anio, hoy)
    ayuda = f"vs {anio - 1}, comparando {_rango_meses(mc)}" if mc else f"Sin datos de {anio - 1}"
    c[0].metric("Clics", _num(t_c), _pct(a_c, p_c), help=ayuda)
    c[1].metric("Impresiones", _num(t_i), _pct(a_i, p_i), help=ayuda)
    ctr = t_c / t_i * 100 if t_i else 0
    ctr_a, ctr_p = (a_c / a_i * 100 if a_i else 0), (p_c / p_i * 100 if p_i else 0)
    c[2].metric("CTR (clics / impresiones)", f"{ctr:.2f}%", f"{ctr_a - ctr_p:+.2f} pts" if mc and p_i else None, help=ayuda)

    def pos_media(meses):
        w = sum(imp.get(m, 0) for m in meses)
        return sum(pos.get(m, 0) * imp.get(m, 0) for m in meses) / w if w else None
    meses_anio = [m for m in pos.index if m.year == anio]
    pm_act, pm_c, pm_p = pos_media(meses_anio), pos_media(mc), pos_media([date(anio - 1, m.month, 1) for m in mc])
    c[3].metric("Posición media", f"{pm_act:.1f}" if pm_act else "—",
                f"{pm_c - pm_p:+.1f}" if pm_c and pm_p else None, delta_color="inverse",
                help="Menos es mejor (1 = primer resultado). " + ayuda)

    c1, c2 = st.columns(2)
    with c1:
        ch = _comparar_anios(clics.to_dict(), anio, "Clics desde Google por mes")
        if ch is not None:
            _mostrar(ch)
    with c2:
        ch = _comparar_anios(imp.to_dict(), anio, "Impresiones en Google por mes")
        if ch is not None:
            _mostrar(ch)
    st.caption(f"Search Console tiene ~3 días de atraso y guarda solo 16 meses (desde {_mes_txt(min(clics.index))} hay datos)."
               if len(clics) else "")

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Búsquedas con más clics (12 meses)**")
        b = pd.DataFrame(tops.get("gsc_busquedas_12m") or [])
        if not b.empty:
            _tabla(b.rename(columns={"clave": "Búsqueda", "clics": "Clics", "impresiones": "Impresiones",
                                     "ctr": "CTR %", "posicion": "Posición"}), height=390)
    with c2:
        st.markdown("**Páginas con más clics (12 meses)**")
        p = pd.DataFrame(tops.get("gsc_paginas_12m") or [])
        if not p.empty:
            p["clave"] = p["clave"].str.replace("https://kmlentes.pe", "", regex=False)
            _tabla(p.rename(columns={"clave": "Página", "clics": "Clics", "impresiones": "Impresiones",
                                     "ctr": "CTR %", "posicion": "Posición"}), height=390)
    with st.expander("🆕 Búsquedas de los últimos 90 días · oportunidades"):
        b90 = pd.DataFrame(tops.get("gsc_busquedas_90d") or [])
        b12 = pd.DataFrame(tops.get("gsc_busquedas_12m") or [])
        if not b12.empty:
            op = b12[(b12.posicion > 4) & (b12.posicion <= 15) & (b12.impresiones >= 100)].sort_values("impresiones", ascending=False)
            st.markdown("**Oportunidades:** muchas impresiones pero posición 5–15 (subirlas a la primera mitad de la página "
                        "multiplica los clics).")
            _tabla(op.rename(columns={"clave": "Búsqueda", "clics": "Clics", "impresiones": "Impresiones",
                                      "ctr": "CTR %", "posicion": "Posición"}))
        if not b90.empty:
            st.markdown("**Últimos 90 días**")
            _tabla(b90.rename(columns={"clave": "Búsqueda", "clics": "Clics", "impresiones": "Impresiones",
                                       "ctr": "CTR %", "posicion": "Posición"}))

    st.divider()
    # ---------------- Analytics ----------------
    st.subheader("👀 Visitas a la web (Google Analytics)")
    ses, usu, vis = (_serie_web(web, "ga4", k) for k in ("sessions", "totalUsers", "screenPageViews"))
    car, chk, com = (_serie_web(web, "ga4", k) for k in ("addToCarts", "checkouts", "ecommercePurchases"))
    c = st.columns(5)
    for col, (etq, s) in zip(c, (("Visitas (sesiones)", ses), ("Visitantes", usu), ("Páginas vistas", vis),
                                 ("Añadidos al carrito", car), ("Pedidos web (Analytics)", com))):
        t, a, p, m = _yoy(s, anio, hoy)
        m = m if p >= 20 else []          # con números muy chicos el % no dice nada
        col.metric(etq, _num(t), _pct(a, p) if m else None,
                   help=f"vs {anio - 1}, comparando {_rango_meses(m)}" if m else f"Sin datos de {anio - 1}")
    c1, c2 = st.columns(2)
    with c1:
        ch = _comparar_anios(ses.to_dict(), anio, "Visitas por mes")
        if ch is not None:
            _mostrar(ch)
    with c2:
        can = web[(web.fuente == "ga4_canal") & (web.mes.dt.year == anio)].copy()
        if not can.empty:
            nombres_canal = {"Organic Search": "Google orgánico", "Organic Shopping": "Google Shopping",
                             "Organic Social": "Redes sociales", "Paid Social": "Redes (pagado)", "Direct": "Directo",
                             "Referral": "Otras webs", "Paid Search": "Google Ads", "Cross-network": "Google Ads"}
            can["Canal"] = can.clave.map(lambda k: nombres_canal.get(k, "Otros"))
            can = can.groupby(["mes", "Canal"], as_index=False)["valor"].sum().rename(columns={"valor": "Visitas"})
            orden = can.groupby("Canal")["Visitas"].sum().sort_values(ascending=False).index.tolist()
            top5 = [x for x in orden if x != "Otros"][:5]
            can["Canal"] = can.Canal.where(can.Canal.isin(top5), "Otros")
            can = can.groupby(["mes", "Canal"], as_index=False)["Visitas"].sum()
            colores = dict(zip(top5, [C_AZUL, C_NARANJA, C_AQUA, C_AMARILLO, C_MAGENTA]))
            colores["Otros"] = C_GRIS
            _mostrar(_barras_apiladas(can, "Canal", "Visitas", f"Visitas por canal · {anio}", colores))
    st.caption("«Directo» y «Otras webs» incluyen tráfico de robots (picos de EE. UU./China); por eso las visitas pueden "
               "subir sin que suban las ventas. Para medir a clientes reales mira Google orgánico, Shopping y Redes.")

    c1, c2, c3 = st.columns(3)
    with c1:
        ini12 = _sumar_meses(date(hoy.year, hoy.month, 1), -11)
        emb = pd.DataFrame([{"Paso": e, "Total": int(sum(v for m, v in s.items() if m >= ini12))}
                            for e, s in (("Visitas", ses), ("Añadieron al carrito", car), ("Iniciaron el pago", chk),
                                         ("Compraron en la web", com))])
        emb["% de visitas"] = (emb.Total / emb.Total.iloc[0] * 100).round(2) if emb.Total.iloc[0] else 0
        st.markdown("**Embudo de la tienda web (12 meses)**")
        _tabla(emb)
        st.caption("Casi todos los pedidos se cierran por WhatsApp, no en el carrito; «Iniciaron el pago» en 0 "
                   "indica que Analytics no registra ese paso.")
    with c2:
        ciu = pd.DataFrame(tops.get("ga4_ciudades_12m") or [])
        if not ciu.empty:
            _mostrar(_barras_h(ciu.head(10).rename(columns={"clave": "Ciudad", "sesiones": "Visitas"}), "Ciudad", "Visitas",
                               "Ciudades de Perú (12 meses)", color=C_AQUA))
    with c3:
        dis = pd.DataFrame(tops.get("gsc_dispositivos_12m") or [])
        if not dis.empty:
            dis["Dispositivo"] = dis.clave.map({"MOBILE": "Celular", "DESKTOP": "Computadora", "TABLET": "Tablet"})
            dis["% clics"] = (dis.clics / dis.clics.sum() * 100).round(0)
            _mostrar(_barras_h(dis, "Dispositivo", "% clics", "Clics desde Google por dispositivo (%)", fmt=".0f",
                               color=C_VERDE))
        ent = pd.DataFrame(tops.get("ga4_paginas_entrada_12m") or [])
        if not ent.empty:
            with st.expander("Páginas de entrada (12 meses)"):
                _tabla(ent.rename(columns={"clave": "Página", "sesiones": "Visitas", "usuarios": "Visitantes"}))

    st.divider()
    # ---------------- Shopping ----------------
    st.subheader("🛍️ Google Shopping (listados gratuitos)")
    sc, si = _serie_web(web, "shopping", "clics"), _serie_web(web, "shopping", "impresiones")
    c = st.columns(3)
    tc, ti = sum(v for m, v in sc.items() if m.year == anio), sum(v for m, v in si.items() if m.year == anio)
    c[0].metric("Clics", _num(tc))
    c[1].metric("Impresiones", _num(ti))
    c[2].metric("CTR", f"{tc / ti * 100:.2f}%" if ti else "—")
    c1, c2 = st.columns([3, 2])
    with c1:
        sm = pd.DataFrame({"mes": [pd.Timestamp(m) for m in si.index if m.year == anio],
                           "Impresiones": [v for m, v in si.items() if m.year == anio]})
        sm = sm[sm.Impresiones > 0]
        if not sm.empty:
            sm = sm.merge(pd.DataFrame({"mes": [pd.Timestamp(m) for m in sc.index], "Clics": sc.values}), on="mes", how="left")
            _mostrar(_barras_mensuales(sm, "Impresiones", "Impresiones en Shopping por mes", color=C_NARANJA))
    with c2:
        sp = pd.DataFrame(tops.get("shopping_productos_12m") or [])
        if not sp.empty:
            st.markdown("**Productos con más clics (12 meses)**")
            _tabla(sp.rename(columns={"clave": "Producto", "clicks": "Clics", "impressions": "Impresiones"}), height=300)

    # Último reporte semanal SEO
    try:
        with engine.connect() as cn:
            r = cn.execute(text("SELECT fecha, kpis FROM seo_reportes ORDER BY fecha DESC LIMIT 1")).fetchone()
        if r:
            k = r.kpis if isinstance(r.kpis, dict) else {}
            st.info(f"📝 Último reporte SEO semanal ({r.fecha:%d/%m}): {k.get('google_activos', '—')} productos activos en "
                    f"Google, {k.get('google_rechazados', '—')} rechazados, {k.get('resenas_aprobadas', '—')} reseñas, "
                    f"carga en celular {k.get('lcp_movil_ms', '—')} ms. Detalle en REPORTE → SEO web.")
    except Exception:
        pass


# ------------------------------------------------------------------------------
# 📣 Redes
# ------------------------------------------------------------------------------
def _tab_redes(hoy):
    tk, mp = _redes()
    ini12 = pd.Timestamp(_sumar_meses(date(hoy.year, hoy.month, 1), -11))
    st.caption("Últimos 12 meses. Las vistas se asignan al mes en que se publicó cada video/post.")

    st.subheader("🎵 TikTok")
    t = tk[tk.publicado >= ini12].copy()
    if t.empty:
        st.info("Sin videos de TikTok en los últimos 12 meses.")
    else:
        c = st.columns(4)
        c[0].metric("Videos publicados", _num(len(t)))
        c[1].metric("Vistas", _num(t.vistas.sum()))
        c[2].metric("Me gusta", _num(t.me_gusta.sum()))
        c[3].metric("Vistas por video (mediana)", _num(t.vistas.median()))
        t["mes"] = t.publicado.dt.to_period("M").dt.to_timestamp()
        pm = t.groupby("mes", as_index=False).agg(Vistas=("vistas", "sum"), Videos=("video_id", "count"))
        c1, c2 = st.columns(2)
        with c1:
            _mostrar(_barras_mensuales(pm, "Vistas", "Vistas de TikTok por mes de publicación", color=C_MAGENTA))
        with c2:
            _mostrar(_barras_mensuales(pm, "Videos", "Videos publicados por mes", color=C_AZUL))
        st.markdown("**Videos con más vistas**")
        top = t.sort_values("vistas", ascending=False).head(10)[["publicado", "titulo", "vistas", "me_gusta", "comentarios",
                                                                   "compartidos", "url"]]
        top["publicado"] = top.publicado.dt.strftime("%d/%m/%Y")
        _tabla(top.rename(columns={"publicado": "Fecha", "titulo": "Título", "vistas": "Vistas", "me_gusta": "Me gusta",
                                   "comentarios": "Comentarios", "compartidos": "Compartidos", "url": "Enlace"}),
               column_config={"Enlace": st.column_config.LinkColumn(display_text="Abrir")})

    st.divider()
    st.subheader("📘 Facebook e Instagram")
    m = mp[mp.fecha >= ini12].copy()
    if m.empty:
        st.info("Sin publicaciones registradas.")
        return
    for k in ("vistas", "alcance", "interacciones", "clics"):
        m[k] = m.metricas.map(lambda x: float((x or {}).get(k) or 0) if isinstance(x, dict) else 0)
    m["Red"] = m.red.str.capitalize()
    c = st.columns(4)
    c[0].metric("Publicaciones", _num(len(m)))
    c[1].metric("Alcance", _num(m.alcance.sum()))
    c[2].metric("Interacciones", _num(m.interacciones.sum()))
    c[3].metric("Clics", _num(m.clics.sum()))
    m["mes"] = m.fecha.dt.to_period("M").dt.to_timestamp()
    pm = m.groupby(["mes", "Red"], as_index=False).agg(Alcance=("alcance", "sum"), Interacciones=("interacciones", "sum"))
    colores = {"Facebook": C_AZUL, "Instagram": C_MAGENTA}
    c1, c2 = st.columns(2)
    with c1:
        _mostrar(_barras_apiladas(pm, "Red", "Alcance", "Alcance por mes", colores))
    with c2:
        _mostrar(_barras_apiladas(pm, "Red", "Interacciones", "Interacciones por mes", colores))
    rt = m.groupby(["Red", "tipo"], as_index=False).agg(Posts=("red", "count"), Alcance=("alcance", "mean"),
                                                         Interacciones=("interacciones", "mean"))
    rt["Alcance"] = rt.Alcance.round(0)
    rt["Interacciones"] = rt.Interacciones.round(1)
    st.markdown("**Promedio por publicación según formato**")
    _tabla(rt.rename(columns={"tipo": "Formato", "Alcance": "Alcance medio", "Interacciones": "Interacciones medias"}))


# ------------------------------------------------------------------------------
# 🗂️ Histórico
# ------------------------------------------------------------------------------
def _tab_historico(ventas, hoy):
    h = _historico_anual()
    st.caption("2020–2023: Excel de pedidos completos. 2024–2025: Excel parciales (no comparables). "
               f"Desde {DATOS_COMPLETOS_DESDE.year}: ventas del panel.")
    filas = []
    for anio, g in h.groupby(h.fecha.dt.year):
        filas.append({"Año": int(anio), "Pedidos": len(g), "Ventas": g.monto.sum(),
                      "Datos": "Completos" if anio in ANIOS_HIST_COMPLETOS else "Parciales"})
    for anio, g in ventas[ventas.fecha.dt.date >= DATOS_COMPLETOS_DESDE].groupby(ventas.fecha.dt.year):
        filas.append({"Año": int(anio), "Pedidos": len(g), "Ventas": g.total.sum(),
                      "Datos": "En curso" if anio == hoy.year else "Completos"})
    an = pd.DataFrame(filas).sort_values("Año")
    an["Ticket medio"] = an.Ventas / an.Pedidos
    an["AñoTxt"] = an["Año"].astype(str)

    c1, c2 = st.columns([3, 2])
    with c1:
        colores = {"Completos": C_AZUL, "En curso": C_AQUA, "Parciales": C_GRIS}
        dom = [k for k in colores if k in set(an.Datos)]
        _mostrar(alt.Chart(an, title="Ventas por año (S/)")
                 .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
                 .encode(x=alt.X("AñoTxt:N", title=None, axis=alt.Axis(labelAngle=0)),
                         y=alt.Y("Ventas:Q", title=None, axis=alt.Axis(format=",.0f")),
                         color=alt.Color("Datos:N", title=None, scale=alt.Scale(domain=dom, range=[colores[k] for k in dom]),
                                         legend=alt.Legend(orient="top")),
                         tooltip=["AñoTxt:N", "Datos:N", alt.Tooltip("Ventas:Q", format=",.0f"),
                                  alt.Tooltip("Pedidos:Q", format=",.0f")]).properties(height=280))
    with c2:
        _tabla(an[["Año", "Datos", "Pedidos", "Ventas", "Ticket medio"]],
               column_config={"Año": st.column_config.NumberColumn(format="%d"),
                              "Ventas": st.column_config.NumberColumn(format="S/ %.0f"),
                              "Ticket medio": st.column_config.NumberColumn(format="S/ %.0f")})
    st.caption("Los Excel de 2020–2023 incluyen snacks coreanos (K-Food); el panel de 2026 es lentes, pelucas y accesorios.")

    st.divider()
    st.subheader(f"📅 {hoy.year} mes a mes contra otro año")
    comparables = sorted(ANIOS_HIST_COMPLETOS | {a for a in range(DATOS_COMPLETOS_DESDE.year, hoy.year)}, reverse=True)
    ref = st.selectbox("Comparar con", comparables, key="est_h_ref")
    if ref >= DATOS_COMPLETOS_DESDE.year:
        r = ventas[ventas.fecha.dt.year == ref].groupby(ventas.fecha.dt.month)["total"].sum()
    else:
        r = h[h.fecha.dt.year == ref].groupby(h.fecha.dt.month)["monto"].sum()
    a = ventas[ventas.fecha.dt.year == hoy.year].groupby(ventas.fecha.dt.month)["total"].sum()
    serie = {date(ref, m, 1): v for m, v in r.items()} | {date(hoy.year, m, 1): v for m, v in a.items()}
    # _comparar_anios usa anio-1; si la referencia no es el año anterior, se re-etiqueta
    filas = [{"Mes": MESES[m - 1], "Año": str(y), "Ventas": float(v)} for (y, m), v in
             (((d.year, d.month), v) for d, v in serie.items())]
    d = pd.DataFrame(filas)
    orden = [str(ref), str(hoy.year)]
    c1, c2 = st.columns(2)
    with c1:
        _mostrar(alt.Chart(d, title="Ventas por mes (S/)").mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3)
                 .encode(x=alt.X("Mes:N", sort=MESES, title=None, axis=alt.Axis(labelAngle=0)),
                         xOffset=alt.XOffset("Año:N", sort=orden),
                         y=alt.Y("Ventas:Q", title=None, axis=alt.Axis(format=",.0f")),
                         color=alt.Color("Año:N", sort=orden, title=None,
                                         scale=alt.Scale(domain=orden, range=[C_GRIS, C_AZUL]), legend=alt.Legend(orient="top")),
                         tooltip=["Año:N", "Mes:N", alt.Tooltip("Ventas:Q", format=",.0f")]).properties(height=260))
    with c2:
        d["n"] = d.Mes.map(MESES.index)
        d = d.sort_values(["Año", "n"])
        d["Acumulado"] = d.groupby("Año")["Ventas"].cumsum()
        _mostrar(alt.Chart(d, title="Acumulado del año (S/)").mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=50))
                 .encode(x=alt.X("Mes:N", sort=MESES, title=None, axis=alt.Axis(labelAngle=0)),
                         y=alt.Y("Acumulado:Q", title=None, axis=alt.Axis(format=",.0f")),
                         color=alt.Color("Año:N", sort=orden, title=None,
                                         scale=alt.Scale(domain=orden, range=[C_GRIS, C_AZUL]), legend=alt.Legend(orient="top")),
                         tooltip=["Año:N", "Mes:N", alt.Tooltip("Acumulado:Q", format=",.0f")]).properties(height=260))
    hasta = hoy.month
    a_ac = sum(v for m, v in a.items() if m <= hasta)
    r_ac = sum(v for m, v in r.items() if m <= hasta)
    st.caption(f"Ene–{MESES[hasta - 1]}: {hoy.year} lleva {_soles(a_ac)} vs {_soles(r_ac)} en {ref} "
               f"({_pct(a_ac, r_ac) or '—'}; {MESES[hasta - 1]} de {hoy.year} va hasta el día {hoy.day}).")


# ------------------------------------------------------------------------------
# 📦 Stock (sin cambios de lógica respecto a la versión anterior)
# ------------------------------------------------------------------------------
def _tab_stock():
    st.subheader("📦 Almacén y valorizado (stock actual)")
    query_stock = text("""
        SELECT
            CASE
                WHEN prod.macro_categoria ILIKE 'peluca%' OR var.sku ILIKE 'WB-%' OR var.sku ILIKE 'WIG-%' THEN 'Pelucas'
                ELSE 'Lentes'
            END AS "Macrocategoría",
            COALESCE(prod.categoria, 'Otros') AS "Categoría",
            SUM(var.stock_interno) AS "Stock"
        FROM variantes var
        JOIN productos prod ON var.id_producto = prod.id_producto
        GROUP BY 1, 2
    """)
    with engine.connect() as conn:
        df_stock = pd.read_sql(query_stock, conn)

    if not df_stock.empty:
        col_s1, col_s2 = st.columns(2)
        with col_s1:
            df_stock_macro = df_stock.groupby('Macrocategoría', as_index=False)['Stock'].sum()
            c = st.columns(len(df_stock_macro))
            for col, (_, r) in zip(c, df_stock_macro.iterrows()):
                col.metric(f"Unidades · {r['Macrocategoría']}", _num(r['Stock']))
        with col_s2:
            macro_filtro_stk = st.selectbox("Filtrar por línea", ["Todas"] + sorted(df_stock['Macrocategoría'].unique().tolist()),
                                            key="stk_mac_fil")
        base = df_stock if macro_filtro_stk == "Todas" else df_stock[df_stock['Macrocategoría'] == macro_filtro_stk]
        df_stk_cat = base.groupby('Categoría', as_index=False)['Stock'].sum()
        df_stk_cat = df_stk_cat[df_stk_cat.Stock > 0]
        _mostrar(_barras_h(df_stk_cat, "Categoría", "Stock", "Unidades por subcategoría"))

    st.divider()
    st.subheader("📊 Evolución del stock")

    # 1. Histórico antiguo (antes de septiembre 2026): última foto mensual de stock_nuevo por SKU
    query_old = text("""
        SELECT DISTINCT ON (DATE_TRUNC('month', m.fecha)::DATE, m.sku)
            DATE_TRUNC('month', m.fecha)::DATE AS "Mes",
            m.sku AS "SKU",
            CASE
                WHEN prod.macro_categoria ILIKE 'peluca%' OR m.sku ILIKE 'WB-%' OR m.sku ILIKE 'WIG-%' THEN 'Pelucas'
                WHEN m.sku IS NULL THEN 'Otros'
                ELSE 'Lentes'
            END AS "Macrocategoría",
            COALESCE(prod.categoria, 'Otros') AS "Categoría",
            m.stock_nuevo AS "Stock"
        FROM movimientos m
        LEFT JOIN variantes var ON m.sku = var.sku
        LEFT JOIN productos prod ON var.id_producto = prod.id_producto
        WHERE m.fecha IS NOT NULL AND m.fecha < '2026-09-01'
        ORDER BY DATE_TRUNC('month', m.fecha)::DATE, m.sku, m.fecha DESC;
    """)
    # 2. Histórico automatizado (desde septiembre 2026)
    query_new = text("""
        SELECT
            h.mes::DATE AS "Mes",
            CASE
                WHEN prod.macro_categoria ILIKE 'peluca%' OR h.sku ILIKE 'WB-%' OR h.sku ILIKE 'WIG-%' THEN 'Pelucas'
                WHEN h.sku IS NULL THEN 'Otros'
                ELSE 'Lentes'
            END AS "Macrocategoría",
            COALESCE(prod.categoria, 'Otros') AS "Categoría",
            SUM(h.stock) AS "Stock"
        FROM stock_mensual_historico h
        LEFT JOIN variantes var ON h.sku = var.sku
        LEFT JOIN productos prod ON var.id_producto = prod.id_producto
        WHERE h.mes >= '2026-09-01'
        GROUP BY 1, 2, 3
        ORDER BY h.mes ASC;
    """)
    with engine.connect() as conn:
        df_old_raw = pd.read_sql(query_old, conn)
        try:
            df_new = pd.read_sql(query_new, conn)
        except Exception:
            df_new = pd.DataFrame()

    if not df_old_raw.empty:
        df_old_raw['Mes'] = pd.to_datetime(df_old_raw['Mes'])
        df_old_raw['Cat_Compuesta'] = df_old_raw['Macrocategoría'] + " -> " + df_old_raw['Categoría']
        df_pivot_old = df_old_raw.pivot_table(index='Mes', columns=['Cat_Compuesta', 'SKU'], values='Stock', aggfunc='last')
        rango_old = pd.date_range(start=df_pivot_old.index.min(), end=pd.to_datetime('2026-08-01'), freq='MS')
        df_pivot_old = df_pivot_old.reindex(rango_old).ffill().fillna(0)
        df_old = df_pivot_old.T.groupby(level='Cat_Compuesta').sum().T
    else:
        df_old = pd.DataFrame()

    if not df_new.empty:
        df_new['Mes'] = pd.to_datetime(df_new['Mes'])
        df_new['Cat_Compuesta'] = df_new['Macrocategoría'] + " -> " + df_new['Categoría']
        df_new_pivot = df_new.pivot_table(index='Mes', columns='Cat_Compuesta', values='Stock', aggfunc='sum').fillna(0)
    else:
        df_new_pivot = pd.DataFrame()

    df_acumulado = pd.concat([df_old, df_new_pivot]).fillna(0)

    # Mes actual = stock vivo
    if not df_stock.empty:
        df_stock['Cat_Compuesta'] = df_stock['Macrocategoría'] + " -> " + df_stock['Categoría']
        stock_actual_agrupado = df_stock.groupby('Cat_Compuesta')['Stock'].sum()
        if df_acumulado.empty:
            df_acumulado = pd.DataFrame(index=[pd.Timestamp.today().replace(day=1)])
        rango_total = pd.date_range(start=df_acumulado.index.min(), end=pd.Timestamp.today().replace(day=1), freq='MS')
        df_acumulado = df_acumulado.reindex(rango_total).ffill().fillna(0)
        mes_actual_str = pd.Timestamp.today().strftime('%Y - %m')
        df_acumulado.index = df_acumulado.index.strftime('%Y - %m')
        for cat in stock_actual_agrupado.index:
            if cat not in df_acumulado.columns:
                df_acumulado[cat] = 0.0
            df_acumulado.loc[mes_actual_str, cat] = stock_actual_agrupado[cat]

    col_e1, col_e2 = st.columns([1, 2])
    macro_evo_sel = col_e1.selectbox("📂 Línea", ["Todas", "Lentes", "Pelucas", "Otros"], key="evo_mac_sel")
    todas_compuestas = sorted(df_acumulado.columns.tolist()) if not df_acumulado.empty else []
    opciones_grafico = ([c for c in todas_compuestas if c.startswith(f"{macro_evo_sel} -> ")]
                        if macro_evo_sel != "Todas" else todas_compuestas)
    default_grafico = [c for c in opciones_grafico if not c.startswith("Otros -> ")] or opciones_grafico
    categorias_seleccionadas = col_e2.multiselect(
        "📑 Subcategorías", options=opciones_grafico, default=default_grafico,
        format_func=lambda x: f"[{x.split(' -> ')[0]}] {x.split(' -> ')[1]}" if macro_evo_sel == "Todas" else x.split(" -> ")[1])

    if categorias_seleccionadas:
        st.line_chart(df_acumulado[categorias_seleccionadas])
        with st.expander("🔍 Ver tabla de la evolución del stock"):
            st.dataframe(df_acumulado[categorias_seleccionadas].copy(), width="stretch")
    else:
        st.warning("⚠️ Selecciona al menos una subcategoría.")
