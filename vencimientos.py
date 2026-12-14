"""
📅 Fecha de vencimiento por SKU y estante.

No se anota por unidad: cada SKU en cada estante guarda UNA fecha, la de la caja MÁS ANTIGUA que hay ahí
(lo primero que vence). El stock que todavía no está en un estante ("Sin asignar") usa id_ubicacion = 0.

Se guarda en la tabla Vencimiento_Ubicacion (sku, id_ubicacion) → vence, aparte de Stock_Ubicaciones
porque esa tabla es de otro dueño en PostgreSQL (igual que Ubicacion_Marca).

Reglas:
  · al SUMAR unidades a un estante que ya tiene stock con fecha → se queda la fecha más antigua de las dos
  · si el estante estaba vacío → la fecha nueva reemplaza a la anterior
  · al pasar unidades de "Sin asignar" a un estante → llevan la fecha que tenían en "Sin asignar"
  · al CORREGIR en el inventario (ya se vendió el lote viejo) → se pone la fecha exacta, aunque sea posterior
  · "revisado" = última vez que alguien confirmó la fecha mirando el producto
Las filas de estantes vacíos se ignoran (siempre se une con cantidad > 0).
"""
import calendar
import re
from datetime import date, datetime

from sqlalchemy import text

# Las fechas de vencimiento de los empaques son solo MES y AÑO (ej. 03/2027).
# Se guardan como el ÚLTIMO día de ese mes (se puede usar hasta fin de mes) y se muestran como MM/AAAA.
MESES = ["Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Set", "Oct", "Nov", "Dic"]
ANIOS = list(range(2024, 2041))
FORMATO_COLUMNA = "MM/YYYY"     # para st.column_config.DateColumn


def fin_de_mes(d):
    """Cualquier fecha → último día de su mes (None queda None)."""
    if d is None or d != d:
        return None
    if isinstance(d, datetime):      # también pandas.Timestamp
        d = d.date()
    return date(d.year, d.month, calendar.monthrange(d.year, d.month)[1])


def mes_anio(d):
    """Fecha → 'MM/AAAA' ('' si no hay)."""
    d = fin_de_mes(d)
    return f"{d:%m/%Y}" if d else ""


def leer_mes_anio(txt):
    """'03/2027', '3/27', '03-2027' → date(2027, 3, 31). Vacío → None. Inválido → ValueError."""
    s = str(txt or "").strip()
    if not s or s.lower() in ("nan", "none", "nat"):
        return None
    m = re.fullmatch(r"(\d{1,2})\s*[/\-.]\s*(\d{2}|\d{4})", s)
    if not m or not 1 <= int(m.group(1)) <= 12:
        raise ValueError(f"'{s}' no es MM/AAAA")
    anio = int(m.group(2))
    anio = anio + 2000 if anio < 100 else anio
    return fin_de_mes(date(anio, int(m.group(1)), 1))


def selector(contenedor, etiqueta, valor=None, key=None, ayuda=None):
    """Dos listas (mes y año). Devuelve el último día del mes elegido, o None si falta alguno."""
    valor = fin_de_mes(valor)
    contenedor.markdown(f"<span style='font-size:0.875rem'>{etiqueta}</span>", unsafe_allow_html=True, help=ayuda)
    c_m, c_a = contenedor.columns(2)
    op_m = ["Mes"] + [f"{i:02d} · {n}" for i, n in enumerate(MESES, 1)]
    op_a = ["Año"] + [str(a) for a in ANIOS]
    i_m = valor.month if valor else 0
    i_a = op_a.index(str(valor.year)) if valor and str(valor.year) in op_a else 0
    mes = c_m.selectbox("Mes", op_m, index=i_m, key=f"{key}_mes", label_visibility="collapsed")
    anio = c_a.selectbox("Año", op_a, index=i_a, key=f"{key}_anio", label_visibility="collapsed")
    if mes == "Mes" or anio == "Año":
        return None
    return fin_de_mes(date(int(anio), op_m.index(mes), 1))

SIN_ESTANTE = 0          # id_ubicacion para el stock interno aún no repartido
MESES_ALERTA = 3         # 🟠 vence en menos de esto
MESES_AVISO = 6          # 🟡 vence en menos de esto
DIAS_REVISION = 90       # sin confirmar hace más de esto → revisar en el próximo inventario


def asegurar_tabla(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS Vencimiento_Ubicacion (
        sku VARCHAR(50) NOT NULL, id_ubicacion INTEGER NOT NULL, vence DATE,
        revisado TIMESTAMP DEFAULT NOW(), PRIMARY KEY (sku, id_ubicacion))"""))


def fecha(conn, sku, id_ubicacion):
    return conn.execute(text("SELECT vence FROM Vencimiento_Ubicacion WHERE sku = :s AND id_ubicacion = :u"),
                        {"s": sku, "u": int(id_ubicacion)}).scalar()


def poner(conn, sku, id_ubicacion, vence):
    """Fecha exacta (corrección de inventario). vence=None la borra."""
    vence = fin_de_mes(vence)
    if not vence:
        conn.execute(text("DELETE FROM Vencimiento_Ubicacion WHERE sku = :s AND id_ubicacion = :u"),
                     {"s": sku, "u": int(id_ubicacion)})
        return
    conn.execute(text("""INSERT INTO Vencimiento_Ubicacion (sku, id_ubicacion, vence, revisado)
                         VALUES (:s, :u, :v, NOW())
                         ON CONFLICT (sku, id_ubicacion) DO UPDATE SET vence = EXCLUDED.vence, revisado = NOW()"""),
                 {"s": sku, "u": int(id_ubicacion), "v": vence})


def sumar(conn, sku, id_ubicacion, vence, habia_stock):
    """Ingreso de unidades: con stock previo en ese estante se queda la fecha más antigua; si estaba vacío, la nueva."""
    vence = fin_de_mes(vence)
    if not vence:
        if not habia_stock:   # estante vacío y sin fecha nueva: no arrastrar la fecha de un lote que ya no está
            poner(conn, sku, id_ubicacion, None)
        return
    if habia_stock:
        conn.execute(text("""INSERT INTO Vencimiento_Ubicacion (sku, id_ubicacion, vence, revisado)
                             VALUES (:s, :u, :v, NOW())
                             ON CONFLICT (sku, id_ubicacion) DO UPDATE
                             SET vence = LEAST(Vencimiento_Ubicacion.vence, EXCLUDED.vence), revisado = NOW()"""),
                     {"s": sku, "u": int(id_ubicacion), "v": vence})
    else:
        poner(conn, sku, id_ubicacion, vence)


def cantidad_en(conn, sku, id_ubicacion):
    return int(conn.execute(text("SELECT COALESCE(cantidad, 0) FROM Stock_Ubicaciones WHERE sku = :s AND id_ubicacion = :u"),
                            {"s": sku, "u": int(id_ubicacion)}).scalar() or 0)


def sin_estante(conn, sku):
    """Unidades del stock interno que no están en ningún estante."""
    return int(conn.execute(text("""
        SELECT COALESCE(v.stock_interno, 0) - COALESCE((SELECT SUM(cantidad) FROM Stock_Ubicaciones su
                                                        WHERE su.sku = v.sku AND su.cantidad > 0), 0)
        FROM Variantes v WHERE v.sku = :s"""), {"s": sku}).scalar() or 0)


def al_repartir(conn, sku, id_ubicacion, vence, habia_stock):
    """Paso de unidades de 'Sin asignar' a un estante. Si ya no quedan libres, se borra la fecha de 'Sin asignar'."""
    sumar(conn, sku, id_ubicacion, vence, habia_stock)
    if sin_estante(conn, sku) <= 0:
        poner(conn, sku, SIN_ESTANTE, None)


def marcar_revisado(conn, sku, id_ubicacion):
    conn.execute(text("UPDATE Vencimiento_Ubicacion SET revisado = NOW() WHERE sku = :s AND id_ubicacion = :u"),
                 {"s": sku, "u": int(id_ubicacion)})


def semaforo(vence, hoy=None):
    if vence is None or vence != vence:   # None o NaT
        return "⚪ Sin fecha"
    hoy = hoy or date.today()
    if hasattr(vence, "date"):
        vence = vence.date()
    dias = (vence - hoy).days
    if dias < 0:
        return "🔴 Vencido"
    if dias < MESES_ALERTA * 30.5:
        return f"🟠 < {MESES_ALERTA} meses"
    if dias < MESES_AVISO * 30.5:
        return f"🟡 < {MESES_AVISO} meses"
    return "🟢 OK"


# Todas las existencias físicas (estantes + 'Sin asignar') con su fecha, para el reporte.
SQL_REPORTE = """
    WITH filas AS (
        SELECT su.sku, su.id_ubicacion, u.nombre AS estante, su.cantidad
        FROM Stock_Ubicaciones su JOIN Ubicaciones_Estandar u ON u.id_ubicacion = su.id_ubicacion
        WHERE su.cantidad > 0
        UNION ALL
        SELECT v.sku, 0, 'Sin asignar',
               COALESCE(v.stock_interno, 0) - COALESCE((SELECT SUM(cantidad) FROM Stock_Ubicaciones su
                                                        WHERE su.sku = v.sku AND su.cantidad > 0), 0)
        FROM Variantes v WHERE COALESCE(v.stock_interno, 0) > 0
    )
    SELECT f.sku AS "SKU", f.id_ubicacion,
           COALESCE(p.modelo || ' ' || p.nombre, v.nombre_variante, '') AS "Producto",
           p.macro_categoria AS "Categoría",
           f.estante AS "Estante", COALESCE(um.marca, '') AS "Marca", f.cantidad AS "Unidades",
           vu.vence AS "Vence", vu.revisado AS "Revisado"
    FROM filas f
    JOIN Variantes v ON v.sku = f.sku JOIN Productos p ON p.id_producto = v.id_producto
    LEFT JOIN Ubicacion_Marca um ON um.sku = f.sku AND um.id_ubicacion = f.id_ubicacion
    LEFT JOIN Vencimiento_Ubicacion vu ON vu.sku = f.sku AND vu.id_ubicacion = f.id_ubicacion
    WHERE f.cantidad > 0
"""


# ---------------------------------------------------------------- compras en camino
# Si al registrar la compra ya se sabe la fecha, se guarda aquí y la recepción la propone por defecto.
def asegurar_tabla_transito(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS Vencimiento_Transito (
        sku VARCHAR(50) PRIMARY KEY, vence DATE, actualizado TIMESTAMP DEFAULT NOW())"""))


def anotar_en_camino(conn, sku, vence):
    """Compra registrada con fecha: si ya había otra en camino, se queda la más antigua."""
    vence = fin_de_mes(vence)
    if not vence:
        return
    conn.execute(text("""INSERT INTO Vencimiento_Transito (sku, vence) VALUES (:s, :v)
                         ON CONFLICT (sku) DO UPDATE SET vence = LEAST(Vencimiento_Transito.vence, EXCLUDED.vence),
                                                         actualizado = NOW()"""), {"s": sku, "v": vence})


def recibir(conn, sku, id_ubicacion, vence):
    """Antes de sumar el stock recibido: guarda la fecha en el estante (o en 'Sin asignar' si id_ubicacion es None).
    Llamar ANTES de actualizar stock_interno / Stock_Ubicaciones (mira si ya había stock)."""
    if id_ubicacion is None:
        sumar(conn, sku, SIN_ESTANTE, vence, sin_estante(conn, sku) > 0)
    else:
        sumar(conn, sku, id_ubicacion, vence, cantidad_en(conn, sku, id_ubicacion) > 0)


def cerrar_en_camino(conn, sku):
    conn.execute(text("DELETE FROM Vencimiento_Transito WHERE sku = :s"), {"s": sku})


# ---------------------------------------------------------------- venta: qué estante sacar primero
# Se saca primero el que vence antes; los estantes sin fecha van al final.
JOIN_VENCE = "LEFT JOIN Vencimiento_Ubicacion vu ON vu.sku = su.sku AND vu.id_ubicacion = su.id_ubicacion"
ORDEN_SALIDA = "vu.vence ASC NULLS LAST"


def etiqueta_vence(vence):
    if vence is None or vence != vence:
        return ""
    return f" · vence {mes_anio(vence)}"


# ---------------------------------------------------------------- inventario por estante
def asegurar_tabla_revisiones(conn):
    conn.execute(text("""CREATE TABLE IF NOT EXISTS Revision_Estante (
        id SERIAL PRIMARY KEY, id_ubicacion INTEGER NOT NULL, fecha TIMESTAMP DEFAULT NOW(),
        unidades INTEGER, skus INTEGER, nota TEXT)"""))


def registrar_revision(conn, id_ubicacion, nota=""):
    """Inventario terminado de un estante: guarda la fecha y marca como revisadas sus fechas de vencimiento."""
    tot = conn.execute(text("""SELECT COALESCE(SUM(cantidad), 0), COUNT(*) FROM Stock_Ubicaciones
                               WHERE id_ubicacion = :u AND cantidad > 0"""), {"u": int(id_ubicacion)}).fetchone()
    conn.execute(text("""INSERT INTO Revision_Estante (id_ubicacion, unidades, skus, nota)
                         VALUES (:u, :n, :k, :nota)"""),
                 {"u": int(id_ubicacion), "n": int(tot[0]), "k": int(tot[1]), "nota": nota or None})
    conn.execute(text("""UPDATE Vencimiento_Ubicacion vu SET revisado = NOW()
                         FROM Stock_Ubicaciones su
                         WHERE su.sku = vu.sku AND su.id_ubicacion = vu.id_ubicacion
                           AND vu.id_ubicacion = :u AND su.cantidad > 0"""), {"u": int(id_ubicacion)})


SQL_REVISIONES = """
    SELECT u.id_ubicacion, u.nombre AS "Estante",
           COALESCE((SELECT SUM(cantidad) FROM Stock_Ubicaciones su WHERE su.id_ubicacion = u.id_ubicacion AND su.cantidad > 0), 0) AS "Unidades",
           r.fecha AS "Último inventario", r.unidades AS "Unidades contadas", r.nota AS "Nota",
           (CURRENT_DATE - r.fecha::date) AS "Días"
    FROM Ubicaciones_Estandar u
    LEFT JOIN LATERAL (SELECT fecha, unidades, nota FROM Revision_Estante re
                       WHERE re.id_ubicacion = u.id_ubicacion ORDER BY fecha DESC LIMIT 1) r ON TRUE
"""


def hace_cuanto(dias):
    if dias is None or dias != dias:
        return "nunca"
    dias = int(dias)
    return "hoy" if dias == 0 else ("ayer" if dias == 1 else f"hace {dias} días")
