#!/home/panel-control/panel-control/.venv/bin/python
"""Comisiones por cobrar con tarjeta: Mercado Pago (web y links mpago.la) y Mercado Libre. Pedido del usuario, 29-dic-2026.

Se guarda una fila por venta en comisiones_pago y se resta en balance_mensual.py y en la ganancia por campaña (publicidad.costos):
  · pedido web pagado con Mercado Pago  → comisión real que guarda WooCommerce (mercadopago_fee + financing_fee)
  · link mpago.la enviado por WhatsApp  → 6 % estimado de la venta más cercana del cliente (de 1 día antes a 7 después)
  · línea «Recargo/Comisión tarjeta»    → 6 % estimado
  · Mercado Libre                       → comisión real de la orden (sale_fee; el envío que cobre ML no está incluido)
Lo anotado a mano manda siempre. Cron diario 20:07; avisa en «Balance Mensual» lo nuevo para poder corregirlo.
"""
import argparse
import os
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402

PCT = 0.06
INICIO = "2026-12-01"
GRUPO = "120363435132882258@g.us"


def preparar():
    with engine.begin() as c:
        c.exec_driver_sql("""CREATE TABLE IF NOT EXISTS comisiones_pago (
            id_venta integer PRIMARY KEY, medio text NOT NULL, monto numeric NOT NULL, estimada boolean NOT NULL DEFAULT false,
            manual boolean NOT NULL DEFAULT false, referencia text, creado timestamp DEFAULT now())""")


def guardar(id_venta, medio, monto, estimada, referencia, manual=False):
    """True si la venta no tenía comisión. Lo real reemplaza a lo estimado; lo manual no se toca solo."""
    with engine.begin() as c:
        antes = c.execute(text("SELECT estimada, manual FROM comisiones_pago WHERE id_venta = :i"), {"i": id_venta}).first()
        if antes and not manual and (antes.manual or estimada or not antes.estimada):
            return False
        c.execute(text("""INSERT INTO comisiones_pago (id_venta, medio, monto, estimada, manual, referencia) VALUES (:i, :m, :x, :e, :a, :r)
            ON CONFLICT (id_venta) DO UPDATE SET medio = EXCLUDED.medio, monto = EXCLUDED.monto, estimada = EXCLUDED.estimada,
                manual = EXCLUDED.manual, referencia = coalesce(EXCLUDED.referencia, comisiones_pago.referencia)"""),
                  {"i": id_venta, "m": medio, "x": round(monto, 2), "e": estimada, "a": manual, "r": referencia})
        return not antes


def comision_woo(orden):
    """Comisión real de un pedido de WooCommerce pagado con Mercado Pago, o None si no la trae."""
    m = {x["key"]: x["value"] for x in orden.get("meta_data", [])}
    try:
        fee = float(m.get("mercadopago_fee") or 0)
        return fee + float(m.get("financing_fee") or 0) if fee else None
    except (TypeError, ValueError):
        return None


def web(desde):
    with engine.connect() as c:
        filas = c.execute(text("""SELECT p.id_pedido, p.id_venta, v.total_venta FROM pedidos_web p JOIN ventas v USING (id_venta)
            LEFT JOIN comisiones_pago k USING (id_venta) WHERE p.fecha_pedido >= :d AND p.pago ~* 'tarjeta|mercado ?pago'
            AND NOT coalesce(v.anulado, false) AND (k.id_venta IS NULL OR (k.estimada AND NOT k.manual))"""), {"d": desde}).fetchall()
    if not filas:
        return []
    from woocommerce import API
    api = API(url=os.getenv("WOO_URL"), consumer_key=os.getenv("WOO_KEY"), consumer_secret=os.getenv("WOO_SECRET"), version="wc/v3", timeout=30)
    out = []
    for f in filas:
        r = api.get(f"orders/{f.id_pedido}")
        if r.status_code != 200:
            print(f"aviso: el pedido web {f.id_pedido} respondió {r.status_code}")
            continue
        o = r.json()
        if o["payment_method"].startswith("woo-mercado-pago"):
            real = comision_woo(o)
            out.append((f.id_venta, "Tarjeta en la web", real if real is not None else float(f.total_venta) * PCT, real is None, f"web #{f.id_pedido}"))
    return out


def links(desde):
    """Un link por cliente y día → una sola venta. Si el mismo cliente recibió links seguidos, cuenta la misma venta una vez."""
    with engine.connect() as c:
        filas = c.execute(text("""WITH l AS (SELECT DISTINCT ON (id_cliente, fecha::date) id_cliente, fecha,
                  substring(contenido from 'mpago\\.la/\\w+') AS link FROM mensajes
                WHERE tipo ILIKE 'sal%' AND contenido ILIKE '%mpago.la/%' AND id_cliente IS NOT NULL AND fecha >= :d
                ORDER BY id_cliente, fecha::date, fecha DESC)
            SELECT l.link, v.id_venta, v.total_venta FROM l JOIN LATERAL (SELECT * FROM ventas v WHERE v.id_cliente = l.id_cliente
                AND NOT coalesce(v.anulado, false) AND v.fecha_venta BETWEEN l.fecha - interval '1 day' AND l.fecha + interval '7 days'
                ORDER BY abs(extract(epoch FROM v.fecha_venta - l.fecha)) LIMIT 1) v ON true"""), {"d": desde}).fetchall()
    return [(f.id_venta, "Link de pago", float(f.total_venta) * PCT, True, f.link) for f in filas]


def recargos(desde):
    with engine.connect() as c:
        filas = c.execute(text("""SELECT DISTINCT v.id_venta, v.total_venta FROM ventas v JOIN detalleventa d USING (id_venta)
            WHERE v.fecha_venta >= :d AND NOT coalesce(v.anulado, false) AND d.sku IS NULL AND d.descripcion ~* '(comisi|recargo)'"""), {"d": desde}).fetchall()
    return [(f.id_venta, "Tarjeta", float(f.total_venta) * PCT, True, None) for f in filas]


def mercado_libre(desde):
    with engine.connect() as c:
        filas = c.execute(text("""SELECT p.id_venta, array_agg(p.id_orden) AS ordenes FROM pedidos_ml p JOIN ventas v USING (id_venta)
            LEFT JOIN comisiones_pago k USING (id_venta) WHERE p.fecha_orden >= :d AND NOT coalesce(v.anulado, false) AND k.id_venta IS NULL
            GROUP BY 1"""), {"d": desde}).fetchall()
    out = []
    for f in filas:
        import meli
        fee = sum(float(i.get("sale_fee") or 0) * int(i["quantity"]) for n in f.ordenes for i in meli.get(f"/orders/{n}")["order_items"])
        out.append((f.id_venta, "Mercado Libre", fee, False, str(f.ordenes[0])))
    return out


def sincronizar(desde=INICIO):
    """Registra lo que falte y devuelve las filas nuevas. Si una fuente falla, las demás siguen."""
    preparar()
    nuevas = []
    for fuente in (web, mercado_libre, links, recargos):       # primero lo real
        try:
            nuevas += [f for f in fuente(desde) if guardar(*f)]
        except Exception as e:
            print(f"aviso: comisiones de {fuente.__name__}: {type(e).__name__}: {str(e)[:200]}")
    return nuevas


def cmd_diario(a):
    nuevas = sincronizar()
    if not nuevas:
        return print("sin comisiones nuevas")
    t = ["💳 *Comisiones registradas*"] + [f"• Venta #{i} · {m}: S/ {x:,.2f}" + (" (6 % estimado)" if e else "") for i, m, x, e, _ in nuevas]
    if any(f[3] for f in nuevas):
        t += ["", f"Si fue otro monto, escribe aquí «la comisión de la {nuevas[0][0]} fue 5.80». Si pagó por otro medio, «la {nuevas[0][0]} no tuvo comisión»."]
    print("\n".join(t))
    if not a.seco:
        import grupos_wsp
        print("enviado:", grupos_wsp.enviar_a_grupo(GRUPO, "\n".join(t)))


def anotar(id_venta, monto):
    preparar()
    if not 0 <= monto <= 2000:
        sys.exit("Ese monto no parece una comisión.")
    with engine.connect() as c:
        v = c.execute(text("SELECT total_venta FROM ventas WHERE id_venta = :i"), {"i": id_venta}).scalar()
    if v is None:
        sys.exit(f"No existe la venta {id_venta}.")
    if monto > float(v):
        sys.exit(f"La comisión no puede ser mayor que la venta (S/ {v}).")
    guardar(id_venta, "Anotada a mano", monto, False, None, manual=True)
    print(f"Venta {id_venta}: comisión S/ {monto:,.2f}" if monto else f"Venta {id_venta}: sin comisión")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Comisiones de tarjeta y Mercado Libre")
    p.add_argument("--seco", action="store_true", help="registra, pero no avisa en el grupo")
    cmd_diario(p.parse_args())
