#!/home/panel-control/panel-control/.venv/bin/python
"""Publicidad: costos, ingresos y ganancia de cada campaña pagada (pedido del usuario, 29-dic-2026).

Tablas
  publicidad_campanas : una fila por campaña (fechas, presupuesto, frase del chat, patrón del cobro en la tarjeta).
  publicidad_gasto    : lo consumido según la plataforma (acumulado a la fecha, sin IGV), con clics e impresiones.
  publicidad_ventas   : ventas atribuidas, con ingreso, costo de producto, costo de envío y ganancia antes de publicidad.
Vistas para balances
  v_publicidad_pagos     : TODO lo pagado en publicidad (Google Ads, Facebook, TikTok), por fecha y canal, en soles.
                           Sale de facturas_compra: en un balance NO sumar además facturas_compra por lo mismo.
  v_publicidad_resultado : por campaña, chats/ventas/ingresos/costos/publicidad/ganancia neta y retorno.

Atribución: chat que trae la frase de la web (web_snippets/km_medicion_whatsapp.php) y compra en 30 días, pedido web
que WooCommerce marcó como google/cpc de la campaña, o venta agregada a mano.
Costo de producto (costo_linea, la misma regla que balance_mensual.py): variantes.costo_compra; si falta y es lente, precios_zigma
(con/sin medida); si falta y no es lente, 70 % de lo que pagó el cliente (regla del usuario, 29-dic-2026; sale en «estimado»).
Costo de publicidad: el mayor entre lo consumido × (1 + IGV) × tipo de cambio (anotado) y lo cobrado en la tarjeta. La cuenta
es pospago: el cobro llega el día 1 o al pasar el límite. La retención de US$ 10 del alta (compra #47) NO es un gasto.

    ./publicidad.py resumen [--json]        ./publicidad.py gasto 12.50 [--clics 70 --impresiones 900]
    ./publicidad.py venta 670 [--quitar]    ./publicidad.py pagos        ./publicidad.py diario [--seco]
"""
import argparse
import datetime as dt
import json
import os
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
from sqlalchemy import text  # noqa: E402

from database import engine  # noqa: E402

DIAS = 30            # ventana para atribuir una venta a la campaña
SIN_COSTO = 0.70     # costo de lo que no es lente y no tiene costo registrado, sobre lo que pagó el cliente
ENVIO_AGENCIA = 8.0  # Shalom a cargo de la tienda cuando aún no hay monto (lo habitual en sus facturas)
ESQUEMA = """
CREATE TABLE IF NOT EXISTS publicidad_campanas (
  id serial PRIMARY KEY, canal text NOT NULL, nombre text NOT NULL UNIQUE, desde date NOT NULL, hasta date NOT NULL,
  moneda text NOT NULL DEFAULT 'USD', presupuesto numeric, igv numeric NOT NULL DEFAULT 0.18, frase text, utm text,
  patron_cobro text, nota text, creado timestamp DEFAULT now());
CREATE TABLE IF NOT EXISTS publicidad_gasto (
  id_campana integer REFERENCES publicidad_campanas(id), fecha date, consumido numeric NOT NULL, clics integer,
  impresiones integer, actualizado timestamp DEFAULT now(), PRIMARY KEY (id_campana, fecha));
CREATE TABLE IF NOT EXISTS publicidad_ventas (
  id_campana integer REFERENCES publicidad_campanas(id), id_venta integer, via text, cliente_nuevo boolean,
  fecha_venta timestamp, ingreso numeric, costo_producto numeric, costo_envio numeric, ganancia_antes_publicidad numeric,
  por_cobrar numeric, sin_costo text, estimado text, quitada boolean DEFAULT false, actualizado timestamp DEFAULT now(),
  PRIMARY KEY (id_campana, id_venta));
ALTER TABLE publicidad_campanas ADD COLUMN IF NOT EXISTS chats integer DEFAULT 0;
ALTER TABLE publicidad_ventas ADD COLUMN IF NOT EXISTS comision numeric DEFAULT 0;
CREATE OR REPLACE VIEW v_publicidad_pagos AS
SELECT id AS id_factura_compra, fecha_emision AS fecha,
       CASE WHEN razon_social ~* 'tiktok' THEN 'TikTok Ads' WHEN razon_social ~* 'google' THEN 'Google Ads' ELSE 'Meta Ads' END AS canal,
       razon_social, total, moneda, coalesce(total_pen, CASE WHEN moneda = 'PEN' THEN total END) AS total_pen
FROM facturas_compra
WHERE estado = 'registrada' AND razon_social ~* '(facebk|facebook|meta ?ads|meta platforms|tiktok ?ads|google ?\\*? ?ads)';
CREATE OR REPLACE VIEW v_publicidad_resultado AS
WITH tc AS (SELECT venta FROM tipo_cambio_sunat ORDER BY fecha DESC LIMIT 1),
b AS (
  SELECT c.*, g.consumido, g.clics, g.impresiones, g.fecha AS gasto_al,
    (SELECT coalesce(sum(p.total_pen), 0) FROM v_publicidad_pagos p WHERE p.razon_social ~* c.patron_cobro AND p.fecha >= c.desde) AS cobrado_tarjeta_pen,
    round(g.consumido * (1 + c.igv) * CASE WHEN c.moneda = 'USD' THEN (SELECT venta FROM tc) ELSE 1 END, 2) AS consumido_pen
  FROM publicidad_campanas c
  LEFT JOIN LATERAL (SELECT * FROM publicidad_gasto x WHERE x.id_campana = c.id ORDER BY x.fecha DESC LIMIT 1) g ON true),
v AS (
  SELECT id_campana, count(*) AS ventas, count(*) FILTER (WHERE cliente_nuevo) AS clientes_nuevos, sum(ingreso) AS ingresos,
    sum(costo_producto) AS costo_producto, sum(costo_envio) AS costo_envio, sum(ganancia_antes_publicidad) AS antes,
    sum(por_cobrar) AS por_cobrar, sum(comision) AS comision, string_agg(nullif(sin_costo, ''), '; ') AS sin_costo
  FROM publicidad_ventas WHERE NOT quitada GROUP BY 1)
SELECT b.id AS id_campana, b.canal, b.nombre, b.desde, b.hasta, b.presupuesto, b.moneda, b.impresiones, b.clics, b.chats,
  coalesce(v.ventas, 0) AS ventas, coalesce(v.clientes_nuevos, 0) AS clientes_nuevos, coalesce(v.ingresos, 0) AS ingresos,
  coalesce(v.costo_producto, 0) AS costo_producto, coalesce(v.costo_envio, 0) AS costo_envio,
  coalesce(v.antes, 0) AS ganancia_antes_publicidad, b.cobrado_tarjeta_pen, b.consumido, b.consumido_pen, b.gasto_al,
  greatest(b.consumido_pen, b.cobrado_tarjeta_pen) AS costo_publicidad,
  CASE WHEN b.consumido_pen IS NULL AND b.cobrado_tarjeta_pen = 0 THEN 'falta anotar el gasto' WHEN coalesce(b.consumido_pen, 0) < b.cobrado_tarjeta_pen THEN 'cobros de la tarjeta' ELSE 'consumo anotado + IGV' END AS base_publicidad,
  coalesce(v.antes, 0) - greatest(b.consumido_pen, b.cobrado_tarjeta_pen) AS ganancia_neta,
  round(coalesce(v.ingresos, 0) / nullif(greatest(b.consumido_pen, b.cobrado_tarjeta_pen), 0), 2) AS retorno_ingresos,
  coalesce(v.por_cobrar, 0) AS por_cobrar, v.sin_costo, coalesce(v.comision, 0) AS comision
FROM b LEFT JOIN v ON v.id_campana = b.id;
"""


def preparar():
    import comisiones_pago
    comisiones_pago.preparar()
    with engine.begin() as c:
        c.exec_driver_sql(ESQUEMA)
        c.execute(text("""INSERT INTO publicidad_campanas (canal, nombre, desde, hasta, moneda, presupuesto, frase, utm, patron_cobro, nota)
            VALUES ('Google Ads', 'KM | Búsqueda | Lentes fin de mes', '2026-12-29', '2027-01-06', 'USD', 42,
                    'vi sus lentes en Google', 'lentes-fin-de-mes', '5522457223', 'Primera campaña de Búsqueda; cuenta 552-245-7223')
            ON CONFLICT (nombre) DO NOTHING"""))


def campana(c):
    return c.execute(text("SELECT * FROM publicidad_campanas ORDER BY desde DESC, id DESC LIMIT 1")).mappings().one()


def costo_linea(d, zigma):
    """(costo total de la línea, de dónde sale): registrado | lista | 70% | recargo."""
    n, u, pagado = int(d["cantidad"] or 0), float(d["costo_compra"] or 0), float(d["subtotal"] or 0)
    desc = (d["descripcion"] or "").lower()
    if (d["categoria"] or "").startswith("Estilo") and (d["macro_categoria"] or "").lower() == "lentes":
        base = "registrado"
        if not u:
            try:
                con = abs(float(d["medida"] or 0)) > 0
            except ValueError:
                con = False
            u, base = zigma.get("lente-con-medida" if con else "lente-sin-medida", 0), "lista"
        return n * (u + zigma.get("estuche-simple", 0)), base       # cada par va con su estuche
    if not d["sku"] and ("comisi" in desc or "recargo" in desc):
        return 0.0, "recargo"                                       # no es producto; su costo es la comisión (comisiones_pago)
    if not u and "estuche simple" in desc:
        u = zigma.get("estuche-simple", 0)
    return (n * u, "registrado") if u else (round(pagado * SIN_COSTO, 2), "70%")


def costos(c, id_venta):
    """Ingreso, costos y avisos de una venta."""
    v = c.execute(text("""SELECT v.*, e.envio_paga, e.costo_real, e.costo_servicio, e.id_venta AS moto,
          (SELECT max(monto_envio) FROM shalom_registros s WHERE s.id_venta = v.id_venta AND s.estado = 'registrado') AS shalom
        FROM ventas v LEFT JOIN envios_moto e USING (id_venta) WHERE v.id_venta = :i"""), {"i": id_venta}).mappings().first()
    if not v:
        return None
    zigma = {t: float(x) for t, x in c.execute(text("SELECT tipo, costo FROM precios_zigma"))}
    producto, sin, est, lineas = 0.0, [], [], []
    for d in c.execute(text("""SELECT d.*, va.costo_compra, va.medida, p.categoria FROM detalleventa d
            LEFT JOIN variantes va ON va.sku = d.sku LEFT JOIN productos p ON p.id_producto = va.id_producto
            WHERE d.id_venta = :i ORDER BY d.id_detalle"""), {"i": id_venta}).mappings():
        costo, base = costo_linea(d, zigma)
        if base == "lista":
            est.append(f"{d['sku']}: precio de lista")
        elif base == "70%":
            est.append(f"{d['sku'] or d['descripcion']}: 70 % de lo pagado")
        producto += costo
        lineas.append({"sku": d["sku"], "descripcion": d["descripcion"] or "", "categoria": d["categoria"], "macro_categoria": d["macro_categoria"],
                       "cantidad": int(d["cantidad"] or 0), "subtotal": float(d["subtotal"] or 0), "costo": costo, "base": base})
    if v["moto"]:
        if v["envio_paga"] == "cliente":
            envio = 0.0
        elif v["costo_real"] is not None or v["costo_servicio"] is not None:
            envio = float(v["costo_real"] if v["costo_real"] is not None else v["costo_servicio"])
        else:
            envio = 10.0; est.append("envío en moto")
    elif "agencia" in (v["tipo_envio"] or "").lower():
        envio = float(v["shalom"] if v["shalom"] is not None else ENVIO_AGENCIA)
        if v["shalom"] is None:
            est.append("envío por agencia")
    elif "moto" in (v["tipo_envio"] or "").lower() or "lima" in (v["tipo_envio"] or "").lower():
        envio = 10.0; est.append("envío en moto")
    else:
        envio = 0.0; est.append(f"envío «{v['tipo_envio']}» contado en 0")
    try:
        debe = float(v["pendiente_pago"] or 0)
    except ValueError:
        debe = 0.0
    ingreso = float(v["total_venta"] or 0)
    comision = float(c.execute(text("SELECT monto FROM comisiones_pago WHERE id_venta = :i"), {"i": id_venta}).scalar() or 0)
    return {"ingreso": ingreso, "prod": producto, "envio": envio, "comision": comision, "gan": ingreso - producto - envio - comision, "debe": debe, "lineas": lineas,
            "sin": ", ".join(sin), "est": ", ".join(est), "fecha": v["fecha_venta"], "anulado": bool(v["anulado"]), "cliente": v["id_cliente"]}


def guardar_venta(c, id_campana, id_venta, via):
    r = costos(c, id_venta)
    if not r:
        return False
    nuevo = not c.execute(text("""SELECT EXISTS (SELECT 1 FROM ventas WHERE id_cliente = :c AND id_venta <> :i AND fecha_venta < :f
        AND NOT coalesce(anulado, false))"""), {"c": r["cliente"], "i": id_venta, "f": r["fecha"]}).scalar()
    if r["anulado"]:
        c.execute(text("DELETE FROM publicidad_ventas WHERE id_campana = :k AND id_venta = :i"), {"k": id_campana, "i": id_venta})
        return False
    c.execute(text("""INSERT INTO publicidad_ventas (id_campana, id_venta, via, cliente_nuevo, fecha_venta, ingreso, costo_producto,
            costo_envio, comision, ganancia_antes_publicidad, por_cobrar, sin_costo, estimado)
        VALUES (:k, :i, :via, :nuevo, :fecha, :ingreso, :prod, :envio, :comision, :gan, :debe, :sin, :est)
        ON CONFLICT (id_campana, id_venta) DO UPDATE SET ingreso = EXCLUDED.ingreso, costo_producto = EXCLUDED.costo_producto,
            costo_envio = EXCLUDED.costo_envio, comision = EXCLUDED.comision, ganancia_antes_publicidad = EXCLUDED.ganancia_antes_publicidad,
            por_cobrar = EXCLUDED.por_cobrar, sin_costo = EXCLUDED.sin_costo, estimado = EXCLUDED.estimado, actualizado = now()"""),
              {**{k: x for k, x in r.items() if k != "lineas"}, "k": id_campana, "i": id_venta, "via": via, "nuevo": nuevo})
    return True


def pedidos_web_del_anuncio(c, k):
    ids = c.execute(text("SELECT id_pedido, id_venta FROM pedidos_web WHERE fecha_pedido >= :d AND id_venta IS NOT NULL"),
                    {"d": k["desde"]}).fetchall()
    if not ids:
        return []
    from woocommerce import API
    api = API(url=os.getenv("WOO_URL"), consumer_key=os.getenv("WOO_KEY"), consumer_secret=os.getenv("WOO_SECRET"), version="wc/v3", timeout=40)
    out = []
    for id_pedido, id_venta in ids:
        r = api.get(f"orders/{id_pedido}")
        if r.status_code != 200:
            print(f"aviso: el pedido web {id_pedido} respondió {r.status_code}")
            continue
        m = {x["key"]: str(x["value"]) for x in r.json().get("meta_data", []) if x["key"].startswith("_wc_order_attribution_")}
        if m.get("_wc_order_attribution_utm_campaign") == k["utm"]:
            out.append(id_venta)
    return out


def sincronizar():
    preparar()
    with engine.begin() as c:
        k = campana(c)
        fin = k["hasta"] + dt.timedelta(days=DIAS)
        chats = c.execute(text("""SELECT id_cliente, telefono, min(fecha) AS inicio FROM mensajes WHERE tipo ILIKE 'entr%'
            AND contenido ILIKE :f AND fecha >= :d GROUP BY 1, 2"""), {"f": f"%{k['frase']}%", "d": k["desde"]}).fetchall()
        c.execute(text("UPDATE publicidad_campanas SET chats = :n WHERE id = :k"), {"n": len({x.telefono for x in chats}), "k": k["id"]})
        for x in chats:
            for (i,) in c.execute(text("""SELECT id_venta FROM ventas WHERE id_cliente = :c AND NOT coalesce(anulado, false)
                    AND fecha_venta BETWEEN :a AND CAST(:a AS timestamp) + interval '30 days' AND fecha_venta::date <= :fin"""),
                                  {"c": x.id_cliente, "a": x.inicio, "fin": fin}).fetchall():
                guardar_venta(c, k["id"], i, "chat")
        try:
            for i in pedidos_web_del_anuncio(c, k):
                guardar_venta(c, k["id"], i, "web")
        except Exception as e:
            print("aviso: no se pudo revisar los pedidos web:", str(e)[:150])
        for i, via in c.execute(text("SELECT id_venta, via FROM publicidad_ventas WHERE id_campana = :k"), {"k": k["id"]}).fetchall():
            guardar_venta(c, k["id"], i, via)   # refresca costos que se completan después (envío real, costo de compra)
    return k["id"]


def leer():
    i = sincronizar()
    with engine.connect() as c:
        r = dict(c.execute(text("SELECT * FROM v_publicidad_resultado WHERE id_campana = :i"), {"i": i}).mappings().one())
        r["detalle"] = [dict(x) for x in c.execute(text("SELECT * FROM publicidad_ventas WHERE id_campana = :i AND NOT quitada ORDER BY fecha_venta"), {"i": i}).mappings()]
    return r


def mensaje(r):
    s = lambda v: f"S/ {float(v or 0):,.2f}"
    neta = float(r["ganancia_neta"])
    t = [f"📣 *{r['canal']}* ({r['desde']:%d/%m} al {r['hasta']:%d/%m})",
         f"💬 Chats: {r['chats']} · 🛒 Ventas: {r['ventas']}" + (f" ({r['clientes_nuevos']} clientes nuevos)" if r["ventas"] else ""), "",
         f"Ingresos: {s(r['ingresos'])}", f"− Productos: {s(r['costo_producto'])}", f"− Envíos: {s(r['costo_envio'])}",
         *([f"− Comisión de tarjeta: {s(r['comision'])}"] if r["comision"] else []),
         f"− Publicidad: {s(r['costo_publicidad'])} ({r['base_publicidad']})",
         f"*{'✅ Ganancia' if neta >= 0 else '🔻 Falta recuperar'}: {s(abs(neta))}*"]
    if r["base_publicidad"] == "falta anotar el gasto":
        t[-1] = "✍️ Falta el gasto: escribe aquí cuánto muestra Google Ads (total en US$) y calculo la ganancia."
    if r["por_cobrar"]:
        t.append(f"Por cobrar: {s(r['por_cobrar'])}")
    if r["sin_costo"]:
        t.append(f"⚠️ Sin costo registrado (la ganancia real es menor): {r['sin_costo']}")
    if r["consumido"] is not None:
        t.append(f"Consumido al {r['gasto_al']:%d/%m}: {r['moneda']} {float(r['consumido']):.2f}" + (f" · {r['clics']} clics" if r["clics"] else ""))
    return "\n".join(t)


def cmd_resumen(a):
    r = leer()
    print(json.dumps(r, default=str, ensure_ascii=False, indent=1) if a.json else mensaje(r))
    if not a.json:
        for d in r["detalle"]:
            print(f"  venta {d['id_venta']} ({d['via']}) ingreso {d['ingreso']} − producto {d['costo_producto']} − envío {d['costo_envio']} = "
                  f"{d['ganancia_antes_publicidad']}" + (f" · estimado: {d['estimado']}" if d["estimado"] else ""))


def cmd_gasto(a):
    preparar()
    if a.monto < 0:
        sys.exit("El gasto no puede ser negativo.")
    with engine.begin() as c:
        k = campana(c)
        antes = c.execute(text("SELECT max(consumido) FROM publicidad_gasto WHERE id_campana = :k AND fecha < CURRENT_DATE"), {"k": k["id"]}).scalar()
        if antes is not None and a.monto < float(antes):
            sys.exit(f"Es el gasto TOTAL acumulado, no el del día: ya había {k['moneda']} {antes}. No se guardó.")
        c.execute(text("""INSERT INTO publicidad_gasto (id_campana, fecha, consumido, clics, impresiones) VALUES (:k, CURRENT_DATE, :m, :c, :i)
            ON CONFLICT (id_campana, fecha) DO UPDATE SET consumido = EXCLUDED.consumido, clics = coalesce(EXCLUDED.clics, publicidad_gasto.clics),
            impresiones = coalesce(EXCLUDED.impresiones, publicidad_gasto.impresiones), actualizado = now()"""),
                  {"k": k["id"], "m": a.monto, "c": a.clics, "i": a.impresiones})
    print(mensaje(leer()))


def cmd_venta(a):
    sincronizar()
    with engine.begin() as c:
        k = campana(c)
        if a.quitar:
            n = c.execute(text("UPDATE publicidad_ventas SET quitada = true WHERE id_campana = :k AND id_venta = :i"), {"k": k["id"], "i": a.id}).rowcount
            print(f"Venta {a.id} quitada de la campaña." if n else "Esa venta no estaba en la campaña.")
        elif guardar_venta(c, k["id"], a.id, "manual"):
            c.execute(text("UPDATE publicidad_ventas SET quitada = false WHERE id_campana = :k AND id_venta = :i"), {"k": k["id"], "i": a.id})
            print(f"Venta {a.id} sumada a la campaña.")
        else:
            print("Esa venta no existe o está anulada.")


def cmd_pagos(_a):
    preparar()
    with engine.connect() as c:
        for r in c.execute(text("SELECT * FROM v_publicidad_pagos ORDER BY fecha")).mappings():
            print(f"{r['fecha']} · {r['canal']} · {r['moneda']} {r['total']} · S/ {r['total_pen']} · {r['razon_social']}")


def cmd_diario(a):
    """20:17: guarda todo; avisa a diario durante la campaña, los lunes después y el cierre a los 30 días."""
    r, hoy = leer(), dt.date.today()
    cierre = r["hasta"] + dt.timedelta(days=DIAS)
    if hoy > cierre or not (hoy <= r["hasta"] or hoy.weekday() == 0 or hoy == cierre):
        return print(hoy, "guardado, sin aviso")
    msg = mensaje(r)
    if hoy <= r["hasta"]:
        msg += "\n\nSi ya gastaste más de US$ 21 y hay menos de 5 chats, pausa la campaña."
    if hoy == cierre:
        msg += "\n\n🏁 Resultado final: ya pasaron los 30 días para contar ventas."
    print(msg)
    if not a.seco:
        from videos import tiktok
        with engine.connect() as c:
            cfg = tiktok.config(c)
        print("enviado:", tiktok.avisar_grupo(cfg, msg))


def main():
    p = argparse.ArgumentParser(description="Costos, ingresos y ganancia de la publicidad")
    sp = p.add_subparsers(dest="cmd", required=True)
    x = sp.add_parser("resumen"); x.add_argument("--json", action="store_true"); x.set_defaults(f=cmd_resumen)
    x = sp.add_parser("gasto"); x.add_argument("monto", type=float); x.add_argument("--clics", type=int); x.add_argument("--impresiones", type=int); x.set_defaults(f=cmd_gasto)
    x = sp.add_parser("venta"); x.add_argument("id", type=int); x.add_argument("--quitar", action="store_true"); x.set_defaults(f=cmd_venta)
    sp.add_parser("pagos").set_defaults(f=cmd_pagos)
    x = sp.add_parser("diario"); x.add_argument("--seco", action="store_true"); x.set_defaults(f=cmd_diario)
    a = p.parse_args(); a.f(a)


if __name__ == "__main__":
    main()
