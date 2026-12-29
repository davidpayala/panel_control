#!/home/panel-control/panel-control/.venv/bin/python
"""Balance mensual: ingresos, costos y ganancia del mes (pedido del usuario, 29-dic-2026). Va al grupo «Balance Mensual» el día 1.

Ingresos  : ventas no anuladas del mes (total de la venta, con el envío cobrado).
Productos : costo de lo VENDIDO (no de lo comprado), regla única en publicidad.costo_linea: costo registrado; lente sin costo →
            lista de Zigma; lo demás sin costo → 70 % de lo que pagó el cliente.
Envíos    : moto por venta (envios_moto) y agencia según las facturas Shalom/Marvisur/Olva del mes.
Comisiones: tarjeta y Mercado Libre, por venta (comisiones_pago.py).
SUNAT     : se paga en el mes la cuota del MES ANTERIOR (lo declarado), según el mayor entre sus boletas y compras: S/ 20 si es menor a 5000, S/ 50 hasta 8000.
Gastos    : facturas_compra registradas del mes. La mercadería NO se resta (ya está en el costo de lo vendido).
Publicidad: aparte. Pagos del mes por canal y ventas que vinieron de una campaña (publicidad_ventas).
Lo que no se sabe qué es queda «por clasificar»: no se resta y se avisa.

    ./balance_mensual.py resumen [AAAA-MM]        ./balance_mensual.py gastos [AAAA-MM]
    ./balance_mensual.py ventas [AAAA-MM]         ./balance_mensual.py clasificar ID gasto|mercaderia|envio|traer|publicidad|excluir
    ./balance_mensual.py comision ID_VENTA MONTO  (0 = no tuvo comisión)
    ./balance_mensual.py excel RUTA [AAAA-MM]     ./balance_mensual.py enviar [AAAA-MM]   (sin mes: el anterior; lo usa el cron)
"""
import argparse
import base64
import datetime as dt
import io
import json
import os
import re
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
from sqlalchemy import text  # noqa: E402

import comisiones_pago  # noqa: E402
import publicidad  # noqa: E402
from database import engine  # noqa: E402

GRUPO, LINEA = "120363435132882258@g.us", "principal"
MESES = "enero febrero marzo abril mayo junio julio agosto septiembre octubre noviembre diciembre".split()
GASTOS_DESDE = dt.date(2026, 12, 1)      # antes no se registraban los gastos: esos meses no son comparables
GRUPOS = {"gasto": "Gastos del negocio", "mercaderia": "Mercadería", "envio": "Envíos por agencia", "traer": "Traer mercadería (moto)",
          "publicidad": "Publicidad", "excluir": "Excluido", "?": "Por clasificar"}
REGLAS = [("excluir", r"sunat"), ("envio", r"shalom|marvisur|olva"), ("mercaderia", r"zigma"),
          ("gasto", r"google|anthropic|openai|contabo|punto\.?pe|red cientifica|hosting|hostinger|macrodroid|aliexpress")]


def s(v):
    v = float(v or 0)
    return f"{'-' if v < 0 else ''}S/ {abs(v):,.2f}"


def rango(mes=None, anterior=False):
    hoy = dt.date.today()
    if mes:
        try:
            ini = dt.datetime.strptime(mes, "%Y-%m").date()
        except ValueError:
            sys.exit("El mes va como AAAA-MM, por ejemplo 2026-12.")
    else:
        ini = hoy.replace(day=1)
        if anterior:
            ini = (ini - dt.timedelta(days=1)).replace(day=1)
    return ini, (ini + dt.timedelta(days=32)).replace(day=1)


def preparar():
    publicidad.preparar()
    with engine.begin() as c:
        c.exec_driver_sql("""CREATE TABLE IF NOT EXISTS balance_clasificacion (
            id_factura integer PRIMARY KEY, grupo text NOT NULL, creado timestamp DEFAULT now());
          CREATE TABLE IF NOT EXISTS balance_mensual (mes date PRIMARY KEY, datos jsonb NOT NULL, enviado timestamp DEFAULT now())""")


def compras(c, ini, fin):
    ads = {r[0] for r in c.execute(text("SELECT id_factura_compra FROM v_publicidad_pagos"))}
    manual = dict(c.execute(text("SELECT id_factura, grupo FROM balance_clasificacion")).fetchall())
    out = []
    for f in c.execute(text("""SELECT id, fecha_emision AS fecha, tipo, razon_social AS nombre, descripcion, moneda, total,
              coalesce(total_pen, CASE WHEN moneda = 'PEN' THEN total END) AS pen
            FROM facturas_compra WHERE estado = 'registrada' AND fecha_emision >= :a AND fecha_emision < :b ORDER BY fecha_emision, id"""),
                       {"a": ini, "b": fin}).mappings():
        f = dict(f)
        if f["id"] in manual:
            g = manual[f["id"]]
        elif f["id"] in ads:
            g = "publicidad"
        elif f["tipo"] == "Envío en moto":
            g = "traer"
        else:
            g = next((k for k, p in REGLAS if re.search(p, f["nombre"] or "", re.I)), "?")
        f["grupo"], f["sin_cambio"], f["pen"] = g, f["pen"] is None, float(f["pen"] or 0)
        out.append(f)
    return out


def sunat(c, ini, fin):
    """Mismas cifras que Ventas → Reportes de Facturación. Los topes son los que dio el usuario (29-dic-2026)."""
    p = {"a": ini, "b": fin}
    ventas = float(c.execute(text("""SELECT coalesce(sum(total_venta), 0) FROM ventas WHERE facturado AND numero_boleta LIKE 'EB%'
        AND NOT coalesce(anulado, false) AND fecha_facturacion >= :a AND fecha_facturacion < :b"""), p).scalar())
    comprado = float(c.execute(text("""SELECT coalesce(sum(total_pen * CASE WHEN tipo = 'Nota de crédito' AND sustento THEN -1 ELSE 1 END), 0)
        FROM facturas_compra WHERE estado = 'registrada' AND fecha_emision >= :a AND fecha_emision < :b"""), p).scalar())
    return {"boletas": ventas, "compras": comprado, "cuota": 20.0 if max(ventas, comprado) < 5000 else 50.0}


def tipo_producto(d):
    cat, macro = d["categoria"] or "", (d["macro_categoria"] or "").lower()
    if cat == "Estilo Natural":
        return "Lentes naturales"
    if cat.startswith("Estilo"):
        return "Lentes de fantasía"
    return "Pelucas" if cat.startswith("Peluca") or macro == "pelucas" else "Líquidos, accesorios y otros"


def calcular(ini, fin):
    with engine.connect() as c:
        ids = [r[0] for r in c.execute(text("""SELECT id_venta FROM ventas WHERE fecha_venta >= :a AND fecha_venta < :b
            AND NOT coalesce(anulado, false) ORDER BY fecha_venta"""), {"a": ini, "b": fin})]
        camp = dict(c.execute(text("""SELECT v.id_venta, max(k.canal) FROM publicidad_ventas v JOIN publicidad_campanas k ON k.id = v.id_campana
            WHERE NOT v.quitada GROUP BY 1""")).fetchall())
        info = {r.id_venta: r for r in c.execute(text("""SELECT v.id_venta, v.tipo_envio, e.estado FROM ventas v
            LEFT JOIN envios_moto e USING (id_venta) WHERE v.fecha_venta >= :a AND v.fecha_venta < :b"""), {"a": ini, "b": fin})}
        ventas, lineas = [], []
        for i in ids:
            r = publicidad.costos(c, i)
            t = (info[i].tipo_envio or "").lower()
            ventas.append({"id": i, "fecha": r["fecha"], "tipo_envio": info[i].tipo_envio, "estado_moto": info[i].estado, "agencia": "agencia" in t,
                           "ml": "mercado libre" in t, "canal": camp.get(i), **{k: r[k] for k in ("ingreso", "prod", "envio", "comision", "gan", "debe", "est")}})
            lineas += [{"id": i, "tipo": tipo_producto(d), **d} for d in r["lineas"]]
        gastos, cuota = compras(c, ini, fin), sunat(c, (ini - dt.timedelta(days=1)).replace(day=1), ini)
        propio = sunat(c, ini, fin)      # lo de este mes se paga el próximo
        campanas = [dict(x) for x in c.execute(text("SELECT * FROM v_publicidad_resultado WHERE desde < :b AND hasta + 30 >= :a ORDER BY desde"),
                                               {"a": ini, "b": fin}).mappings()]
        anterior = c.execute(text("SELECT datos FROM balance_mensual WHERE mes = :m"), {"m": (ini - dt.timedelta(days=1)).replace(day=1)}).scalar()

    def total(g):
        return sum(f["pen"] for f in gastos if f["grupo"] == g)
    con, sin = [v for v in ventas if v["canal"]], [v for v in ventas if not v["canal"]]
    suma = lambda vs, k: sum(v[k] for v in vs)
    moto = suma([v for v in sin if not v["agencia"]], "envio")
    con_agencia = suma([v for v in con if v["agencia"]], "envio")
    facturado = total("envio")
    if ini >= GASTOS_DESDE:
        agencia = max(facturado - con_agencia, 0)       # lo real; la parte de las ventas por publicidad va en su bloque
    else:
        agencia = suma([v for v in sin if v["agencia"]], "envio")
    d = {"mes": f"{ini:%Y-%m}", "n": len(ventas), "ingresos": suma(ventas, "ingreso"), "por_cobrar": suma(ventas, "debe"),
         "sin": {"n": len(sin), "ingresos": suma(sin, "ingreso"), "productos": suma(sin, "prod"), "moto": moto, "agencia": agencia, "comision": suma(sin, "comision")},
         "sunat": cuota, "sunat_proximo": propio,
         "gastos": total("gasto"), "traer": total("traer"), "mercaderia": total("mercaderia"), "por_clasificar": total("?"),
         "pub": {"n": len(con), "ingresos": suma(con, "ingreso"), "productos": suma(con, "prod"), "envios": suma(con, "envio"), "comision": suma(con, "comision"), "gastado": total("publicidad")}}
    x, p = d["sin"], d["pub"]
    x["ganancia"] = x["ingresos"] - x["productos"] - x["moto"] - x["agencia"] - d["gastos"] - d["traer"] - x["comision"] - cuota["cuota"]
    p["ganancia"] = p["ingresos"] - p["productos"] - p["envios"] - p["comision"] - p["gastado"]
    d["ganancia"] = x["ganancia"] + p["ganancia"]
    d["base"] = {b: sum(l["costo"] for l in lineas if l["base"] == b) for b in ("registrado", "lista", "70%")}
    d["tipos"] = {}
    for l in lineas:
        t = d["tipos"].setdefault(l["tipo"], {"u": 0, "ingresos": 0.0, "costo": 0.0})
        t["u"] += l["cantidad"]; t["ingresos"] += l["subtotal"]; t["costo"] += l["costo"]
    d["ml"] = sum(v["ml"] for v in ventas)
    return {"d": d, "ventas": ventas, "lineas": lineas, "gastos": gastos, "campanas": campanas, "anterior": anterior, "ini": ini, "fin": fin}


def mensaje(r):
    d, ini = r["d"], r["ini"]
    x, p, hoy = d["sin"], d["pub"], dt.date.today()
    parcial = f" (al {hoy:%d/%m})" if ini <= hoy < r["fin"] else ""
    pct = lambda v, t: f" ({v / t * 100:.0f} %)" if t else ""
    t = [f"📊 *Balance de {MESES[ini.month - 1]} {ini.year}*{parcial}", "",
         f"💵 Ingresos: *{s(d['ingresos'])}* · {d['n']} ventas",
         f"{'✅ Ganancia' if d['ganancia'] >= 0 else '🔻 Pérdida'}: *{s(d['ganancia'])}*{pct(d['ganancia'], d['ingresos'])}"]
    if r["anterior"]:
        a = r["anterior"]
        t.append(f"Mes anterior: ingresos {s(a['ingresos'])} · ganancia {s(a['ganancia'])}")
    t += ["", f"🛍️ *Negocio, sin publicidad* ({x['n']} ventas)", f"Ingresos: {s(x['ingresos'])}", f"− Productos vendidos: {s(x['productos'])}",
          f"− Envíos en moto: {s(x['moto'])}", f"− Envíos por agencia: {s(x['agencia'])}", f"− Traer mercadería: {s(d['traer'])}",
          f"− Gastos del negocio: {s(d['gastos'])}",
          *([f"− Comisiones de tarjeta y Mercado Libre: {s(x['comision'])}"] if x["comision"] else []),
          f"− Cuota SUNAT de {MESES[ini.month - 2]}: {s(d['sunat']['cuota'])} (boletas {s(d['sunat']['boletas'])}, compras {s(d['sunat']['compras'])})", f"= *{s(x['ganancia'])}*", "", "📣 *Publicidad y sus efectos*"]
    canales = {}
    for f in r["gastos"]:
        if f["grupo"] == "publicidad":
            k = "TikTok" if re.search("tiktok", f["nombre"], re.I) else "Google" if re.search("google", f["nombre"], re.I) else "Facebook/Instagram"
            canales[k] = canales.get(k, 0) + f["pen"]
    t.append(f"Gastado: {s(p['gastado'])}" + (" (" + " · ".join(f"{k} {s(v)}" for k, v in canales.items()) + ")" if canales else ""))
    t.append(f"Ventas que trajo: {p['n']} · ingresos {s(p['ingresos'])}" + (f" · productos, envíos y comisiones {s(p['productos'] + p['envios'] + p['comision'])}" if p["n"] else ""))
    t.append(f"= *{s(p['ganancia'])}*")
    for k in r["campanas"]:
        t.append(f"• {k['canal']} desde {k['desde']:%d/%m}, acumulado: {k['chats']} chats, {k['ventas']} ventas, " +
                 ("falta anotar el gasto" if k["base_publicidad"].startswith("falta") else f"gasto {s(k['costo_publicidad'])}, ganancia {s(k['ganancia_neta'])}"))
    if set(canales) - {"Google"}:
        t.append("_En Facebook/Instagram y TikTok no se puede saber qué ventas trajeron: se ve solo el gasto._")
    t += ["", "📦 *Por producto* (venta − costo del producto)"]
    for k, v in sorted(d["tipos"].items(), key=lambda q: -q[1]["ingresos"]):
        t.append(f"• {k}: {v['u']} u · {s(v['ingresos'])} − {s(v['costo'])} = {s(v['ingresos'] - v['costo'])}")
    n = []
    if d["base"]["70%"]:
        n.append(f"{s(d['base']['70%'])} del costo es estimado (70 % de lo que pagó el cliente)")
    if d["base"]["lista"]:
        n.append(f"{s(d['base']['lista'])} del costo es de lentes sin costo anotado (precio de lista de Zigma)")
    if d["mercaderia"]:
        n.append(f"Pagaste {s(d['mercaderia'])} en mercadería: no se resta, ya se cuenta el costo de lo vendido")
    if d["por_cobrar"]:
        n.append(f"Por cobrar, incluido en ingresos: {s(d['por_cobrar'])}")
    if d["ml"]:
        n.append(f"{d['ml']} ventas de Mercado Libre: no incluye lo que ML cobre por el envío")
    q = d["sunat_proximo"]
    n.append(f"SUNAT de {MESES[ini.month - 1]}, se paga en {MESES[ini.month % 12]}: {s(q['cuota'])} (boletas {s(q['boletas'])}, compras {s(q['compras'])})")
    mayor = max(q["boletas"], q["compras"])
    if mayor > 7500:          # el tope propio de boletas es 7500
        n.append(f"⚠️ SUNAT: {s(mayor)} en el mes; " + ("ya llegó al tope de S/ 8,000" if mayor >= 8000 else f"faltan {s(8000 - mayor)} para el tope de S/ 8,000"))
    if ini < GASTOS_DESDE:
        n.append("De este mes no hay gastos ni publicidad registrados: la ganancia real fue menor")
    if n:
        t += ["", "ℹ️ *Notas*"] + [f"• {q}" for q in n]
    dudas = [f for f in r["gastos"] if f["grupo"] == "?" or f["sin_cambio"]]
    if dudas:
        t += ["", "❓ *No sé qué son y no los resté.* Dime si es gasto, mercadería o no va:"]
        t += [f"• #{f['id']} {f['nombre']} · {f['fecha']:%d/%m} · {f['moneda']} {f['total']}" for f in dudas]
    return "\n".join(t)


def excel(r):
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill
    d, wb = r["d"], Workbook()
    x, p = d["sin"], d["pub"]

    def hoja(titulo, cab, filas, anchos):
        h = wb.create_sheet(titulo)
        h.append(cab)
        for f in filas:
            h.append(f)
        for q in h[1]:
            q.font, q.fill = Font(bold=True, color="FFFFFF"), PatternFill("solid", fgColor="1F4E78")
        for i, a in enumerate(anchos):
            h.column_dimensions["ABCDEFGHIJKL"[i]].width = a
        h.freeze_panes = "A2"
        for fila in h.iter_rows(min_row=2):
            for q in fila:
                if isinstance(q.value, float):
                    q.number_format = "#,##0.00"
                elif isinstance(q.value, dt.date):
                    q.number_format = "dd/mm/yyyy"
        return h
    wb.remove(wb.active)
    h = hoja("Resumen", ["Concepto", "S/"], [
        ["NEGOCIO, SIN PUBLICIDAD", None], ["Ingresos", x["ingresos"]], ["Productos vendidos", -x["productos"]], ["Envíos en moto", -float(x["moto"])],
        ["Envíos por agencia", -float(x["agencia"])], ["Traer mercadería", -float(d["traer"])], ["Gastos del negocio", -float(d["gastos"])],
        ["Comisiones de tarjeta y Mercado Libre", -float(x["comision"])], ["Cuota SUNAT (mes anterior)", -d["sunat"]["cuota"]],
        ["Ganancia sin publicidad", "=SUM(B3:B10)"], [None, None], ["PUBLICIDAD", None], ["Ingresos de ventas por publicidad", float(p["ingresos"])],
        ["Productos vendidos", -float(p["productos"])], ["Envíos", -float(p["envios"])], ["Comisiones", -float(p["comision"])], ["Gastado en publicidad", -float(p["gastado"])],
        ["Resultado de la publicidad", "=SUM(B14:B18)"], [None, None], ["GANANCIA DEL MES", "=B11+B19"]], [38, 16])
    for n in (2, 11, 13, 19, 21):
        h[f"A{n}"].font = h[f"B{n}"].font = Font(bold=True)
    for n in range(2, 22):
        h[f"B{n}"].number_format = "#,##0.00"
    hoja("Ventas", ["Venta", "Fecha", "Origen", "Envío", "Ingreso", "Costo productos", "Costo envío*", "Comisión", "Ganancia", "Por cobrar"],
         [[v["id"], v["fecha"].date(), v["canal"] or "Sin publicidad", v["tipo_envio"], v["ingreso"], float(v["prod"]), v["envio"], v["comision"], v["gan"], v["debe"]]
          for v in r["ventas"]] + [["* Agencia sin guía registrada: S/ 8 estimado; en el Resumen se usan las facturas reales."]], [9, 12, 16, 16, 12, 16, 13, 12, 12, 12])
    como = {"registrado": "Costo registrado", "lista": "Lista de Zigma", "70%": "70 % de lo pagado", "recargo": "Recargo de tarjeta"}
    hoja("Productos", ["Venta", "Tipo", "SKU", "Producto", "Cantidad", "Vendido", "Costo", "Ganancia", "De dónde sale el costo"],
         [[q["id"], q["tipo"], q["sku"], q["descripcion"], q["cantidad"], q["subtotal"], q["costo"], q["subtotal"] - q["costo"], como[q["base"]]]
          for q in r["lineas"]], [9, 26, 18, 55, 10, 12, 12, 12, 24])
    hoja("Gastos y compras", ["#", "Fecha", "Clasificación", "Proveedor", "Detalle", "S/", "¿Se resta?"],
         [[f["id"], f["fecha"], GRUPOS[f["grupo"]], f["nombre"], f["descripcion"], f["pen"],
           "No" if f["grupo"] in ("mercaderia", "excluir", "?") else "Sí"] for f in r["gastos"]], [7, 12, 24, 30, 60, 12, 12])
    b = io.BytesIO()
    wb.save(b)
    return b.getvalue()


def datos(a, anterior=False):
    preparar()
    return calcular(*rango(a.mes, anterior))


def cmd_resumen(a):
    print(mensaje(datos(a)))


def cmd_gastos(a):
    for f in datos(a)["gastos"]:
        print(f"#{f['id']} · {f['fecha']:%d/%m} · {GRUPOS[f['grupo']]} · {f['nombre']} · {s(f['pen'])} · {(f['descripcion'] or '')[:80]}")


def cmd_ventas(a):
    r = datos(a)
    for v in r["ventas"]:
        print(f"venta {v['id']} · {v['fecha']:%d/%m} · {v['canal'] or 'sin publicidad'} · {s(v['ingreso'])} − producto {s(v['prod'])} − envío {s(v['envio'])} − comisión {s(v['comision'])} = {s(v['gan'])}")
        for q in r["lineas"]:
            if q["id"] == v["id"]:
                print(f"    {q['cantidad']} x {q['descripcion'][:60]} · {s(q['subtotal'])} · costo {s(q['costo'])} ({q['base']})")


def cmd_clasificar(a):
    preparar()
    with engine.begin() as c:
        n = c.execute(text("SELECT razon_social FROM facturas_compra WHERE id = :i"), {"i": a.id}).scalar()
        if n is None:
            sys.exit(f"No existe la compra #{a.id}.")
        c.execute(text("INSERT INTO balance_clasificacion (id_factura, grupo) VALUES (:i, :g) ON CONFLICT (id_factura) DO UPDATE SET grupo = EXCLUDED.grupo"),
                  {"i": a.id, "g": a.grupo})
    print(f"#{a.id} {n} → {GRUPOS[a.grupo]}")


def cmd_excel(a):
    with open(a.ruta, "wb") as f:
        f.write(excel(datos(a)))
    print(a.ruta)


def cmd_enviar(a):
    import requests
    import grupos_wsp
    from waha_motor import headers_waha, url_waha
    comisiones_pago.sincronizar()
    try:
        publicidad.sincronizar()
    except Exception as e:
        print("aviso: publicidad sin actualizar:", str(e)[:200])
    r = datos(a, anterior=True)
    if not grupos_wsp.enviar_a_grupo(GRUPO, mensaje(r), LINEA):
        sys.exit("No se pudo enviar el balance al grupo.")
    if r["fin"] <= dt.date.today():       # solo los meses cerrados sirven para comparar
        with engine.begin() as c:
            c.execute(text("""INSERT INTO balance_mensual (mes, datos) VALUES (:m, CAST(:d AS jsonb))
                ON CONFLICT (mes) DO UPDATE SET datos = EXCLUDED.datos, enviado = now()"""), {"m": r["ini"], "d": json.dumps(r["d"], default=float)})
    q = requests.post(f"{url_waha('enviar_imagen')}/api/sendFile", headers=headers_waha(), timeout=60, json={
        "session": LINEA, "chatId": GRUPO, "caption": "Detalle por venta, producto y gasto",
        "file": {"mimetype": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "filename": f"Balance_{r['ini']:%Y-%m}.xlsx",
                 "data": base64.b64encode(excel(r)).decode()}})
    if q.status_code not in (200, 201):
        sys.exit(f"El balance salió, pero el Excel no: {q.status_code} {q.text[:200]}")
    print(dt.datetime.now(), "enviado", r["d"]["mes"])


def main():
    p = argparse.ArgumentParser(description="Balance mensual")
    sp = p.add_subparsers(dest="cmd", required=True)
    for n, f in (("resumen", cmd_resumen), ("gastos", cmd_gastos), ("ventas", cmd_ventas), ("enviar", cmd_enviar)):
        x = sp.add_parser(n); x.add_argument("mes", nargs="?"); x.set_defaults(f=f)
    x = sp.add_parser("comision"); x.add_argument("id", type=int); x.add_argument("monto", type=float); x.set_defaults(f=lambda a: comisiones_pago.anotar(a.id, a.monto))
    x = sp.add_parser("excel"); x.add_argument("ruta"); x.add_argument("mes", nargs="?"); x.set_defaults(f=cmd_excel)
    x = sp.add_parser("clasificar"); x.add_argument("id", type=int); x.add_argument("grupo", choices=[g for g in GRUPOS if g != "?"]); x.set_defaults(f=cmd_clasificar)
    a = p.parse_args(); a.f(a)


if __name__ == "__main__":
    main()
