#!/home/panel-control/panel-control/.venv/bin/python
"""
cotizacion_cli.py — Listas de pedidos por mayor para el agente del grupo «Cotización X mayor».

Es lo ÚNICO que Claude puede ejecutar desde el grupo. Solo consulta y arma listas: no vende, no reserva stock
y no escribe a clientes. Lo único que publica es el Excel en el grupo de cotizaciones.

    ./cotizacion_cli.py chat TELEFONO [--desde AAAA-MM-DD] [--n 80]
            # mensajes del cliente (ambas líneas). Las fotos se guardan en /tmp/cotizaciones/<tel>/ y se muestra
            # la ruta para mirarlas con Read (capturas de la web con el código del lente, p. ej. «(NL211A)»)
    ./cotizacion_cli.py buscar TEXTO          # lentes por código, modelo, color o marca (máx. 25)
    ./cotizacion_cli.py stock SKU [SKU ...]   # stock propio, proveedor y precio. Base de un lente con medidas
            # (NL001C) = sin medida (-0000); para una medida: NL001C-0150
    ./cotizacion_cli.py enviar-excel --cliente NOMBRE [--telefono T] [--destino D]
            --item SKU:CANT [--item ...] [--confirmar SKU:MOTIVO ...] [--obs TEXTO ...] [--no-enviar]
            # arma el Excel (hoja Pedido + hoja Por confirmar) y lo manda al grupo como documento

Disponibilidad: «Stock propio» si tenemos ≥ cantidad; si no, «Pedir al proveedor» (lo que falte) si el proveedor lo
tiene (hoja del proveedor de cada día a las 07:40); si no, «Agotado».
"""
import argparse
import base64
import datetime as dt
import io
import os
import re
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())

import requests
from sqlalchemy import text

from database import engine

GRUPO = "120363414242930854@g.us"      # «Cotización X mayor» (por id: se puede renombrar)
LINEA = "principal"
CARPETA_FOTOS = "/tmp/cotizaciones"
RE_MEDIDA = re.compile(r"^(.*)-(\d{4})$")


def _tel(x):
    d = re.sub(r"\D", "", x or "")
    if len(d) == 9:
        d = "51" + d
    return d


# ==========================================
# Stock
# ==========================================
def info_sku(c, sku):
    """Datos de un SKU (acepta base de lente con medidas → -0000). None si no existe."""
    sku = sku.strip().upper()
    q = """SELECT v.sku, v.nombre_variante, v.stock_interno, v.stock_externo, v.stock_transito, v.precio,
                  v.precio_rebajado, p.marca, p.modelo, p.categoria, p.nombre, p.publicado
           FROM variantes v JOIN productos p USING (id_producto) WHERE UPPER(v.sku) = :s"""
    v = c.execute(text(q), {"s": sku}).mappings().fetchone()
    if not v:
        v = c.execute(text(q), {"s": sku + "-0000"}).mappings().fetchone()
    if not v:
        return None
    v = dict(v)
    m = RE_MEDIDA.match(v["sku"])
    base = m.group(1) if m and m.group(2) == "0000" else v["sku"]   # -0000 usa la fila de colores del proveedor
    pp = c.execute(text("SELECT disponible, estados FROM proveedor_presencia WHERE sku = :s"), {"s": base}).fetchone()
    if pp is None and base != v["sku"]:
        pp = c.execute(text("SELECT disponible, estados FROM proveedor_presencia WHERE sku = :s"), {"s": v["sku"]}).fetchone()
    v["prov_disponible"] = bool(pp and pp[0])
    v["prov_estado"] = (pp[1] if pp else None) or ("no lo trae" if pp is None else "")
    v["tiene_medidas"] = bool(c.execute(text("SELECT 1 FROM variantes WHERE sku LIKE :b AND sku <> :s LIMIT 1"),
                                        {"b": (m.group(1) if m else v["sku"]) + "-%", "s": v["sku"]}).fetchone())
    v["descripcion"] = " ".join(x for x in [v["marca"] and v["marca"].split(",")[0].strip(), v["modelo"], v["nombre_variante"]] if x)
    return v


def precio(v):
    pr = v["precio_rebajado"] if v["precio_rebajado"] and float(v["precio_rebajado"]) > 0 else v["precio"]
    return float(pr or 0)


def disponibilidad(v, cant):
    propio = max(int(v["stock_interno"] or 0), 0)
    if propio >= cant:
        return "Stock propio", propio, 0
    falta = cant - propio
    if v["prov_disponible"]:
        return ("Pedir al proveedor" if propio == 0 else f"{propio} propio + {falta} al proveedor"), propio, falta
    return ("Agotado" if propio == 0 else f"Solo {propio} propio (proveedor agotado)"), propio, falta


def linea_stock(v):
    med = " · tiene versión con medida" if v["tiene_medidas"] else ""
    return (f"{v['sku']} · {v['descripcion']} · {v['categoria'] or ''} · propio {v['stock_interno']} · "
            f"proveedor {'DISPONIBLE' if v['prov_disponible'] else (v['prov_estado'] or 'no')} · "
            f"precio S/{precio(v):.2f}{med}")


def cmd_stock(a):
    with engine.connect() as c:
        for s in a.skus:
            v = info_sku(c, s)
            print(linea_stock(v) if v else f"{s.upper()} · NO EXISTE en el panel (usa «buscar»)")


def cmd_buscar(a):
    t = " ".join(a.texto).strip()
    palabras = [p for p in re.split(r"\s+", t) if p]
    cond = " AND ".join(f"(v.sku ILIKE :p{i} OR p.modelo ILIKE :p{i} OR v.nombre_variante ILIKE :p{i} "
                        f"OR p.marca ILIKE :p{i} OR p.nombre ILIKE :p{i})" for i in range(len(palabras)))
    params = {f"p{i}": f"%{p}%" for i, p in enumerate(palabras)}
    with engine.connect() as c:
        skus = c.execute(text(f"""SELECT v.sku FROM variantes v JOIN productos p USING (id_producto)
                                  WHERE {cond} AND v.sku !~ '-(0[0-9][0-9][1-9]|0[0-9][1-9]0|0[1-9][0-9]0|[1-9][0-9]{{3}})$'
                                  ORDER BY v.sku LIMIT 25"""), params).scalars().all()
        if not skus:
            print("Sin resultados.")
        for s in skus:
            print(linea_stock(info_sku(c, s)))


# ==========================================
# Chat del cliente
# ==========================================
def cmd_chat(a):
    tel = _tel(a.telefono)
    desde = dt.date.fromisoformat(a.desde) if a.desde else dt.date.today() - dt.timedelta(days=7)
    with engine.connect() as c:
        cli = c.execute(text("SELECT id_cliente, nombre_corto FROM clientes WHERE telefono = :t LIMIT 1"), {"t": tel}).fetchone()
        filas = c.execute(text("""SELECT * FROM (SELECT id_mensaje, fecha, tipo, contenido, archivo_data, reply_content, session_name
                                  FROM mensajes WHERE telefono = :t AND fecha >= :d ORDER BY fecha DESC LIMIT :n) x
                                  ORDER BY fecha"""), {"t": tel, "d": desde, "n": a.n}).mappings().fetchall()
    print(f"Cliente: {cli[1] if cli else '(no registrado)'} · tel {tel}")
    if not filas:
        print(f"Sin mensajes desde {desde}.")
        return
    carpeta = os.path.join(CARPETA_FOTOS, tel)
    os.makedirs(carpeta, exist_ok=True)
    for m in filas:
        quien = "Cliente" if m["tipo"] == "ENTRANTE" else "Nosotros"
        t = (m["contenido"] or "").strip()
        if m["archivo_data"]:
            b = bytes(m["archivo_data"])
            ext = ".jpg" if b[:3] == b"\xff\xd8\xff" else ".png" if b[:4] == b"\x89PNG" else ".bin"
            ruta = os.path.join(carpeta, f"{m['id_mensaje']}{ext}")
            with open(ruta, "wb") as f:
                f.write(b)
            t = f"[archivo: {ruta}]" + ("" if t.startswith("📷") else f" {t}")
        if m["reply_content"]:
            t = f"(respondiendo a «{m['reply_content'][:100]}») {t}"
        print(f"[{m['fecha']:%d/%m %H:%M}] {quien}: {t[:600]}")


# ==========================================
# Excel
# ==========================================
def armar_excel(cliente, telefono, destino, items, confirmar, obs):
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side

    wb = Workbook()
    ws = wb.active
    ws.title = "Pedido"
    negrita, borde = Font(bold=True), Border(*(Side(style="thin", color="BBBBBB"),) * 4)
    cab = PatternFill("solid", fgColor="1F3864")
    colores = {"Stock propio": "E2EFDA", "Pedir al proveedor": "FFF2CC"}
    ws.append([f"Cotización por mayor — {cliente}"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append([f"Teléfono: {telefono or '—'}   ·   Destino: {destino or '—'}   ·   Fecha: {dt.date.today():%d/%m/%Y}"])
    ws.append([])
    columnas = ["#", "Código", "Lente", "Categoría", "Cantidad", "Precio web (S/)", "Subtotal (S/)",
                "Stock propio", "Proveedor", "Cómo se cubre"]
    ws.append(columnas)
    for celda in ws[4]:
        celda.font, celda.fill, celda.border = Font(bold=True, color="FFFFFF"), cab, borde
        celda.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    resumen = {"propio": 0, "proveedor": 0, "agotado": 0}
    total_pares = total = 0
    for i, (v, cant) in enumerate(items, 1):
        como, propio, falta = disponibilidad(v, cant)
        usa_propio = min(propio, cant)
        resumen["propio"] += usa_propio
        if falta:
            resumen["proveedor" if v["prov_disponible"] else "agotado"] += falta
        pu = precio(v)
        total_pares += cant
        total += pu * cant
        ws.append([i, v["sku"], v["descripcion"], v["categoria"] or "", cant, pu, pu * cant, v["stock_interno"],
                   "Disponible" if v["prov_disponible"] else (v["prov_estado"] or "No").capitalize(), como])
        fila = ws.max_row
        relleno = PatternFill("solid", fgColor=colores.get(como, "FCE4D6" if "gotado" in como else "FFF2CC"))
        for celda in ws[fila]:
            celda.border = borde
        ws.cell(fila, 10).fill = relleno
        for col in (6, 7):
            ws.cell(fila, col).number_format = "#,##0.00"
    ws.append([])
    ws.append(["", "", "TOTAL", "", total_pares, "", total])
    for col in (3, 5, 7):
        ws.cell(ws.max_row, col).font = negrita
    ws.cell(ws.max_row, 7).number_format = "#,##0.00"
    ws.append([])
    ws.append(["", "", f"De nuestro stock: {resumen['propio']} · Pedir al proveedor: {resumen['proveedor']}"
               + (f" · Agotados: {resumen['agotado']}" if resumen["agotado"] else "")])
    ws.append(["", "", "Precio web unitario como referencia; el precio por mayor se define aparte."])
    ws.cell(ws.max_row, 3).font = Font(italic=True, color="666666")
    for col, ancho in zip("ABCDEFGHIJ", (5, 14, 38, 15, 10, 14, 14, 12, 14, 30)):
        ws.column_dimensions[col].width = ancho
    ws.freeze_panes = "A5"

    if confirmar or obs:
        ws2 = wb.create_sheet("Por confirmar")
        ws2.append(["Código", "Lente", "Motivo / observación", "Stock propio", "Proveedor"])
        for celda in ws2[1]:
            celda.font, celda.fill = Font(bold=True, color="FFFFFF"), cab
        for v, motivo in confirmar:
            if v:
                ws2.append([v["sku"], v["descripcion"], motivo, v["stock_interno"],
                            "Disponible" if v["prov_disponible"] else (v["prov_estado"] or "No").capitalize()])
            else:
                ws2.append(["", "", motivo])
        for o in obs:
            ws2.append(["", "", o])
        for col, ancho in zip("ABCDE", (14, 38, 70, 12, 14)):
            ws2.column_dimensions[col].width = ancho
        for fila in ws2.iter_rows(min_row=2):
            fila[2].alignment = Alignment(wrap_text=True, vertical="top")
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue(), resumen, total_pares, total


def cmd_enviar_excel(a):
    items, confirmar, errores = [], [], []
    with engine.connect() as c:
        for it in a.item or []:
            sku, _, cant = it.partition(":")
            v = info_sku(c, sku)
            try:
                cant = int(cant or 1)
            except ValueError:
                errores.append(f"cantidad inválida en «{it}»")
                continue
            if not v:
                errores.append(f"{sku} no existe")
                continue
            items.append((v, cant))
        for it in a.confirmar or []:
            sku, _, motivo = it.partition(":")
            v = info_sku(c, sku)
            confirmar.append((v, motivo.strip() if v else f"{sku}: {motivo}".strip()))
    if errores:
        sys.exit("No se armó el Excel: " + "; ".join(errores))
    if not items:
        sys.exit("No hay ítems (--item SKU:CANT).")
    datos, resumen, pares, total = armar_excel(a.cliente, a.telefono, a.destino, items, confirmar, a.obs or [])
    nombre = re.sub(r"[^\w\-]+", "_", f"Cotizacion_{a.cliente}_{dt.date.today():%Y-%m-%d}").strip("_") + ".xlsx"
    os.makedirs(CARPETA_FOTOS, exist_ok=True)
    ruta = os.path.join(CARPETA_FOTOS, nombre)
    with open(ruta, "wb") as f:
        f.write(datos)
    print(f"Excel: {ruta} · {pares} pares · S/{total:.2f} a precio web · propio {resumen['propio']} · "
          f"proveedor {resumen['proveedor']} · agotado {resumen['agotado']}")
    for v, cant in items:
        print(f"  {v['sku']} x{cant}: {disponibilidad(v, cant)[0]}")
    if a.no_enviar or os.getenv("COTIZACION_PRUEBA"):
        return
    from waha_motor import url_waha, headers_waha
    r = requests.post(f"{url_waha('enviar_imagen')}/api/sendFile", headers=headers_waha(), timeout=60, json={
        "session": LINEA, "chatId": GRUPO, "caption": f"📋 Lista de {a.cliente}",
        "file": {"mimetype": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                 "filename": nombre, "data": base64.b64encode(datos).decode()}})
    if r.status_code not in (200, 201):
        sys.exit(f"No se pudo enviar el Excel al grupo: {r.status_code} {r.text[:200]}")
    print("Excel enviado al grupo.")


def main():
    ap = argparse.ArgumentParser(description="Listas de pedidos por mayor (grupo «Cotización X mayor»)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("chat", help="mensajes del cliente (fotos → archivos para mirar)")
    p.add_argument("telefono")
    p.add_argument("--desde", help="AAAA-MM-DD (por defecto, últimos 7 días)")
    p.add_argument("--n", type=int, default=80)
    p.set_defaults(f=cmd_chat)
    p = sub.add_parser("buscar", help="lentes por código, modelo, color o marca")
    p.add_argument("texto", nargs="+")
    p.set_defaults(f=cmd_buscar)
    p = sub.add_parser("stock", help="stock propio, proveedor y precio de uno o más SKU")
    p.add_argument("skus", nargs="+")
    p.set_defaults(f=cmd_stock)
    p = sub.add_parser("enviar-excel", help="arma el Excel del pedido y lo manda al grupo")
    p.add_argument("--cliente", required=True)
    p.add_argument("--telefono")
    p.add_argument("--destino")
    p.add_argument("--item", action="append", help="SKU:CANT (repetible)")
    p.add_argument("--confirmar", action="append", help="SKU:MOTIVO de lo que hay que confirmar con el cliente")
    p.add_argument("--obs", action="append", help="observación general (repetible)")
    p.add_argument("--no-enviar", action="store_true", help="solo arma el archivo")
    p.set_defaults(f=cmd_enviar_excel)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
