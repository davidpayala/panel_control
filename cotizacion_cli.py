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
            [--precio-mayor 55=33 ...] [--pregunta TEXTO ...] [--envio-cliente]
            # arma el Excel (hoja Pedido + hoja Por confirmar) y el PDF para el cliente (A–E) y los manda al grupo.
            # Imprime las líneas «* Xu Nombre proveedor» de lo que hay que pedir (Nombre Proveedor de Compras o,
            # si está vacío, «Producto - SKU») y las de lo que no tiene nadie. Al final manda aparte al grupo el
            # mensaje para reenviar al cliente (saludo, pares, precio, total, envío, pago adelantado, Yape, datos).
            # Queda guardada con número (#N) para mandarla al cliente después.
    ./cotizacion_cli.py cotizaciones [--telefono T]   # cotizaciones guardadas y si ya se enviaron al cliente
    ./cotizacion_cli.py falta-pedir N         # qué falta pedir HOY para la cotización #N, con el stock de ahora: líneas
            # para el proveedor y, por lente, cuánto pidió el cliente, cuánto tenemos y cuánto falta. No envía nada
    ./cotizacion_cli.py enviar-cliente N --autorizado "texto de David" [--reenviar]
            # manda el PDF y el mensaje de la cotización #N al WhatsApp del cliente (por la línea donde conversa).
            # SOLO cuando David dice explícitamente en el grupo que está conforme / que se la mande.
            # Columnas A–E = lo que se manda al cliente; debajo, resumen por precio base (no rebajado):
            # cantidad · detalle · precio x mayor · total (= cantidad × precio) y TOTAL (suma). F en adelante es interno.
            # Lentes siempre SIN medida (base → -0000) salvo que el cliente diga la medida.

Disponibilidad: «Stock propio» si tenemos ≥ cantidad; si no, «Pedir al proveedor» (lo que falte) si el proveedor lo
tiene (hoja del proveedor, leída a las 07:40 y 14:40); si no, «Agotado».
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
                  v.precio_rebajado, v.medida, p.marca, p.modelo, p.categoria, p.nombre, p.publicado, p.nombre_proveedor,
                  COALESCE(foto_publica(v.url_imagen), foto_publica(p.url_imagen)) AS imagen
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
    # como en Compras: «Nombre Proveedor»; si está vacío, «Producto - SKU» (Producto = marca modelo - nombre (medida))
    v["nombre_compra"] = (v["nombre_proveedor"] or "").strip() or (
        f"{v['marca'] or ''} {v['modelo'] or ''} - {v['nombre'] or ''} ({v['medida'] or ''}) - {v['sku']}")
    # el color va de productos.nombre (lo que se sincroniza con la web); variantes.nombre_variante puede estar desfasado
    # (p. ej. NL031B decía «Blue» siendo Breeze Green)
    color = (v["nombre"] or "").strip() or (v["nombre_variante"] or "").strip()
    v["descripcion"] = " ".join(x for x in [v["marca"] and v["marca"].split(",")[0].strip(), v["modelo"], color] if x)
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
def precio_base(v):
    """Precio regular (no rebajado): es el que agrupa la cotización por mayor."""
    return float(v["precio"] or 0)


def armar_excel(cliente, telefono, destino, items, confirmar, obs, precios_mayor=None):
    """Hoja «Pedido»: A–E es lo que David manda al cliente (#, código, lente, categoría, cantidad y debajo el
    resumen por precio base: cantidad · detalle · precio x mayor · total); F en adelante es interno."""
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side

    precios_mayor = precios_mayor or {}
    wb = Workbook()
    wb.calculation.fullCalcOnLoad = True
    ws = wb.active
    ws.title = "Pedido"
    negrita, borde = Font(bold=True), Border(*(Side(style="thin", color="BBBBBB"),) * 4)
    cab = PatternFill("solid", fgColor="1F3864")
    interno = PatternFill("solid", fgColor="7F7F7F")
    colores = {"Stock propio": "E2EFDA", "Pedir al proveedor": "FFF2CC"}
    ws.append([f"Cotización por mayor — {cliente}"])
    ws["A1"].font = Font(bold=True, size=14)
    ws.append([f"Teléfono: {telefono or '—'}   ·   Destino: {destino or '—'}   ·   Fecha: {dt.date.today():%d/%m/%Y}"])
    ws.append([])
    solo_lentes = all(clase_general(v) == "lentes" for v, _ in items)
    ws.append(["#", "Código", "Lente" if solo_lentes else "Producto", "Categoría", "Cantidad",
               "Precio base (S/)", "Stock propio", "Proveedor", "Cómo se cubre"])
    for celda in ws[4]:
        celda.font, celda.border = Font(bold=True, color="FFFFFF"), borde
        celda.fill = cab if celda.column <= 5 else interno
        celda.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    resumen = {"propio": 0, "proveedor": 0, "agotado": 0}
    grupos = {}                         # precio base → cantidad
    for i, (v, cant) in enumerate(items, 1):
        como, propio, falta = disponibilidad(v, cant)
        resumen["propio"] += min(propio, cant)
        if falta:
            resumen["proveedor" if v["prov_disponible"] else "agotado"] += falta
        pb = precio_base(v)
        grupos[pb] = grupos.get(pb, 0) + cant
        ws.append([i, v["sku"], v["descripcion"], v["categoria"] or "", cant, pb, v["stock_interno"],
                   "Disponible" if v["prov_disponible"] else (v["prov_estado"] or "No").capitalize(), como])
        fila = ws.max_row
        for celda in ws[fila]:
            celda.border = borde
        ws.cell(fila, 5).alignment = Alignment(horizontal="center")
        ws.cell(fila, 6).number_format = "#,##0.00"
        ws.cell(fila, 9).fill = PatternFill("solid", fgColor=colores.get(como, "FCE4D6" if "gotado" in como else "FFF2CC"))

    # resumen por precio base (dentro de A–E)
    ws.append([])
    ws.append(["", "Cantidad", "Detalle", "Precio x mayor (S/)", "Total (S/)"])
    fila_cab = ws.max_row
    for col in range(2, 6):
        c = ws.cell(fila_cab, col)
        c.font, c.fill, c.border = Font(bold=True, color="FFFFFF"), cab, borde
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
    primera = fila_cab + 1
    total_pares, total, faltan_precios = 0, 0.0, []
    for pb in sorted(grupos, reverse=True):
        cant, pm = grupos[pb], precios_mayor.get(pb)
        ws.append(["", cant, f"{titulo_por_precio(items)[pb]} · S/ {pb:.2f} c/u (precio regular)", pm])
        f = ws.max_row
        ws.cell(f, 5).value = f"=B{f}*D{f}"
        for col in range(2, 6):
            ws.cell(f, col).border = borde
        ws.cell(f, 2).alignment = Alignment(horizontal="center")
        for col in (4, 5):
            ws.cell(f, col).number_format = "#,##0.00"
        if pm is None:
            ws.cell(f, 4).fill = PatternFill("solid", fgColor="FFFF00")
            faltan_precios.append(pb)
        else:
            total += cant * pm
        total_pares += cant
    ultima = ws.max_row
    ws.append(["", f"=SUM(B{primera}:B{ultima})", "", "TOTAL", f"=SUM(E{primera}:E{ultima})"])
    f = ws.max_row
    for col in (2, 4, 5):
        ws.cell(f, col).font, ws.cell(f, col).border = negrita, borde
    ws.cell(f, 2).alignment = Alignment(horizontal="center")
    ws.cell(f, 5).number_format = "#,##0.00"
    # notas internas (fuera de A–E)
    ws.cell(fila_cab, 7, f"De nuestro stock: {resumen['propio']} · Pedir al proveedor: {resumen['proveedor']}"
            + (f" · Agotados: {resumen['agotado']}" if resumen["agotado"] else "")).font = Font(italic=True, color="666666")
    if faltan_precios:
        ws.cell(fila_cab + 1, 7, "Falta el precio por mayor (celda amarilla)").font = Font(bold=True, color="C00000")
    for col, ancho in zip("ABCDEFGHI", (5, 14, 40, 16, 12, 14, 12, 14, 30)):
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
    return buf.getvalue(), resumen, total_pares, total, grupos, faltan_precios


def armar_pdf(cliente, telefono, destino, items, grupos, precios_mayor):
    """Lo mismo que las columnas A–E del Excel (lo que va al cliente), con los totales ya calculados."""
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import getSampleStyleSheet
    from reportlab.lib.units import cm
    from reportlab.platypus import Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

    buf = io.BytesIO()
    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=1.5 * cm, rightMargin=1.5 * cm, topMargin=1.5 * cm,
                            bottomMargin=1.5 * cm, title=f"Cotización por mayor — {cliente}")
    est = getSampleStyleSheet()
    azul = colors.HexColor("#1F3864")
    gris = colors.HexColor("#BBBBBB")
    partes = [Paragraph(f"<b>Cotización por mayor — {cliente}</b>", est["Title"]),
              Paragraph(f"Teléfono: {telefono or '—'} · Destino: {destino or '—'} · Fecha: {dt.date.today():%d/%m/%Y}",
                        est["Normal"]), Spacer(1, 0.4 * cm)]
    filas = [["#", "Código", "Lente" if all(clase_general(v) == "lentes" for v, _ in items) else "Producto",
              "Categoría", "Cantidad"]]
    filas += [[i, v["sku"], v["descripcion"], v["categoria"] or "", cant] for i, (v, cant) in enumerate(items, 1)]
    t = Table(filas, colWidths=[1 * cm, 2.8 * cm, 8 * cm, 3.2 * cm, 2 * cm], repeatRows=1)
    t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), azul), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                           ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("GRID", (0, 0), (-1, -1), 0.5, gris),
                           ("FONTSIZE", (0, 0), (-1, -1), 9), ("ALIGN", (0, 0), (0, -1), "CENTER"),
                           ("ALIGN", (4, 0), (4, -1), "CENTER"), ("VALIGN", (0, 0), (-1, -1), "MIDDLE")]))
    partes += [t, Spacer(1, 0.5 * cm)]
    res = [["Cantidad", "Detalle", "Precio x mayor (S/)", "Total (S/)"]]
    total, pares = 0.0, 0
    for pb in sorted(grupos, reverse=True):
        cant, pm = grupos[pb], precios_mayor.get(pb)
        pares += cant
        if pm is not None:
            total += cant * pm
        res.append([cant, f"{titulo_por_precio(items)[pb]} · S/ {pb:.2f} c/u (precio regular)", f"{pm:,.2f}" if pm is not None else "—",
                    f"{cant * pm:,.2f}" if pm is not None else "—"])
    res.append([pares, "", "TOTAL", f"{total:,.2f}"])
    t2 = Table(res, colWidths=[2 * cm, 9.6 * cm, 3.2 * cm, 2.2 * cm])
    t2.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), azul), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                            ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"), ("FONTNAME", (0, -1), (-1, -1), "Helvetica-Bold"),
                            ("GRID", (0, 0), (-1, -1), 0.5, gris), ("FONTSIZE", (0, 0), (-1, -1), 9),
                            ("ALIGN", (0, 0), (0, -1), "CENTER"), ("ALIGN", (2, 0), (-1, -1), "RIGHT"),
                            ("VALIGN", (0, 0), (-1, -1), "MIDDLE")]))
    partes.append(t2)
    partes += anexo_imagenes(items)
    doc.build(partes)
    return buf.getvalue()


CARPETA_IMG = os.path.join(CARPETA_FOTOS, "img")


def imagen_jpg(v, lado=700):
    """Foto del producto (la de la web, que trae nombre y SKU) en JPEG chico para el PDF. None si no hay."""
    url = v.get("imagen")
    if not url:
        return None
    os.makedirs(CARPETA_IMG, exist_ok=True)
    ruta = os.path.join(CARPETA_IMG, re.sub(r"[^\w\-]+", "_", url.rsplit("/", 1)[-1]) + f"_{lado}.jpg")
    if not os.path.exists(ruta):
        try:
            from PIL import Image
            r = requests.get(url, timeout=30, headers={"User-Agent": "Mozilla/5.0 (KM panel)"})
            r.raise_for_status()
            img = Image.open(io.BytesIO(r.content)).convert("RGB")
            img.thumbnail((lado, lado))
            if img.size[0] != img.size[1]:          # fotos no cuadradas (accesorios): centradas en fondo blanco
                lienzo = Image.new("RGB", (max(img.size),) * 2, "white")
                lienzo.paste(img, ((lienzo.size[0] - img.size[0]) // 2, (lienzo.size[1] - img.size[1]) // 2))
                img = lienzo
            img.save(ruta, "JPEG", quality=82, optimize=True)
        except Exception as e:
            print(f"(sin imagen para {v['sku']}: {e})")
            return None
    return ruta


def anexo_imagenes(items):
    """Páginas siguientes del PDF: foto de cada producto pedido con su cantidad (sin precios). 3 × 3 por página."""
    from reportlab.lib import colors
    from reportlab.lib.styles import ParagraphStyle
    from reportlab.lib.units import cm
    from reportlab.platypus import Image as RLImage, PageBreak, Paragraph, Table, TableStyle

    titulo = ParagraphStyle("anexo", fontName="Helvetica-Bold", fontSize=15, spaceAfter=10)
    pie = ParagraphStyle("cant", fontName="Helvetica-Bold", fontSize=11, alignment=1)
    lado = 5.4 * cm
    celdas = []
    for v, cant in items:
        ruta = imagen_jpg(v)
        foto = RLImage(ruta, width=lado, height=lado) if ruta else Paragraph(
            f"{v['descripcion']}<br/>({v['sku']})", ParagraphStyle("sin", fontSize=10, alignment=1))
        celdas.append([foto, Paragraph(f"{v['sku']} · Cantidad: {cant}", pie)])
    if not celdas:
        return []
    partes, por_pagina = [], 9
    for i in range(0, len(celdas), por_pagina):
        partes += [PageBreak(), Paragraph("Anexo: productos solicitados" + (" (cont.)" if i else ""), titulo)]
        bloque = celdas[i:i + por_pagina]
        filas = []
        for j in range(0, len(bloque), 3):
            trio = bloque[j:j + 3] + [["", ""]] * (3 - len(bloque[j:j + 3]))
            filas += [[c[0] for c in trio], [c[1] for c in trio]]
        t = Table(filas, colWidths=[6 * cm] * 3, rowHeights=[5.7 * cm, 0.9 * cm] * (len(filas) // 2))
        t.setStyle(TableStyle([("ALIGN", (0, 0), (-1, -1), "CENTER"), ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
                               ("TEXTCOLOR", (0, 0), (-1, -1), colors.HexColor("#1F3864"))]))
        partes.append(t)
    return partes


YAPE = "986203398 (David Perez Ayala)"


def saludo():
    h = dt.datetime.now().hour
    return "Buenos días" if h < 12 else "Buenas tardes" if h < 19 else "Buenas noches"


MARCAS_PANEL = ("♦️", "♦", "🌟", "🤖")          # marcas de perfil del panel: no son parte del nombre
NO_ES_NOMBRE = {"cliente", "nuevo", "nueva", "sin", "nombre", "km", "lentes", "lente", "mayor", "x", "tienda", "store",
                "shop", "boutique", "bazar", "ventas", "venta", "importaciones", "importadora", "distribuidora", "cosplay",
                "sra", "sr", "srta", "señora", "señor", "señorita", "mamá", "mama", "amor", "bebe", "bebé", "hola",
                "empresa", "negocio", "whatsapp", "sync", "prueba", "test", "admin", "usuario", "spa", "salon", "salón", "estetica", "estética", "optica", "óptica", "sac", "eirl"}


def nombre_para_saludo(cliente):
    """Primer nombre si lo registrado parece un nombre real; si no, "" (se saluda sin nombre).
    Debe tener al menos nombre y apellido, solo letras (sin emojis, números ni símbolos) y ninguna palabra de
    negocio/apodo («Cliente Nuevo», «✨ X Mayor», «Km Lentes», «ERI 🤜🏻», «Dan»)."""
    t = (cliente or "").strip()
    for m in MARCAS_PANEL:
        t = t.replace(m, " ")
    palabras = t.split()
    if len(palabras) < 2:
        return ""
    if not all(re.fullmatch(r"[A-Za-zÁÉÍÓÚÜÑáéíóúüñ'\-]+", p) for p in palabras):
        return ""
    if any(p.lower().strip("'-") in NO_ES_NOMBRE for p in palabras):
        return ""
    primero = palabras[0]
    if len(primero) < 3:
        return ""
    return primero[0].upper() + primero[1:].lower()


def tipo_producto(v):
    """Subtítulo del mensaje al cliente: los lentes van juntos («Lentes de contacto sin/con medida»); lo demás por
    producto («Solución Multimax 60ml»)."""
    if (v.get("categoria") or "").lower().startswith("estilo"):
        med = str(v.get("medida") or "0").replace("+", "").strip()
        sin = med in ("", "0", "0.0", "0.00", "-0.00") or v["sku"].endswith("-0000")
        return "Lentes de contacto sin medida" if sin else "Lentes de contacto con medida"
    t = " ".join(x for x in [v.get("modelo"), v.get("nombre")] if x).strip() or v["descripcion"]
    return re.sub(r"(\d)\s*(ml|mL|ML|gr|g|mg|oz)\b", lambda m: f"{m.group(1)} {m.group(2).lower()}", t)   # 60ml → 60 ml


def clase_general(v):
    """Lentes / Accesorios / Pelucas… para los subtítulos combinados."""
    if (v.get("categoria") or "").lower().startswith("estilo"):
        return "lentes"
    cat = (v.get("categoria") or "").strip().lower()
    return cat if cat.startswith("accesorio") else (cat or "otros productos")


def subtitulo_combinado(tipos, items):
    """Subtítulo de un bloque con varios tipos al mismo precio: «Lentes sin medida y accesorios».
    Si todos son el mismo producto en distintos colores (Lavador de lentes Verde/Rosado), va el producto."""
    del_bloque = [v for v, _ in items if tipo_producto(v) in tipos]
    modelos = {(v.get("modelo") or "").strip() for v in del_bloque}
    if len(modelos) == 1 and all(clase_general(v) != "lentes" for v in del_bloque) and next(iter(modelos)):
        return next(iter(modelos))
    clases = []
    for v, _ in items:
        if tipo_producto(v) in tipos:
            c = clase_general(v)
            if c == "lentes":
                lentes = [t for t in tipos if t.startswith("Lentes")]
                c = "lentes" + (" sin medida" if all("sin medida" in t for t in lentes)
                                else " con medida" if all("con medida" in t for t in lentes) else "")
            if c not in clases:
                clases.append(c)
    clases.sort(key=lambda c: not c.startswith("lentes"))
    texto = clases[0] if len(clases) == 1 else ", ".join(clases[:-1]) + " y " + clases[-1]
    return texto[0].upper() + texto[1:]


def titulo_por_precio(items):
    """{precio base: subtítulo} — un tipo → su nombre; varios con el mismo precio → subtítulo combinado."""
    por_precio = {}
    for v, cant in items:
        d = por_precio.setdefault(precio_base(v), {})
        d[tipo_producto(v)] = d.get(tipo_producto(v), 0) + cant
    return {pb: (next(iter(t)) if len(t) == 1 else subtitulo_combinado(t, items)) for pb, t in por_precio.items()}


def mensaje_cliente(cliente, destino, items, precios_mayor, envio_gratis=True, preguntas=()):
    """Mensaje para reenviar al cliente junto con el PDF (plantilla aprobada por David el 17-dic; formato por tipo de
    producto con subtítulo en negrita el 19-dic, porque con varios tipos el cliente no lo entendía)."""
    nombre = nombre_para_saludo(cliente)
    # por precio base: qué tipos de producto lo comparten. Si son varios, comparten precio por mayor y van en un solo
    # bloque con subtítulo combinado («Lentes sin medida y accesorios»), pedido del usuario 19-dic
    por_precio = {}
    for v, cant in items:
        d = por_precio.setdefault(precio_base(v), {})
        d[tipo_producto(v)] = d.get(tipo_producto(v), 0) + cant
    bloques = {}                     # subtítulo → {precio base: cantidad}
    for pb, tipos in por_precio.items():
        titulo = next(iter(tipos)) if len(tipos) == 1 else subtitulo_combinado(tipos, items)
        b = bloques.setdefault(titulo, {})
        b[pb] = b.get(pb, 0) + sum(tipos.values())
    bloques = dict(sorted(bloques.items(), key=lambda kv: not kv[0].startswith("Lentes")))   # lentes primero
    lineas = [f"{saludo()}{', ' + nombre if nombre else ''} 😊", "",
              "Le enviamos la cotización de su pedido por mayor (PDF adjunto):"]
    total, falta = 0.0, False
    for titulo, precios in bloques.items():
        lineas.append(f"*{titulo}*")
        for pb in sorted(precios, reverse=True):
            cant, pm = precios[pb], precios_mayor.get(pb)
            if pm is None:
                falta = True
                lineas.append(f"* {cant} × (precio por confirmar) (precio regular S/ {pb:.2f})")
                continue
            total += cant * pm
            lineas.append(f"* {cant} × S/ {pm:.2f} c/u (precio regular S/ {pb:.2f})")
    lineas.append(f"* Total: S/ {total:,.2f}" + (" (falta precio por mayor)" if falta else ""))
    if destino:
        lineas.append(f"* Envío a {destino}: " + ("*gratis*, lo asumimos nosotros 🚚" if envio_gratis
                                                    else "el flete se paga al recoger en la agencia"))
    lineas += ["", "Para envíos por agencia trabajamos con *pago adelantado*. Una vez confirmado el pago, despachamos "
               "su pedido *al día siguiente* y le enviamos la guía/clave para que lo recoja.",
               "", f"Puede pagar por *Yape al {YAPE}* o por transferencia (si lo prefiere, le pasamos las cuentas). "
               "Envíenos la captura del pago por aquí 📸",
               "", "Para el envío necesitamos el *nombre completo, DNI y celular* de quien recogerá en la agencia."]
    if preguntas:
        lineas += ["", "Antes de cerrar, una consulta:"] + [f"• {q}" for q in preguntas]
    lineas += ["", "Por favor revise la lista y confírmenos si está conforme. ¡Quedamos atentos! 🙌"]
    return "\n".join(lineas)


def enviar_archivo_grupo(datos, nombre, mimetype, caption):
    from waha_motor import url_waha, headers_waha
    r = requests.post(f"{url_waha('enviar_imagen')}/api/sendFile", headers=headers_waha(), timeout=60, json={
        "session": LINEA, "chatId": GRUPO, "caption": caption,
        "file": {"mimetype": mimetype, "filename": nombre, "data": base64.b64encode(datos).decode()}})
    if r.status_code not in (200, 201):
        sys.exit(f"No se pudo enviar {nombre} al grupo: {r.status_code} {r.text[:200]}")


# ==========================================
# Cotizaciones guardadas y envío al cliente
# ==========================================
def asegurar_tabla():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS cotizaciones_mayor (
            id SERIAL PRIMARY KEY, cliente TEXT, telefono TEXT, nombre_pdf TEXT, pdf BYTEA, mensaje TEXT,
            total NUMERIC, pares INTEGER, falta_precio BOOLEAN DEFAULT FALSE, creado TIMESTAMP DEFAULT NOW(),
            enviado_cliente TIMESTAMP, autorizado TEXT, linea TEXT)"""))
        c.execute(text("ALTER TABLE cotizaciones_mayor ADD COLUMN IF NOT EXISTS items JSONB"))
        c.execute(text("ALTER TABLE cotizaciones_mayor ADD COLUMN IF NOT EXISTS destino TEXT"))
        c.execute(text("ALTER TABLE cotizaciones_mayor ADD COLUMN IF NOT EXISTS id_preventa INTEGER"))


def items_para_guardar(items, precios_mayor):
    """Lo que necesita la preventa: sku, cantidad, precio por mayor, descripción y línea."""
    return [{"sku": v["sku"], "cantidad": int(cant), "precio": precios_mayor.get(precio_base(v)),
             "descripcion": v["descripcion"], "macro_categoria": "Lentes"} for v, cant in items]


def guardar_cotizacion(cliente, telefono, nombre_pdf, pdf, mensaje, total, pares, falta_precio, items=None, destino=None):
    asegurar_tabla()
    with engine.begin() as c:
        return c.execute(text("""INSERT INTO cotizaciones_mayor (cliente, telefono, nombre_pdf, pdf, mensaje, total, pares, falta_precio,
                                                                 items, destino)
                                 VALUES (:c, :t, :n, :p, :m, :tot, :pa, :f, CAST(:it AS jsonb), :d) RETURNING id"""),
                         {"c": cliente, "t": _tel(telefono) if telefono else None, "n": nombre_pdf, "p": pdf, "m": mensaje,
                          "tot": total, "pa": pares, "f": falta_precio, "it": json.dumps(items) if items else None,
                          "d": destino}).scalar()


def preventa_de_cotizacion(id_cot, id_cliente):
    """Crea la preventa de la cotización, o corrige la preventa abierta que salió de una cotización anterior del mismo
    cliente (pedido del usuario 19-dic). Así el Yape del cliente la convierte sola en venta. Devuelve texto del resultado."""
    import random
    import preventas
    preventas.asegurar_tablas()
    with engine.begin() as c:
        c.execute(text("ALTER TABLE preventas ADD COLUMN IF NOT EXISTS id_cotizacion INTEGER"))
        q = c.execute(text("SELECT * FROM cotizaciones_mayor WHERE id = :i"), {"i": id_cot}).mappings().fetchone()
    if not id_cliente:
        return "⚠️ No creé la preventa: ese teléfono no está registrado como cliente en el panel."
    if not q["items"]:
        return "⚠️ No creé la preventa: la cotización no tiene la lista guardada (es anterior a este cambio)."
    items = [dict(it, es_inventario=True) for it in q["items"]]
    if any(it.get("precio") is None for it in items):
        return "⚠️ No creé la preventa: falta el precio por mayor de algún producto."
    total = round(sum(it["cantidad"] * float(it["precio"]) for it in items), 2)
    destino = q["destino"] or ""
    nota = f"Cotización por mayor #{id_cot}"
    with engine.begin() as c:
        abierta = c.execute(text("""SELECT id_preventa FROM preventas WHERE id_cliente = :c AND estado = 'abierta'
                                    AND id_cotizacion IS NOT NULL ORDER BY id_preventa DESC LIMIT 1"""),
                            {"c": id_cliente}).scalar()
        otras = c.execute(text("""SELECT id_preventa FROM preventas WHERE id_cliente = :c AND estado = 'abierta'
                                  AND id_cotizacion IS NULL"""), {"c": id_cliente}).scalars().all()
        if abierta:
            c.execute(text("DELETE FROM preventa_detalle WHERE id_preventa = :p"), {"p": abierta})
            for it in items:
                c.execute(text("""INSERT INTO preventa_detalle (id_preventa, sku, descripcion, cantidad, precio, subtotal,
                                  es_inventario, macro_categoria) VALUES (:p, :s, :d, :c, :pu, :st, TRUE, :mac)"""),
                          {"p": abierta, "s": it["sku"], "d": it["descripcion"], "c": it["cantidad"], "pu": float(it["precio"]),
                           "st": it["cantidad"] * float(it["precio"]), "mac": it["macro_categoria"]})
            # se vuelve a comparar con los Yapes de las últimas horas (yape_revision.yapes_antes_de_preventas)
            c.execute(text("""UPDATE preventas SET total = :t, pago_esperado = :t, nota = :n, texto_direccion = :d,
                              id_cotizacion = :q, yapes_previos_revisados = NULL WHERE id_preventa = :p"""),
                      {"t": total, "n": nota, "d": destino, "q": id_cot, "p": abierta})
            idp, accion = abierta, "corregí"
    if not abierta:
        idp = preventas.crear(id_cliente, items, tipo_envio="Agencia" if destino else "Otros",
                              tipo_envio_db="AGENCIA" if destino else "OTROS", costo_envio=0, total=total, pago_esperado=total,
                              nota=nota, texto_direccion=destino, clave=str(random.randint(1000, 9999)) if destino else None)
        with engine.begin() as c:
            c.execute(text("UPDATE preventas SET id_cotizacion = :q WHERE id_preventa = :p"), {"q": id_cot, "p": idp})
        accion = "creé"
    with engine.begin() as c:
        c.execute(text("UPDATE cotizaciones_mayor SET id_preventa = :p WHERE id = :i"), {"p": idp, "i": id_cot})
    txt = (f"🧾 {accion.capitalize()} la *preventa #{idp}* (S/ {total:,.2f}, {sum(i['cantidad'] for i in items)} unidades). "
           "Cuando llegue su Yape por ese monto, se convierte sola en venta y aviso aquí qué falta pedir al proveedor.")
    if otras:
        txt += (f"\n⚠️ El cliente tiene otra preventa abierta que no es de cotización (#{', #'.join(map(str, otras))}): "
                "revísala en Ventas → 📝 Preventas para que no se dupliquen.")
    return txt


def aviso_pago(id_preventa, res):
    """Tras convertir en venta una preventa de cotización: aviso al grupo «Pedidos» con lo que falta pedir al proveedor
    en el formato «* Xu Nombre proveedor» (lo llama preventas.convertir)."""
    import grupos_wsp
    lineas_pedir, lineas_nadie = [], []
    with engine.connect() as c:
        cot = c.execute(text("SELECT id, cliente FROM cotizaciones_mayor WHERE id_preventa = :p ORDER BY id DESC LIMIT 1"),
                        {"p": id_preventa}).fetchone()
        for f in res.get("faltantes") or []:
            v = info_sku(c, f["sku"])
            nombre = v["nombre_compra"] if v else f"{f['descripcion']} - {f['sku']}"
            if v and v["prov_disponible"]:
                lineas_pedir.append(f"* {f['cantidad']}u {nombre}")
            else:
                lineas_nadie.append(f"* *❌ {f['cantidad']}u {nombre}*")
    cliente = res.get("cliente") or (cot[1] if cot else "")
    msg = [f"💰 *Pagó {cliente}* → *venta {res['id_venta']}* (preventa #{id_preventa}"
           + (f", cotización #{cot[0]}" if cot else "") + ")"
           + (f" · saldo pendiente S/ {res['pendiente']:,.2f}" if res.get("pendiente") else " · pagada completa"), ""]
    if lineas_pedir:
        msg += ["*Pedir al proveedor:*"] + lineas_pedir
    if lineas_nadie:
        msg += ["", "*No lo tenemos ni el proveedor:*"] + lineas_nadie
    if not lineas_pedir and not lineas_nadie:
        msg.append("Todo sale de nuestro stock ✅")
    import preventas
    grupos_wsp.enviar_texto_grupo(preventas.GRUPO_PEDIDOS, "\n".join(msg), LINEA)     # grupo «Pedidos» (usuario, 19-dic)


def cmd_cotizaciones(a):
    asegurar_tabla()
    with engine.connect() as c:
        filas = c.execute(text("""SELECT id, cliente, telefono, pares, total, falta_precio, creado, enviado_cliente
                                  FROM cotizaciones_mayor WHERE (:t = '' OR telefono = :t) ORDER BY id DESC LIMIT 15"""),
                          {"t": _tel(a.telefono) if a.telefono else ""}).mappings().fetchall()
    if not filas:
        print("No hay cotizaciones guardadas.")
    for f in filas:
        est = f"ENVIADA al cliente {f['enviado_cliente']:%d/%m %H:%M}" if f["enviado_cliente"] else "no enviada al cliente"
        print(f"#{f['id']} · {f['creado']:%d/%m %H:%M} · {f['cliente']} · tel {f['telefono'] or '—'} · {f['pares']} pares · "
              f"S/{float(f['total'] or 0):.2f}{' (FALTA precio)' if f['falta_precio'] else ''} · {est}")


def cmd_falta_pedir(a):
    """Recalcula con el stock de ahora. Si la cotización tiene preventa, manda el detalle de la preventa (pudo editarse)."""
    with engine.connect() as c:
        q = c.execute(text("SELECT cliente, items, id_preventa FROM cotizaciones_mayor WHERE id = :i"), {"i": a.id}).fetchone()
        if not q:
            sys.exit(f"No existe la cotización #{a.id}.")
        items = json.loads(q.items) if isinstance(q.items, str) else q.items
        if q.id_preventa:
            p = c.execute(text("SELECT estado, id_venta FROM preventas WHERE id_preventa = :p"), {"p": q.id_preventa}).fetchone()
            if p and p.estado == "convertida":
                sys.exit(f"La cotización #{a.id} ya es la venta {p.id_venta}: su stock ya se descontó. Lo que falta pedir "
                         "está en el panel, en Inventario (faltantes de preventas).")
            det = c.execute(text("SELECT sku, cantidad FROM preventa_detalle WHERE id_preventa = :p AND es_inventario ORDER BY id"),
                            {"p": q.id_preventa}).mappings().fetchall()
            items = [dict(d) for d in det] or items
        if not items:
            sys.exit(f"La cotización #{a.id} no tiene la lista guardada (es antigua).")
        cant = {}
        for it in items:
            cant[it["sku"]] = cant.get(it["sku"], 0) + int(it["cantidad"])
        pedir, nadie, parcial, completos, total = [], [], [], 0, 0
        del_prov = {}
        for sku, n in cant.items():
            v = info_sku(c, sku)
            if not v:
                nadie.append(f"* *❌ {n}u {sku} (ya no existe en el panel)*")
                continue
            _, propio, falta = disponibilidad(v, n)
            if not falta:
                completos += 1
                continue
            if v["prov_disponible"]:
                pedir.append(f"* {falta}u {v['nombre_compra']}")
                total += falta
                del_prov[v["sku"]] = falta
            else:
                nadie.append(f"* *❌ {falta}u {v['nombre_compra']}*")
            if propio:
                parcial.append(f"• {v['sku']} {v['descripcion']}: pidió {n}, tenemos {propio} → falta {falta}")
        import pedido_proveedor
        consultar = pedido_proveedor.texto_consultar(pedido_proveedor.por_consultar(c, del_prov))
    msg = [f"*Cotización #{a.id} · {q.cliente}*", "", f"*Pedir al proveedor ({total} unidades):*"] + (pedir or ["ninguno"])
    if consultar:
        msg += ["", consultar]
    if parcial:
        msg += ["", "*Tenemos, pero no alcanza* (ya descontado arriba):"] + parcial
    if nadie:
        msg += ["", "*No lo tenemos ni el proveedor:*"] + nadie
    msg += ["", f"Completos con nuestro stock: {completos} de {len(cant)} productos."]
    print("\n".join(msg))


def cmd_enviar_cliente(a):
    """Manda al WhatsApp del cliente el PDF y el mensaje de la cotización. Solo con autorización explícita de David."""
    import time
    import guias_shalom
    from waha_motor import url_waha, headers_waha
    asegurar_tabla()
    if os.getenv("COTIZACION_PRUEBA"):
        print(f"[prueba] se enviaría la cotización #{a.id} al cliente (autorizado: «{a.autorizado}»).")
        return
    autorizado = (a.autorizado or "").strip()
    if len(autorizado) < 4:
        sys.exit("Falta --autorizado con el texto exacto del mensaje del grupo que autoriza el envío.")
    with engine.connect() as c:
        q = c.execute(text("SELECT * FROM cotizaciones_mayor WHERE id = :i"), {"i": a.id}).mappings().fetchone()
        if not q:
            sys.exit(f"No existe la cotización #{a.id}. Usa «cotizaciones».")
        if not q["telefono"]:
            sys.exit(f"La cotización #{a.id} no tiene teléfono del cliente.")
        if q["falta_precio"]:
            sys.exit(f"La cotización #{a.id} no tiene precio por mayor: arma una nueva con --precio-mayor.")
        if q["enviado_cliente"] and not a.reenviar:
            sys.exit(f"La cotización #{a.id} ya se envió al cliente el {q['enviado_cliente']:%d/%m %H:%M}. "
                     "Solo con --reenviar si David pide mandarla otra vez.")
        idc = c.execute(text("""SELECT id_cliente FROM telefonoscliente WHERE telefono = :t AND activo
                                ORDER BY es_principal DESC LIMIT 1"""), {"t": q["telefono"]}).scalar() or \
            c.execute(text("SELECT id_cliente FROM clientes WHERE telefono = :t LIMIT 1"), {"t": q["telefono"]}).scalar()
        destino, linea = guias_shalom.destino_cliente(c, idc) if idc else (q["telefono"], "principal")
        destino = destino or q["telefono"]
    mensaje = re.sub(r"^(Buenos días|Buenas tardes|Buenas noches)", saludo(), q["mensaje"])   # saludo según la hora de envío
    from utils import chat_id_waha
    chat = chat_id_waha(destino)
    if not chat:
        sys.exit(f"No se pudo armar el chat de WhatsApp para {destino}.")
    r = requests.post(f"{url_waha('enviar_imagen')}/api/sendFile", headers=headers_waha(), timeout=60, json={
        "session": linea, "chatId": chat, "caption": "",
        "file": {"mimetype": "application/pdf", "filename": q["nombre_pdf"],
                 "data": base64.b64encode(bytes(q["pdf"])).decode()}})
    if r.status_code not in (200, 201):
        sys.exit(f"No se pudo enviar el PDF al cliente: {r.status_code} {r.text[:200]}")
    time.sleep(2)
    r = requests.post(f"{url_waha('enviar_texto')}/api/sendText", headers=headers_waha(), timeout=20,
                      json={"session": linea, "chatId": chat, "text": mensaje})
    if r.status_code not in (200, 201):
        sys.exit(f"El PDF salió pero el mensaje NO: {r.status_code} {r.text[:200]}. Hay que mandarlo a mano.")
    with engine.begin() as c:
        c.execute(text("UPDATE cotizaciones_mayor SET enviado_cliente = NOW(), autorizado = :a, linea = :l WHERE id = :i"),
                  {"a": autorizado[:500], "l": linea, "i": a.id})
        for contenido, archivo in ((f"📄 {q['nombre_pdf']}", bytes(q["pdf"])), (mensaje, None)):
            try:
                with c.begin_nested():
                    c.execute(text("""INSERT INTO mensajes (id_cliente, telefono, tipo, contenido, fecha, leido, session_name,
                                                            origen_bot, archivo_data)
                                      VALUES (:idc, :t, 'SALIENTE_BOT', :c, NOW(), TRUE, :s, 'COTIZA', :d)"""),
                              {"idc": idc, "t": destino, "c": contenido, "s": linea, "d": archivo})
            except Exception as e:
                print(f"(no se pudo anotar en el chat del panel: {e})")
    print(f"Cotización #{a.id} enviada a {q['cliente']} ({destino}) desde la línea {linea}: PDF + mensaje.")
    try:
        print(preventa_de_cotizacion(a.id, idc))
    except Exception as e:
        print(f"⚠️ La cotización salió, pero no pude crear/corregir la preventa: {e}")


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
    precios_mayor = {}
    for pm in a.precio_mayor or []:
        base, _, valor = pm.partition("=")
        try:
            precios_mayor[float(base)] = float(valor)
        except ValueError:
            errores.append(f"precio por mayor inválido «{pm}» (usa BASE=PRECIO, p. ej. 55=33)")
    if errores:
        sys.exit("No se armó el Excel: " + "; ".join(errores))
    if not items:
        sys.exit("No hay ítems (--item SKU:CANT).")
    datos, resumen, pares, total, grupos, faltan = armar_excel(a.cliente, a.telefono, a.destino, items, confirmar,
                                                               a.obs or [], precios_mayor)
    nombre = re.sub(r"[^\w\-]+", "_", f"Cotizacion_{a.cliente}_{dt.date.today():%Y-%m-%d}").strip("_") + ".xlsx"
    os.makedirs(CARPETA_FOTOS, exist_ok=True)
    ruta = os.path.join(CARPETA_FOTOS, nombre)
    with open(ruta, "wb") as f:
        f.write(datos)
    print(f"Excel: {ruta} · {pares} pares · propio {resumen['propio']} · proveedor {resumen['proveedor']} · "
          f"agotado {resumen['agotado']}")
    for pb in sorted(grupos, reverse=True):
        pm = precios_mayor.get(pb)
        print(f"  precio base S/{pb:.2f}: {grupos[pb]} pares × " + (f"S/{pm:.2f} = S/{grupos[pb] * pm:.2f}" if pm is not None
                                                                     else "FALTA precio por mayor"))
    print(f"  TOTAL por mayor: S/{total:.2f}" + (" (incompleto: faltan precios)" if faltan else ""))
    pedir, nadie = [], []
    for v, cant in items:
        como, propio, falta = disponibilidad(v, cant)
        print(f"  {v['sku']} x{cant}: {como}")
        if falta:
            (pedir if v["prov_disponible"] else nadie).append((v, falta))
    print("PEDIR AL PROVEEDOR (copiar tal cual al mensaje):")
    print("\n".join(f"* {n}u {v['nombre_compra']}" for v, n in pedir) or "ninguno")
    print("NO LO TENEMOS NI EL PROVEEDOR (resaltar):")
    print("\n".join(f"* *❌ {n}u {v['nombre_compra']}*" for v, n in nadie) or "ninguno")
    import pedido_proveedor
    with engine.connect() as c:
        consultar = pedido_proveedor.texto_consultar(pedido_proveedor.por_consultar(c, {v["sku"]: n for v, n in pedir}))
    print("CONSULTAR CANTIDAD AL PROVEEDOR (copiar tal cual al mensaje):\n" + (consultar or "ninguno"))
    pdf = armar_pdf(a.cliente, a.telefono, a.destino, items, grupos, precios_mayor)
    nombre_pdf = nombre[:-5] + ".pdf"
    with open(os.path.join(CARPETA_FOTOS, nombre_pdf), "wb") as f:
        f.write(pdf)
    print(f"PDF: {os.path.join(CARPETA_FOTOS, nombre_pdf)}")
    if a.no_enviar or os.getenv("COTIZACION_PRUEBA"):
        print("MENSAJE PARA EL CLIENTE:\n" + mensaje_cliente(a.cliente, a.destino, items, precios_mayor,
                                                             not a.envio_cliente, a.pregunta or []))
        return
    msg = mensaje_cliente(a.cliente, a.destino, items, precios_mayor, not a.envio_cliente, a.pregunta or [])
    nro = guardar_cotizacion(a.cliente, a.telefono, nombre_pdf, pdf, msg, total, pares, bool(faltan),
                             items_para_guardar(items, precios_mayor), a.destino)
    print(f"COTIZACIÓN #{nro}")
    enviar_archivo_grupo(datos, nombre, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                         f"📋 Lista de {a.cliente} · cotización #{nro}")
    enviar_archivo_grupo(pdf, nombre_pdf, "application/pdf", f"📄 Para el cliente ({a.cliente}) · cotización #{nro}")
    print("MENSAJE PARA EL CLIENTE (enviado aparte al grupo para reenviarlo):\n" + msg)
    import grupos_wsp
    grupos_wsp.enviar_texto_grupo(GRUPO, msg, LINEA)
    print("Excel, PDF y mensaje para el cliente enviados al grupo.")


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
    p = sub.add_parser("cotizaciones", help="cotizaciones guardadas (número, cliente, total, si ya se envió al cliente)")
    p.add_argument("--telefono")
    p.set_defaults(f=cmd_cotizaciones)
    p = sub.add_parser("falta-pedir", help="qué falta pedir al proveedor para una cotización, con el stock de ahora")
    p.add_argument("id", type=int)
    p.set_defaults(f=cmd_falta_pedir)
    p = sub.add_parser("enviar-cliente", help="manda PDF + mensaje al WhatsApp del cliente (solo si David lo autoriza en el grupo)")
    p.add_argument("id", type=int, help="número de cotización (#)")
    p.add_argument("--autorizado", required=True, help="texto exacto del mensaje de David que autoriza el envío")
    p.add_argument("--reenviar", action="store_true", help="volver a mandar una ya enviada (solo si David lo pide)")
    p.set_defaults(f=cmd_enviar_cliente)
    p = sub.add_parser("enviar-excel", help="arma el Excel del pedido y lo manda al grupo")
    p.add_argument("--cliente", required=True)
    p.add_argument("--telefono")
    p.add_argument("--destino")
    p.add_argument("--item", action="append", help="SKU:CANT (repetible)")
    p.add_argument("--confirmar", action="append", help="SKU:MOTIVO de lo que hay que confirmar con el cliente")
    p.add_argument("--obs", action="append", help="observación general (repetible)")
    p.add_argument("--pregunta", action="append",
                   help="pregunta para el CLIENTE en su mensaje (p. ej. «California Brown y Green los envió dos veces: ¿1 o 2 pares?»)")
    p.add_argument("--envio-cliente", action="store_true", help="el flete lo paga el cliente (por defecto el envío es gratis)")
    p.add_argument("--precio-mayor", action="append",
                   help="PRECIO_BASE=PRECIO_MAYOR por grupo de precio regular, p. ej. 55=33 (repetible). Sin él, la celda queda en amarillo")
    p.add_argument("--no-enviar", action="store_true", help="solo arma el archivo")
    p.set_defaults(f=cmd_enviar_excel)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
