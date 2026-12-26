#!/home/panel-control/panel-control/.venv/bin/python
"""
pedido_cli.py — Consultas para que Claude arme el pedido de un cliente a partir de su chat (pedido_auto.py).
Solo LEE: no crea ventas ni escribe a nadie.

    ./pedido_cli.py chat ID_CLIENTE [--dias N] [--hasta F] [--img DIR]   # con --img guarda las imágenes en DIR para verlas con Read    # conversación (KM y LENTES), con respuestas citadas y capturas leídas
    ./pedido_cli.py cliente ID_CLIENTE [--hasta F]            # datos, direcciones registradas, ventas recientes y preventas abiertas
    ./pedido_cli.py buscar TEXTO                   # productos: SKU, modelo, color, medida, precio, stock, promo
    ./pedido_cli.py promo                          # promoción vigente (packs de lentes)
    ./pedido_cli.py respuestas                     # respuestas clásicas aprobadas de la tienda (envíos, pago, etc.)
    ./pedido_cli.py precio SKU:CANT [SKU:CANT ...] # total con la promoción (packs) para esos productos
    ./pedido_cli.py agencias TEXTO                 # agencias Shalom de destino (ciudad, distrito o dirección)
"""
import argparse
import datetime as dt
import os
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())

from sqlalchemy import text

from database import engine

PEND = ("COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' "
        "THEN TRIM(v.pendiente_pago::text)::numeric END, 0)")


def chat(a):
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT m.id_mensaje, m.fecha, m.tipo, m.session_name, m.contenido, m.reply_content, m.origen_bot,
                   (m.archivo_data IS NOT NULL) AS archivo, k.estado AS cap_estado, k.lectura,
                   CASE WHEN CAST(:img AS text) IS NOT NULL THEN m.archivo_data END AS datos
            FROM mensajes m LEFT JOIN yape_capturas k USING (id_mensaje)
            WHERE m.id_cliente = :c AND m.fecha BETWEEN CAST(:h AS timestamp) - make_interval(days => :d) AND CAST(:h AS timestamp)
            ORDER BY m.fecha"""), {"c": a.id_cliente, "d": a.dias, "h": a.hasta or dt.datetime.now(),
                                                       "img": a.img}).mappings().fetchall()
    if not filas:
        print("Sin mensajes en ese rango.")
    for m in filas:
        quien = "CLIENTE" if m["tipo"] == "ENTRANTE" else ("TIENDA(bot)" if m["origen_bot"] else "TIENDA")
        t = (m["contenido"] or "").strip()
        if m["archivo"]:
            if m["cap_estado"] and m["lectura"] and m["lectura"].get("es_pago"):
                l = m["lectura"]
                t = f"[IMAGEN: comprobante {l.get('app')} S/{l.get('monto')} a {l.get('destinatario')}] " + t.replace("📷 Archivo Multimedia", "")
            elif m["cap_estado"] == "no_pago":
                t = "[IMAGEN: no es un pago] " + t.replace("📷 Archivo Multimedia", "")
            else:
                t = "[IMAGEN] " + t.replace("📷 Archivo Multimedia", "")
            if a.img and m["datos"] is not None:
                b = bytes(m["datos"])
                if b[:3] == b"\xff\xd8\xff" or b[:4] == b"\x89PNG" or b[8:12] == b"WEBP":
                    ruta = os.path.join(a.img, f"{m['id_mensaje']}.jpg")
                    with open(ruta, "wb") as f:
                        f.write(b)
                    t += f" (ver: {ruta})"
        cita = f" (respondiendo a: «{(m['reply_content'] or '')[:80]}»)" if m["reply_content"] else ""
        linea = "KM" if m["session_name"] == "principal" else "LENTES"
        print(f"{m['fecha']:%d-%m %H:%M} {linea} {quien}{cita}: {t[:600]}")


def cliente(a):
    with engine.connect() as c:
        cl = c.execute(text("SELECT * FROM clientes WHERE id_cliente=:c"), {"c": a.id_cliente}).mappings().fetchone()
        if not cl:
            sys.exit("No existe ese cliente.")
        print(f"Cliente {cl['id_cliente']}: {cl['nombre_corto']} ({cl['nombre'] or ''} {cl['apellido'] or ''}) · DNI {cl['dni'] or '-'} · estado {cl['estado']}")
        print("Direcciones registradas:")
        dirs = c.execute(text("SELECT * FROM direcciones WHERE id_cliente=:c AND activo ORDER BY es_principal DESC, id_direccion DESC"),
                         {"c": a.id_cliente}).mappings().fetchall()
        if not dirs:
            print("  (ninguna)")
        for d in dirs:
            if d["tipo_envio"] == "AGENCIA":
                det = f"{d['agencia_nombre']} {d['sede_entrega']} · shalom_destino={d['shalom_destino']} · DNI {d['dni_receptor']}"
            elif d["tipo_envio"] == "MOTO":
                det = f"{d['direccion_texto']} - {d['distrito']} (ref: {d['referencia'] or '-'})"
            else:
                det = d["observacion"] or ""
            print(f"  id_direccion {d['id_direccion']} {'⭐principal ' if d['es_principal'] else ''}[{d['tipo_envio']}] recibe {d['nombre_receptor']} "
                  f"tel {d['telefono_receptor']} · {det}")
        print("Ventas de los últimos 60 días:")
        for v in c.execute(text(f"""SELECT v.id_venta, v.fecha_venta, v.total_venta, {PEND} AS pend, v.tipo_envio, v.nota,
                STRING_AGG(d.cantidad || '×' || COALESCE(d.sku, '-') || ' ' || d.descripcion || ' @S/' || d.precio_unitario, '; ') AS det
                FROM ventas v LEFT JOIN detalleventa d USING (id_venta)
                WHERE v.id_cliente=:c AND NOT v.anulado AND v.fecha_venta BETWEEN CAST(:h AS timestamp) - INTERVAL '60 days' AND CAST(:h AS timestamp)
                GROUP BY v.id_venta ORDER BY v.fecha_venta"""), {"c": a.id_cliente, "h": a.hasta or dt.datetime.now()}).mappings():
            print(f"  venta {v['id_venta']} · {v['fecha_venta']:%d-%m %H:%M} · total S/{v['total_venta']} · saldo S/{v['pend']} · {v['tipo_envio']} · {v['det']}")
        for p in c.execute(text("""SELECT p.*, STRING_AGG(d.cantidad || '×' || COALESCE(d.sku, '-') || ' @S/' || d.precio, '; ') AS det
                FROM preventas p LEFT JOIN preventa_detalle d USING (id_preventa) WHERE p.id_cliente=:c AND p.estado='abierta'
                GROUP BY p.id_preventa"""), {"c": a.id_cliente}).mappings():
            print(f"  PREVENTA abierta #{p['id_preventa']} · total S/{p['total']} · {p['det']}")


def buscar(a):
    import promos
    pr = promos.leer_promo()
    pal = [w for w in a.texto.split() if w]
    cond = " AND ".join(f"(v.sku ILIKE :w{i} OR p.modelo ILIKE :w{i} OR p.nombre ILIKE :w{i} OR p.marca ILIKE :w{i} "
                        f"OR p.color_principal ILIKE :w{i} OR p.categoria ILIKE :w{i})" for i in range(len(pal))) or "TRUE"
    with engine.connect() as c:
        filas = c.execute(text(f"""SELECT v.sku, p.modelo, p.nombre AS color, p.marca, p.categoria, p.macro_categoria, v.medida,
                COALESCE(pv.precio_promo, v.precio) AS precio, v.stock_interno, COALESCE(v.stock_externo, 0) AS proveedor
            FROM variantes v JOIN productos p USING (id_producto) LEFT JOIN promo_vencimiento pv ON pv.sku = v.sku
            WHERE {cond} ORDER BY (v.stock_interno > 0) DESC, (COALESCE(v.stock_externo, 0) > 0) DESC, v.sku LIMIT 40"""),
            {f"w{i}": f"%{w}%" for i, w in enumerate(pal)}).mappings().fetchall()
    if not filas:
        print("Nada coincide. Prueba con otra palabra (modelo, color, SKU).")
    for f in filas:
        promo = " · entra en la promo" if promos.vigente(pr) and promos.aplica_a_producto(dict(f), pr) else ""
        print(f"  {f['sku']} · {f['modelo']} {f['color']} · {f['marca']} · {f['categoria']} · medida {f['medida']} · S/{f['precio']}"
              f" · tienda {f['stock_interno']} · proveedor {'sí' if f['proveedor'] else 'no'}{promo}")


def promo(_a):
    import promos
    d = promos.leer_promo()
    print(("VIGENTE: " if promos.vigente(d) else "NO vigente: ") + promos.frase(d))


def respuestas(_a):
    import respuestas as rp
    v = rp.valores()
    for f in rp.listar(solo_chat=True):
        print(f"## {f['categoria']} · {f['titulo']}\n{rp.rellenar(f['texto'], v)}\n")


def precio(a):
    import pedido_auto
    items = []
    for x in a.items:
        sku, _, n = x.partition(":")
        items.append({"sku": sku, "cantidad": int(n or 1)})
    r = pedido_auto.precio_pedido(items)
    for it in r["items"]:
        print(f"  {it['cantidad']}×{it['sku']} {it['descripcion']} · S/{it['precio']:.2f} c/u" + (" (promo)" if it["promo"] else ""))
    print(f"TOTAL S/{r['total']:.2f}" + (f" ({r['detalle_promo']})" if r["detalle_promo"] else ""))


def agencias(a):
    pal = [w for w in a.texto.split() if len(w) > 2]
    cond = " AND ".join(f"(lugar ILIKE :w{i} OR distrito ILIKE :w{i} OR provincia ILIKE :w{i} OR departamento ILIKE :w{i} "
                        f"OR direccion ILIKE :w{i} OR nombre ILIKE :w{i})" for i in range(len(pal))) or "FALSE"
    with engine.connect() as c:
        filas = c.execute(text(f"""SELECT nombre, departamento, provincia, distrito, lugar, direccion FROM shalom_agencias
            WHERE activo AND es_destino AND {cond} ORDER BY departamento, provincia, distrito LIMIT 25"""),
            {f"w{i}": f"%{w}%" for i, w in enumerate(pal)}).mappings().fetchall()
    if not filas:
        print("Ninguna agencia coincide.")
    for f in filas:
        print(f"  «{f['nombre']}» · {f['lugar']} · {f['distrito']}, {f['provincia']}, {f['departamento']} · {f['direccion']}")


def main():
    ap = argparse.ArgumentParser(description="Consultas para armar pedidos")
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("chat"); p.add_argument("id_cliente", type=int); p.add_argument("--dias", type=int, default=7)
    p.add_argument("--hasta", help="AAAA-MM-DDTHH:MM (por defecto ahora)")
    p.add_argument("--img", help="carpeta donde guardar las imágenes"); p.set_defaults(f=chat)
    p = sp.add_parser("cliente"); p.add_argument("id_cliente", type=int); p.add_argument("--hasta"); p.set_defaults(f=cliente)
    p = sp.add_parser("buscar"); p.add_argument("texto"); p.set_defaults(f=buscar)
    sp.add_parser("promo").set_defaults(f=promo)
    sp.add_parser("respuestas").set_defaults(f=respuestas)
    p = sp.add_parser("precio"); p.add_argument("items", nargs="+"); p.set_defaults(f=precio)
    p = sp.add_parser("agencias"); p.add_argument("texto"); p.set_defaults(f=agencias)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
