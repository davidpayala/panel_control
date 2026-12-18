"""
🛒 Ventas de Mercado Libre → panel + grupo WhatsApp «Pedidos» (cron cada 5 minutos).

Por cada orden pagada nueva de Mercado Libre:
  1. La registra en el panel: cliente (por usuario de ML), venta «Mercado Libre», detalle y descuento de stock
     (solo del almacén; el stock de ML no incluye al proveedor).
  2. Avisa en el grupo «Pedidos» con el producto, el estante y el comprador.
  3. Variante «Aleatorio» (SKU base sin color, p.ej. FL002): no descuenta nada y pide en el grupo que elijas
     el color respondiendo  ML <n> <SKU>  (p.ej. «ML 3 FL002A»). Al leer esa respuesta descuenta ese SKU.
  4. Orden cancelada después de registrada: avisa para anular la venta en el panel.
Al final pasa el stock del panel a Mercado Libre (meli_sync).

Uso: python meli_pedidos.py             (lo corre el cron)
     python meli_pedidos.py --sin-wsp   (no manda WhatsApp, solo imprime)
     python meli_pedidos.py --iniciar   (marca las órdenes que ya existen como vistas, sin registrarlas)
"""
import os
import re
import sys
from datetime import datetime

RAIZ = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [RAIZ, os.path.join(RAIZ, "recurrente")]

import pytz
from dotenv import load_dotenv
from sqlalchemy import text

load_dotenv(os.path.join(RAIZ, ".env"))

from database import engine  # noqa: E402
import meli  # noqa: E402

TZ = pytz.timezone("America/Lima")
GRUPO = "120363434927950608@g.us"      # grupo WhatsApp «Pedidos»
SESION = "principal"
RESPALDO_TEL = "51986203398"
SIN_WSP = "--sin-wsp" in sys.argv
RE_ELECCION = re.compile(r"^\s*ML\s*#?(\d+)\s+([A-Z]{2}\d{3}[A-Z]{1,2})\s*$", re.I)


def log(msg):
    print(f"[{datetime.now(TZ):%Y-%m-%d %H:%M}] {msg}", flush=True)


def avisar(texto):
    if SIN_WSP:
        log("(sin WhatsApp) aviso:\n" + texto)
        return True
    import grupos_wsp
    return grupos_wsp.enviar_a_grupo(GRUPO, texto, SESION, RESPALDO_TEL)


def soles(n):
    return f"S/ {float(n):,.2f}"


def crear_tablas():
    with engine.begin() as c:
        c.execute(text("""
            CREATE TABLE IF NOT EXISTS pedidos_ml (
                id SERIAL PRIMARY KEY,
                id_orden BIGINT UNIQUE NOT NULL,
                pack_id BIGINT,
                id_venta INTEGER,
                id_cliente INTEGER,
                comprador TEXT,
                total NUMERIC(10,2),
                estado TEXT,
                pendiente_color TEXT,         -- «item:variation:cantidad» de las líneas «Aleatorio» por elegir
                fecha_orden TIMESTAMP,
                registrado TIMESTAMP DEFAULT NOW(),
                solo_visto BOOLEAN DEFAULT FALSE,
                aviso_cancelada BOOLEAN DEFAULT FALSE
            )"""))
        c.execute(text("CREATE TABLE IF NOT EXISTS meli_ajustes (clave TEXT PRIMARY KEY, valor TEXT)"))


def _ajuste(clave, defecto=None):
    with engine.connect() as c:
        v = c.execute(text("SELECT valor FROM meli_ajustes WHERE clave = :k"), {"k": clave}).scalar()
    return v if v is not None else defecto


def _guardar_ajuste(clave, valor):
    with engine.begin() as c:
        c.execute(text("INSERT INTO meli_ajustes (clave, valor) VALUES (:k, :v) "
                       "ON CONFLICT (clave) DO UPDATE SET valor = :v"), {"k": clave, "v": str(valor)})


def ordenes_recientes():
    r = meli.get("/orders/search", seller=meli_sync.USER_ID, sort="date_desc", limit=50)
    return r["results"]


def cliente_ml(conn, comprador):
    """Un cliente del panel por usuario de Mercado Libre (ML no da el teléfono del comprador)."""
    codigo = f"ML:{comprador['id']}"
    idc = conn.execute(text("SELECT id_cliente FROM Clientes WHERE codigo_contacto = :c LIMIT 1"), {"c": codigo}).scalar()
    etapa = conn.execute(text("SELECT id_etapa FROM EtapasCliente WHERE LOWER(TRIM(subgrupo)) = 'venta' LIMIT 1")).scalar()
    nombre = " ".join(x for x in [comprador.get("first_name"), comprador.get("last_name")] if x) or comprador.get("nickname")
    if idc:
        conn.execute(text("UPDATE Clientes SET estado = 'Venta', id_etapa = COALESCE(:e, id_etapa), activo = TRUE "
                          "WHERE id_cliente = :i"), {"e": etapa, "i": idc})
        return idc, False
    idc = conn.execute(text("""
        INSERT INTO Clientes (nombre_corto, nombre, apellido, estado, id_etapa, activo, fecha_registro, origen,
                              medio_contacto, codigo_contacto, notas)
        VALUES (:nc, :n, :a, 'Venta', :e, TRUE, NOW(), 'Mercado Libre', 'Mercado Libre', :c, :nota)
        RETURNING id_cliente"""), {
        "nc": (nombre or "Cliente ML").split(" ")[0], "n": comprador.get("first_name") or nombre,
        "a": comprador.get("last_name"), "e": etapa, "c": codigo,
        "nota": f"Usuario de Mercado Libre: {comprador.get('nickname')}"}).scalar()
    return idc, True


def _es_aleatorio(conn, sku, it):
    """«Aleatorio» = variante con ese nombre, o SKU base de fantasía (FL002) que no existe en el panel.
    Un SKU que sí existe (p.ej. el natural NL187) nunca es aleatorio."""
    if sku and conn.execute(text("SELECT 1 FROM Variantes WHERE sku = :s"), {"s": sku}).scalar():
        return False
    nombre = " ".join(a.get("value_name") or "" for a in it["item"].get("variation_attributes") or [])
    return (nombre.strip().lower() == "aleatorio") or bool(sku and re.fullmatch(r"[A-Z]{2}\d{3}", sku))


def registrar(o):
    from pedidos_web import descontar_stock
    comprador = o.get("buyer") or {}
    total = float(o.get("total_amount") or 0)
    lineas, alertas, pendientes = [], [], []
    with engine.begin() as conn:
        if conn.execute(text("SELECT 1 FROM pedidos_ml WHERE id_orden = :o"), {"o": o["id"]}).scalar():
            return None
        idc, nuevo = cliente_ml(conn, comprador)
        idv = conn.execute(text("""
            INSERT INTO Ventas (id_cliente, tipo_envio, costo_envio, total_venta, nota, pendiente_pago)
            VALUES (:c, 'Mercado Libre', 0, :t, :n, 0) RETURNING id_venta"""), {
            "c": idc, "t": total,
            "n": f"Mercado Libre #{o['id']} | {comprador.get('nickname')} | envío {(o.get('shipping') or {}).get('id') or '-'}"}).scalar()
        for it in o["order_items"]:
            sku = (it["item"].get("seller_sku") or "").strip().upper()
            cant, pu = int(it["quantity"]), float(it["unit_price"])
            color = ", ".join(a.get("value_name") or "" for a in it["item"].get("variation_attributes") or [])
            titulo = it["item"]["title"] + (f" - {color}" if color else "")
            if _es_aleatorio(conn, sku, it):
                filas, macro = [(cant, False, " (color por elegir)", None, "")], "Lentes"
                pendientes.append(f"{sku}:{cant}:{pu}")
                lineas.append(f"• {cant} x {titulo}\n   🎲 *Aleatorio*: elige el color")
            elif not sku:
                filas, macro = [(cant, False, "", None, "")], "Otros"
                alertas.append(f"🔴 «{titulo}» no tiene SKU en Mercado Libre: descuenta el stock a mano")
                lineas.append(f"• {cant} x {titulo}")
            else:
                filas, alerta, macro = descontar_stock(conn, sku, cant, o["id"], idc, origen="Venta Mercado Libre",
                                                       usar_proveedor=False)
                if alerta:
                    alertas.append(alerta)
                donde = [e for _, _, _, _, e in filas if e]
                lineas.append(f"• {cant} x {titulo} ({sku})" + (f"\n   📍 {' + '.join(donde)}" if donde else ""))
            existe = bool(sku) and conn.execute(text("SELECT 1 FROM Variantes WHERE sku = :s"), {"s": sku}).scalar()
            for c_fila, inv, extra, idu, _ in filas:
                conn.execute(text("""
                    INSERT INTO DetalleVenta (id_venta, sku, descripcion, cantidad, precio_unitario, subtotal, es_inventario,
                                              macro_categoria, id_ubicacion)
                    VALUES (:v, :s, :d, :c, :pu, :sub, :inv, :m, :u)"""), {
                    "v": idv, "s": sku if existe else None, "d": titulo + extra, "c": c_fila, "pu": pu, "sub": round(pu * c_fila, 2),
                    "inv": inv, "m": macro, "u": idu})
        n = conn.execute(text("""
            INSERT INTO pedidos_ml (id_orden, pack_id, id_venta, id_cliente, comprador, total, estado, pendiente_color,
                                    fecha_orden)
            VALUES (:o, :p, :v, :c, :b, :t, :e, :pc, :f) RETURNING id"""), {
            "o": o["id"], "p": o.get("pack_id"), "v": idv, "c": idc, "b": comprador.get("nickname"), "t": total,
            "e": o["status"], "pc": ";".join(pendientes) or None, "f": o.get("date_created")}).scalar()

    aviso = (f"🟡 *Nueva venta Mercado Libre* (ML {n}) — {soles(total)}\n"
             f"👤 {comprador.get('nickname')}{' 🆕' if nuevo else ''}\n" + "\n".join(lineas) +
             f"\n🧾 Registrado en el panel: venta #{idv}\n🚚 El envío se gestiona en Mercado Libre")
    if alertas:
        aviso += "\n\n🚨 *STOCK*\n" + "\n".join(alertas)
    if pendientes:
        ej = pendientes[0].split(":")[0]
        aviso += (f"\n\n👉 Cuando elijas el color, responde aquí solo con:\n*ML {n} {ej}A*\n"
                  "(cambia el código por el del color que mandas; descuento ese SKU del stock)")
    avisar(aviso)
    log(f"Orden ML {o['id']} → venta #{idv} (ML {n}); pendientes de color: {len(pendientes)}")
    return idv


def revisar_elecciones():
    """Respuestas «ML <n> <SKU>» en el grupo para las ventas con «Aleatorio»."""
    from pedidos_web import descontar_stock
    desde = _ajuste("ultimo_msg_grupo", "1970-01-01")
    with engine.connect() as c:
        msgs = c.execute(text("""SELECT DISTINCT ON (contenido, date_trunc('minute', fecha)) contenido, fecha
                                 FROM mensajes_grupo WHERE grupo_id = :g AND fecha > :d AND contenido IS NOT NULL
                                 ORDER BY contenido, date_trunc('minute', fecha), fecha"""),
                         {"g": GRUPO, "d": desde}).fetchall()
    ultimo = desde
    for m in sorted(msgs, key=lambda x: x.fecha):
        ultimo = max(str(m.fecha), str(ultimo))
        e = RE_ELECCION.match(m.contenido or "")
        if not e:
            continue
        n, sku = int(e.group(1)), e.group(2).upper()
        with engine.begin() as conn:
            p = conn.execute(text("SELECT * FROM pedidos_ml WHERE id = :n FOR UPDATE"), {"n": n}).fetchone()
            if not p or not p.pendiente_color:
                avisar(f"⚠️ ML {n}: no tiene ningún color pendiente de elegir.")
                continue
            pend = p.pendiente_color.split(";")
            base, cant, pu = pend[0].split(":")
            if not sku.startswith(base):
                avisar(f"⚠️ ML {n}: {sku} no es de la misma publicación ({base}…). Revisa el código.")
                continue
            if not conn.execute(text("SELECT 1 FROM Variantes WHERE sku = :s"), {"s": sku}).scalar():
                avisar(f"⚠️ ML {n}: el SKU {sku} no existe en el panel.")
                continue
            filas, alerta, macro = descontar_stock(conn, sku, int(cant), p.id_orden, p.id_cliente,
                                                   origen="Venta Mercado Libre", usar_proveedor=False)
            linea = conn.execute(text("""SELECT id_detalle, descripcion FROM DetalleVenta WHERE id_venta = :v
                                         AND sku IS NULL AND descripcion LIKE '%(color por elegir)' ORDER BY id_detalle LIMIT 1"""),
                                 {"v": p.id_venta}).fetchone()
            desc = (linea.descripcion if linea else "Aleatorio").replace(" (color por elegir)", f" → {sku}")
            if linea:
                conn.execute(text("DELETE FROM DetalleVenta WHERE id_detalle = :i"), {"i": linea.id_detalle})
            for c_fila, inv, extra, idu, _ in filas:
                conn.execute(text("""
                    INSERT INTO DetalleVenta (id_venta, sku, descripcion, cantidad, precio_unitario, subtotal, es_inventario,
                                              macro_categoria, id_ubicacion)
                    VALUES (:v, :s, :d, :c, :pu, :sub, :inv, :m, :u)"""), {
                    "v": p.id_venta, "s": sku, "d": desc + extra, "c": c_fila, "pu": float(pu),
                    "sub": round(float(pu) * c_fila, 2), "inv": inv, "m": macro, "u": idu})
            conn.execute(text("UPDATE pedidos_ml SET pendiente_color = :r WHERE id = :n"),
                         {"r": ";".join(pend[1:]) or None, "n": n})
        donde = " + ".join(e for *_, e in filas if e)
        avisar(f"✅ ML {n}: descontado {cant} x {sku}" + (f" (📍 {donde})" if donde else "") +
               (f"\n{alerta}" if alerta else ""))
        log(f"ML {n}: color elegido {sku}")
    _guardar_ajuste("ultimo_msg_grupo", ultimo)


def revisar_canceladas(ordenes):
    for o in ordenes:
        if o["status"] != "cancelled":
            continue
        with engine.begin() as conn:
            p = conn.execute(text("SELECT * FROM pedidos_ml WHERE id_orden = :o AND NOT solo_visto AND NOT aviso_cancelada"),
                             {"o": o["id"]}).fetchone()
            if not p:
                continue
            conn.execute(text("UPDATE pedidos_ml SET estado = 'cancelled', aviso_cancelada = TRUE WHERE id = :i"), {"i": p.id})
        avisar(f"❌ *Venta Mercado Libre cancelada* (ML {p.id}, {p.comprador})\n"
               f"Anula la venta #{p.id_venta} en el panel para devolver el stock.")


import meli_sync  # noqa: E402


def main():
    crear_tablas()
    ordenes = ordenes_recientes()
    if "--iniciar" in sys.argv:
        with engine.begin() as c:
            for o in ordenes:
                c.execute(text("INSERT INTO pedidos_ml (id_orden, pack_id, comprador, total, estado, fecha_orden, solo_visto) "
                               "VALUES (:o, :p, :b, :t, :e, :f, TRUE) ON CONFLICT (id_orden) DO NOTHING"),
                          {"o": o["id"], "p": o.get("pack_id"), "b": (o.get("buyer") or {}).get("nickname"),
                           "t": o.get("total_amount"), "e": o["status"], "f": o.get("date_created")})
        _guardar_ajuste("ultimo_msg_grupo", datetime.now())
        log(f"Iniciado: {len(ordenes)} órdenes anteriores marcadas como vistas")
        return
    hubo = False
    for o in sorted(ordenes, key=lambda x: x["date_created"]):
        if o["status"] == "paid":
            try:
                hubo = bool(registrar(o)) or hubo
            except Exception as e:
                log(f"Error con la orden {o['id']}: {e}")
                avisar(f"⚠️ No pude registrar la venta de Mercado Libre #{o['id']}: {e}. Regístrala a mano.")
    revisar_elecciones()
    revisar_canceladas(ordenes)
    meli_sync.sincronizar(aplicar=True, log=lambda *_: None)


if __name__ == "__main__":
    main()
