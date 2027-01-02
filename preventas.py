"""
preventas.py — Preventas / proformas (pedido del usuario, 17-dic-2026).

Una preventa es como una venta pero NO cambia nada: no descuenta stock, no crea direcciones, no cuenta como compra.
Puede llevar productos que no hay en la tienda pero sí tiene el proveedor (stock_externo).
Cuando el cliente confirma o paga se convierte en venta (botón del panel o Yape):
  • Se crea la venta con sus detalles, la dirección nueva (si la había) y el courier.
  • El stock propio se descuenta (estante que vence primero). Lo que falta queda en «preventa_faltantes»
    (por pedir al proveedor) y se avisa en el grupo «Inventario». Cuando llega, en el panel se marca «llegó»
    y recién ahí se descuenta del stock (la compra lo sumó al recibirla).
  • Yape: yape_revision.py busca preventas abiertas del mismo monto (total o pago esperado) y nombre parecido
    al del cliente → la convierte sola y el pago queda descontado del saldo.

Uso (pruebas):
    python preventas.py --lista
    python preventas.py --plan ID
"""
import datetime as dt
import json
import re
import sys
import threading

from sqlalchemy import text

from database import engine

GRUPO_INVENTARIO = "120363434936845671@g.us"
GRUPO_PEDIDOS = "120363434927950608@g.us"       # «Pedidos» (antes «Pedidos web»)
DIAS_ARCHIVO = 7                   # sin convertirse en una semana (desde que se creó o se editó) → «archivada»
DIAS_YAPE = 20                     # preventas abiertas que se comparan con un Yape
HORAS_YAPE_ANTES = 6               # el cliente a veces yapea antes de que se arme la preventa


def sin_estante(desc):
    """El carrito de la venta agrega « (Ubi: estante)»; la preventa no elige estante."""
    return re.sub(r"\s*\(Ubi: [^)]*\)", "", str(desc or "")).strip()


def asegurar_tablas(c=None):
    def _crear(c):
        c.execute(text("""CREATE TABLE IF NOT EXISTS preventas (
            id_preventa SERIAL PRIMARY KEY, id_cliente INTEGER REFERENCES clientes(id_cliente), creada TIMESTAMP DEFAULT NOW(),
            estado TEXT DEFAULT 'abierta',            -- abierta / convertida / anulada
            tipo_envio TEXT, tipo_envio_db TEXT, costo_envio NUMERIC DEFAULT 0, total NUMERIC, pago_esperado NUMERIC,
            nota TEXT, texto_direccion TEXT, id_direccion INTEGER, direccion_nueva JSONB, envio_moto JSONB, clave TEXT,
            id_venta INTEGER, convertida_en TIMESTAMP, convertida_por TEXT, yape_id BIGINT, motivo_anulacion TEXT)"""))
        c.execute(text("ALTER TABLE preventas ADD COLUMN IF NOT EXISTS yapes_previos_revisados TIMESTAMP"))
        c.execute(text("ALTER TABLE preventas ADD COLUMN IF NOT EXISTS editada TIMESTAMP"))
        c.execute(text("ALTER TABLE preventas ADD COLUMN IF NOT EXISTS fecha_entrega DATE"))     # día acordado (fecha_entrega.py)
        c.execute(text("ALTER TABLE preventas ADD COLUMN IF NOT EXISTS archivada_en TIMESTAMP"))
        c.execute(text("ALTER TABLE preventa_detalle ADD COLUMN IF NOT EXISTS precio_lista NUMERIC"))
        c.execute(text("""CREATE TABLE IF NOT EXISTS preventa_detalle (
            id SERIAL PRIMARY KEY, id_preventa INTEGER REFERENCES preventas(id_preventa) ON DELETE CASCADE,
            sku VARCHAR(100), descripcion TEXT, cantidad INTEGER, precio NUMERIC, subtotal NUMERIC,
            es_inventario BOOLEAN, macro_categoria TEXT)"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS preventa_faltantes (
            id SERIAL PRIMARY KEY, id_preventa INTEGER, id_venta INTEGER, id_detalle INTEGER, sku VARCHAR(100),
            descripcion TEXT, cantidad INTEGER, estado TEXT DEFAULT 'por_pedir',   -- por_pedir / pedido / entregado / cancelado
            creado TIMESTAMP DEFAULT NOW(), actualizado TIMESTAMP)"""))
    if c is not None:
        _crear(c)
    else:
        with engine.begin() as c2:
            _crear(c2)


def _num(x):
    try:
        return float(x or 0)
    except (TypeError, ValueError):
        return 0.0


def _m(x):
    x = _num(x)
    return f"{x:.0f}" if abs(x - round(x)) < 0.005 else f"{x:.2f}"


# ------------------------------------------------------------------ crear / anular
def crear(id_cliente, items, *, tipo_envio, tipo_envio_db, costo_envio, total, pago_esperado, nota="",
          texto_direccion="", id_direccion=None, direccion_nueva=None, envio_moto=None, clave=None, fecha_entrega=None):
    """items: dicts del carrito (sku, descripcion, cantidad, precio, subtotal, es_inventario, macro_categoria)."""
    with engine.begin() as c:
        asegurar_tablas(c)
        idp = c.execute(text("""INSERT INTO preventas (id_cliente, tipo_envio, tipo_envio_db, costo_envio, total, pago_esperado, nota,
                texto_direccion, id_direccion, direccion_nueva, envio_moto, clave, fecha_entrega)
            VALUES (:c, :t, :tdb, :ce, :tot, :pe, :n, :td, :idd, CAST(:dn AS jsonb), CAST(:em AS jsonb), :k, :fe) RETURNING id_preventa"""),
            {"c": int(id_cliente), "t": tipo_envio, "tdb": tipo_envio_db, "ce": costo_envio, "tot": total, "pe": pago_esperado,
             "n": nota, "td": texto_direccion, "idd": int(id_direccion) if id_direccion else None,
             "dn": json.dumps(direccion_nueva) if direccion_nueva else None,
             "em": json.dumps(envio_moto) if envio_moto else None, "k": clave, "fe": fecha_entrega}).scalar()
        _items_detalle(c, idp, items)
    return idp


def _items_detalle(c, idp, items):
    """items del carrito: «precio» = precio de venta normal; «precio_desc» (opcional) = precio rebajado, que es lo que se
    cobra. En la tabla: precio = lo cobrado, precio_lista = el normal (solo si hay rebaja)."""
    for it in items:
        sku = it.get("sku")
        sku = None if sku is None or sku != sku or str(sku).strip() in ("", "None", "nan") else sku
        lista = float(it["precio"])
        cobra = it.get("precio_desc")
        cobra = lista if cobra is None or cobra != cobra else float(cobra)
        c.execute(text("""INSERT INTO preventa_detalle (id_preventa, sku, descripcion, cantidad, precio, subtotal, es_inventario,
                macro_categoria, precio_lista) VALUES (:p, :s, :d, :c, :pu, :st, :inv, :mac, :pl)"""),
            {"p": idp, "s": sku, "d": sin_estante(it["descripcion"]), "c": int(it["cantidad"]), "pu": cobra,
             "st": float(it["cantidad"]) * cobra, "inv": bool(it.get("es_inventario")) and sku is not None,
             "mac": it.get("macro_categoria") or "Otros", "pl": lista if abs(lista - cobra) > 0.005 else None})


def actualizar(id_preventa, id_cliente, items, *, tipo_envio, tipo_envio_db, costo_envio, total, pago_esperado, nota="",
               texto_direccion="", id_direccion=None, direccion_nueva=None, envio_moto=None, clave=None, fecha_entrega=None):
    """Edición desde «🛒 Nueva Venta»: reemplaza todo (cliente, productos, envío, pago, nota). Si estaba archivada, se reabre."""
    with engine.begin() as c:
        asegurar_tablas(c)
        est = c.execute(text("SELECT estado FROM preventas WHERE id_preventa=:i FOR UPDATE"), {"i": int(id_preventa)}).scalar()
        if est not in ("abierta", "archivada"):
            raise ValueError(f"La preventa #{id_preventa} ya está {est}: no se puede editar.")
        c.execute(text("""UPDATE preventas SET id_cliente=:c, tipo_envio=:t, tipo_envio_db=:tdb, costo_envio=:ce, total=:tot,
                pago_esperado=:pe, nota=:n, texto_direccion=:td, id_direccion=:idd, direccion_nueva=CAST(:dn AS jsonb),
                envio_moto=CAST(:em AS jsonb), clave=:k, fecha_entrega=:fe, estado='abierta', archivada_en=NULL, editada=NOW(),
                yapes_previos_revisados=NULL
            WHERE id_preventa=:i"""),
            {"i": int(id_preventa), "c": int(id_cliente), "t": tipo_envio, "tdb": tipo_envio_db, "ce": costo_envio, "tot": total,
             "pe": pago_esperado, "n": nota, "td": texto_direccion, "idd": int(id_direccion) if id_direccion else None,
             "dn": json.dumps(direccion_nueva) if direccion_nueva else None,
             "em": json.dumps(envio_moto) if envio_moto else None, "k": clave, "fe": fecha_entrega})
        c.execute(text("DELETE FROM preventa_detalle WHERE id_preventa=:i"), {"i": int(id_preventa)})
        _items_detalle(c, int(id_preventa), items)
    return int(id_preventa)


def para_editar(id_preventa):
    """Cabecera + filas con el formato del carrito de «🛒 Nueva Venta»."""
    with engine.connect() as c:
        p = c.execute(text("SELECT * FROM preventas WHERE id_preventa=:i"), {"i": int(id_preventa)}).mappings().fetchone()
        det = c.execute(text("SELECT * FROM preventa_detalle WHERE id_preventa=:i ORDER BY id"), {"i": int(id_preventa)}).mappings().fetchall()
    carrito = [{"sku": d["sku"], "descripcion": d["descripcion"], "cantidad": int(d["cantidad"]),
                "precio": _num(d["precio_lista"]) if d.get("precio_lista") is not None else _num(d["precio"]),
                "precio_desc": _num(d["precio"]), "subtotal": _num(d["subtotal"]), "es_inventario": bool(d["es_inventario"]),
                "macro_categoria": d["macro_categoria"] or "Otros", "id_ubicacion": None, "nombre_ubicacion": ""} for d in det]
    return dict(p), carrito


def anular(id_preventa, motivo=""):
    with engine.begin() as c:
        return c.execute(text("""UPDATE preventas SET estado='anulada', motivo_anulacion=:m
                                 WHERE id_preventa=:i AND estado IN ('abierta', 'archivada')"""),
                         {"i": int(id_preventa), "m": motivo}).rowcount


def archivar_viejas(dias=DIAS_ARCHIVO):
    """Preventas abiertas que en `dias` (desde que se crearon o se editaron por última vez) no se convirtieron → archivada.
    Siguen pudiendo convertirse (botón o Yape), editarse o reabrirse."""
    with engine.begin() as c:
        asegurar_tablas(c)
        return c.execute(text("""UPDATE preventas SET estado='archivada', archivada_en=NOW()
            WHERE estado='abierta' AND COALESCE(editada, creada) < NOW() - make_interval(days => :d)
            RETURNING id_preventa"""), {"d": int(dias)}).scalars().all()


def reabrir(id_preventa):
    """Vuelve a «abierta» con otra semana de plazo."""
    with engine.begin() as c:
        return c.execute(text("""UPDATE preventas SET estado='abierta', archivada_en=NULL, editada=NOW()
                                 WHERE id_preventa=:i AND estado='archivada'"""), {"i": int(id_preventa)}).rowcount


# ------------------------------------------------------------------ consultas
def cabecera(c, id_preventa):
    return c.execute(text("""SELECT p.*, cl.nombre_corto, cl.nombre, cl.apellido FROM preventas p JOIN clientes cl USING (id_cliente)
                             WHERE p.id_preventa = :i"""), {"i": int(id_preventa)}).mappings().fetchone()


def plan_stock(c, id_preventa):
    """Por línea: cuánto sale de la tienda y cuánto hay que pedir al proveedor (con el stock de ahora)."""
    filas = c.execute(text("""SELECT d.*, COALESCE(v.stock_interno, 0) AS propio, COALESCE(v.stock_externo, 0) AS proveedor
                              FROM preventa_detalle d LEFT JOIN variantes v ON v.sku = d.sku
                              WHERE d.id_preventa = :i ORDER BY d.id"""), {"i": int(id_preventa)}).mappings().fetchall()
    plan, usado = [], {}
    for f in filas:
        f = dict(f)
        f["descripcion"] = sin_estante(f["descripcion"])
        if f["es_inventario"] and f["sku"]:
            libre = max(int(f["propio"]) - usado.get(f["sku"], 0), 0)
            f["de_tienda"] = min(int(f["cantidad"]), libre)
            usado[f["sku"]] = usado.get(f["sku"], 0) + f["de_tienda"]
            f["falta"] = int(f["cantidad"]) - f["de_tienda"]
        else:
            f["de_tienda"], f["falta"] = 0, 0
        plan.append(f)
    return plan


def texto_aviso_faltantes(faltantes):
    """Formato pedido por el usuario (23-dic): «* Xu Producto Compra», con el «Nombre Proveedor» de la pestaña Compras
    o, si está vacío, «Producto - SKU». Lo que el proveedor ya no tiene va aparte. Cada SKU sale una vez, sumado."""
    if not faltantes:
        return ""
    import cotizacion_cli
    import pedido_proveedor
    juntos = {}
    for f in faltantes:
        a = juntos.setdefault(f["sku"], {**f, "cantidad": 0})
        a["cantidad"] += int(f["cantidad"])
    pedir, nadie = [], []
    with engine.connect() as c:
        for f in juntos.values():
            v = cotizacion_cli.info_sku(c, f["sku"])
            nombre = pedido_proveedor.nombre_linea(v) if v else f"{f['descripcion']} - {f['sku']}"
            if _num(f.get("proveedor")) > 0:
                pedir.append(f"* {f['cantidad']}u {nombre}")
            else:
                nadie.append(f"* *❌ {f['cantidad']}u {nombre}*")
    bloques = []
    if pedir:
        bloques.append("🏭 *Pedir al proveedor:*\n" + "\n".join(pedir))
    if nadie:
        bloques.append("⚠️ *Falta, pero el proveedor YA NO lo tiene:*\n" + "\n".join(nadie))
    return "\n\n".join(bloques)


def destino_corto(d, tipo=None, texto=""):
    """Lugar corto para la línea de envío: distrito (moto) o agencia y sede. d: dict con tipo/dist/age/sede."""
    d = d or {}
    tipo = d.get("tipo") or tipo
    if tipo == "MOTO" and (d.get("dist") or "").strip():
        return d["dist"].strip().title()
    if tipo == "AGENCIA" and (d.get("age") or d.get("sede")):
        return " ".join(x.strip() for x in (d.get("age") or "", d.get("sede") or "") if x and x.strip())
    if tipo == "AGENCIA" and (texto or "").strip():      # p. ej. cotización por mayor: «Marvisur Huacho»
        return texto.split("[DNI")[0].strip()
    return ""


def _destino_envio(c, p):
    d = {}
    if p["id_direccion"]:
        r = c.execute(text("SELECT * FROM direcciones WHERE id_direccion=:i"), {"i": int(p["id_direccion"])}).mappings().fetchone()
        if r:
            d = {"tipo": r["tipo_envio"], "dist": r["distrito"], "age": r["agencia_nombre"], "sede": r["sede_entrega"]}
    elif p["direccion_nueva"]:
        d = dict(p["direccion_nueva"])
    return destino_corto(d, p["tipo_envio_db"], p["texto_direccion"] or "")


def armar_resumen(items, costo_envio, destino, tipo_envio_db, envio_moto, total, pago=None, es_venta=False):
    """Resumen del pedido para WhatsApp (formato pedido por el usuario el 20-dic), para preventas y ventas:
        * 1u Peluca Rosado WIG-100X - ~S/98~ - S/90     (precio normal tachado solo si hay rebaja; montos por línea)
        * Envío San Isidro - Gratis
        * Total S/153
        * Total con descuento S/120
    items: dicts con sku, descripcion, cantidad, cobra (subtotal cobrado) y lista (subtotal a precio normal).
    Las filas del mismo producto (p. ej. de dos estantes) se juntan."""
    juntos = {}
    for it in items:
        sku = it.get("sku")
        sku = None if sku is None or sku != sku or str(sku).strip() in ("", "None", "nan") else str(sku)
        nombre = re.sub(r"^\[[^\]]*\]\s*", "", sin_estante(it["descripcion"]))
        nombre = re.sub(r"\s*\((por pedir al proveedor|llegó del proveedor)\)", "", nombre)
        if sku and sku not in nombre:
            nombre += f" {sku}"
        cant = int(it["cantidad"])
        cobra, lista = _num(it["cobra"]), _num(it.get("lista", it["cobra"]))
        k = (nombre, round(cobra / cant, 2) if cant else cobra, round(lista / cant, 2) if cant else lista)
        a = juntos.setdefault(k, {"nombre": nombre, "cant": 0, "cobra": 0.0, "lista": 0.0})
        a["cant"] += cant
        a["cobra"] += cobra
        a["lista"] += max(lista, cobra)
    lineas = ["Le enviamos un resumen de su pedido:", ""]
    total_lista = 0.0
    for a in juntos.values():
        total_lista += a["lista"]
        precio = f"~S/{_m(a['lista'])}~ - S/{_m(a['cobra'])}" if a["lista"] - a["cobra"] > 0.005 else f"S/{_m(a['cobra'])}"
        lineas.append(f"* {a['cant']}u {a['nombre']} - {precio}")
    costo = _num(costo_envio)
    em = dict(envio_moto or {})
    if costo > 0:
        envio = f"S/{_m(costo)}"
    elif em.get("courier") in ("INDRIVER", "OTRO") and em.get("envio_paga", "cliente") == "cliente":
        envio = "se paga al conductor al recibir"
    elif tipo_envio_db == "AGENCIA":
        envio = "se paga en la agencia al recoger"
    else:
        envio = "Gratis"
    lineas.append(f"* Envío{' ' + destino if destino else ''} - {envio}")
    total = _num(total)
    total_lista += costo
    lineas.append(f"* Total S/{_m(total_lista)}")
    if total_lista - total > 0.005:
        lineas.append(f"* Total con descuento S/{_m(total)}")
    if pago is not None and 0 <= _num(pago) < total - 0.01:
        if es_venta:
            lineas.append(f"* Pagado S/{_m(pago)} · saldo al recibir S/{_m(total - _num(pago))}")
        elif _num(pago) > 0:
            lineas.append(f"* Para confirmar: S/{_m(pago)} (el resto, al recibir)")
    return "\n".join(lineas)


def texto_cliente(id_preventa):
    """Resumen de la preventa para copiar y mandar al cliente por WhatsApp (ver armar_resumen)."""
    with engine.connect() as c:
        asegurar_tablas(c)
        p = cabecera(c, id_preventa)
        det = c.execute(text("SELECT * FROM preventa_detalle WHERE id_preventa=:i ORDER BY id"), {"i": int(id_preventa)}).mappings().fetchall()
        destino = _destino_envio(c, p)
    items = [{"sku": d["sku"], "descripcion": d["descripcion"], "cantidad": d["cantidad"], "cobra": d["subtotal"],
              "lista": _num(d["cantidad"]) * _num(d["precio_lista"]) if d["precio_lista"] is not None else d["subtotal"]} for d in det]
    return armar_resumen(items, p["costo_envio"], destino, p["tipo_envio_db"], p["envio_moto"], p["total"], p["pago_esperado"])


# ------------------------------------------------------------------ convertir en venta
def _descontar(c, sku, cantidad, nota, id_cliente):
    """Descuenta del stock propio (estantes por fecha de vencimiento). Devuelve [(id_ubicacion|None, nombre, cant)]."""
    import vencimientos as venc
    previo = c.execute(text("SELECT stock_interno FROM variantes WHERE sku=:s FOR UPDATE"), {"s": sku}).scalar() or 0
    ubis = c.execute(text(f"""SELECT su.id_ubicacion, u.nombre || COALESCE(' · ' || um.marca, '') AS nombre, su.cantidad
        FROM Stock_Ubicaciones su JOIN Ubicaciones_Estandar u ON su.id_ubicacion = u.id_ubicacion
        LEFT JOIN Ubicacion_Marca um ON um.sku = su.sku AND um.id_ubicacion = su.id_ubicacion
        {venc.JOIN_VENCE}
        WHERE su.sku = :s AND su.cantidad > 0 ORDER BY {venc.ORDEN_SALIDA}, u.nombre"""), {"s": sku}).fetchall()
    partes, resta = [], cantidad
    for u in ubis:
        if resta <= 0:
            break
        t = min(resta, int(u.cantidad))
        c.execute(text("UPDATE Stock_Ubicaciones SET cantidad = cantidad - :c WHERE sku=:s AND id_ubicacion=:u"),
                  {"c": t, "s": sku, "u": u.id_ubicacion})
        partes.append((int(u.id_ubicacion), u.nombre, t))
        resta -= t
    if resta > 0:
        partes.append((None, "", resta))
    nuevo = c.execute(text("UPDATE Variantes SET stock_interno = stock_interno - :c WHERE sku=:s RETURNING stock_interno"),
                      {"c": cantidad, "s": sku}).scalar()
    if nuevo <= 0 and not ubis:
        c.execute(text("UPDATE Variantes SET ubicacion = '' WHERE sku=:s"), {"s": sku})
    estantes = ", ".join(n for _, n, _ in partes if n)
    c.execute(text("""INSERT INTO Movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, nota, id_cliente)
                      VALUES (:s, 'VENTA', :c, :a, :n, :nota, :idc)"""),
              {"s": sku, "c": cantidad, "a": previo, "n": nuevo, "nota": nota + (f" ({estantes})" if estantes else ""), "idc": id_cliente})
    return partes


def _detalle(c, id_venta, d, cantidad, descripcion, id_ubi):
    return c.execute(text("""INSERT INTO DetalleVenta (id_venta, sku, descripcion, cantidad, precio_unitario, subtotal, es_inventario,
            macro_categoria, id_ubicacion) VALUES (:v, :s, :d, :c, :pu, :st, :inv, :mac, :u) RETURNING id_detalle"""),
        {"v": id_venta, "s": d["sku"], "d": descripcion[:200], "c": cantidad, "pu": float(d["precio"]),
         "st": round(cantidad * float(d["precio"]), 2), "inv": bool(d["es_inventario"]), "mac": d["macro_categoria"], "u": id_ubi}).scalar()


def registrar_faltante(c, id_venta, id_detalle, sku, descripcion, cantidad, id_preventa=None):
    """Lo vendido que hay que pedir al proveedor: entra solo a la lista de Zigma y, al recibirlo, se separa para la venta."""
    c.execute(text("""INSERT INTO preventa_faltantes (id_preventa, id_venta, id_detalle, sku, descripcion, cantidad)
                      VALUES (:p, :v, :d, :s, :desc, :c)"""),
              {"p": id_preventa, "v": id_venta, "d": id_detalle, "s": sku, "desc": descripcion, "c": cantidad})


def convertir(id_preventa, pagado, yape_id=None, por="panel", avisar=True, en_segundo_plano=True):
    """Crea la venta. pagado = lo que ya pagó (queda como adelanto). Devuelve dict con id_venta, pendiente y faltantes."""
    import fecha_entrega
    fecha_entrega.asegurar()
    with engine.begin() as c:
        asegurar_tablas(c)
        p = c.execute(text("SELECT * FROM preventas WHERE id_preventa=:i FOR UPDATE"), {"i": int(id_preventa)}).mappings().fetchone()
        if not p:
            raise ValueError(f"No existe la preventa {id_preventa}.")
        if p["estado"] not in ("abierta", "archivada"):
            raise ValueError(f"La preventa {id_preventa} ya está {p['estado']}" + (f" (venta {p['id_venta']})" if p["id_venta"] else "") + ".")
        id_cliente = p["id_cliente"]
        if p["direccion_nueva"]:
            dn = dict(p["direccion_nueva"])
            c.execute(text("UPDATE Direcciones SET es_principal = FALSE WHERE id_cliente = :id"), {"id": id_cliente})
            c.execute(text("""INSERT INTO Direcciones (id_cliente, tipo_envio, nombre_receptor, telefono_receptor, direccion_texto, distrito,
                    referencia, gps_link, dni_receptor, agencia_nombre, sede_entrega, observacion, activo, es_principal, shalom_destino)
                VALUES (:id, :tipo, :nom, :tel, :dir, :dist, :ref, :glink, :dni, :age, :sede, :obs, TRUE, TRUE, :sd)"""),
                {"id": id_cliente, **{k: dn.get(k) for k in ("tipo", "nom", "tel", "dir", "dist", "ref", "glink", "dni", "age", "sede", "obs", "sd")}})
        total = _num(p["total"])
        pendiente = round(max(total - _num(pagado), 0), 2)
        nota = f"{p['nota'] or ''} | Envío: {p['texto_direccion'] or ''} | Preventa #{p['id_preventa']}"
        id_venta = c.execute(text("""INSERT INTO Ventas (id_cliente, tipo_envio, costo_envio, total_venta, nota, clave_seguridad, pendiente_pago, fecha_entrega)
            VALUES (:idc, :tipo, :costo, :total, :nota, :clave, :pend, :fe) RETURNING id_venta"""),
            {"idc": id_cliente, "tipo": p["tipo_envio"], "costo": _num(p["costo_envio"]), "total": total, "nota": nota,
             "clave": p["clave"], "pend": pendiente, "fe": p["fecha_entrega"]}).scalar()
        if p["envio_moto"]:
            import envios_moto
            envios_moto.crear(c, id_venta, **dict(p["envio_moto"]))
        faltantes, skus = [], []
        for d in plan_stock(c, id_preventa):
            if not (d["es_inventario"] and d["sku"]):
                _detalle(c, id_venta, d, int(d["cantidad"]), d["descripcion"], None)
                continue
            skus.append(d["sku"])
            if d["de_tienda"]:
                for id_ubi, nom, cant in _descontar(c, d["sku"], d["de_tienda"], f"Venta #{id_venta} (preventa #{id_preventa})", id_cliente):
                    _detalle(c, id_venta, d, cant, d["descripcion"] + (f" (Ubi: {nom})" if nom else ""), id_ubi)
            if d["falta"]:
                idd = _detalle(c, id_venta, d, d["falta"], d["descripcion"] + " (por pedir al proveedor)", None)
                registrar_faltante(c, id_venta, idd, d["sku"], d["descripcion"], d["falta"], id_preventa)
                faltantes.append({"sku": d["sku"], "descripcion": d["descripcion"], "cantidad": d["falta"], "proveedor": d["proveedor"]})
        try:            # cliente a «Venta» y, a los 10 minutos, confirmar o pedir sus datos de envío (envio_datos.py)
            import envio_datos
            with c.begin_nested():
                envio_datos.programar(c, id_venta, id_cliente)
        except Exception as e:
            print(f"[preventas] venta {id_venta}: no se programaron los datos de envío: {e}")
        c.execute(text("""UPDATE preventas SET estado='convertida', id_venta=:v, convertida_en=NOW(), convertida_por=:por, yape_id=:y
                          WHERE id_preventa=:i"""), {"v": id_venta, "por": por, "y": yape_id, "i": int(id_preventa)})
    _despues_de_venta(id_cliente, skus, en_segundo_plano)
    res = {"id_venta": id_venta, "pendiente": pendiente, "faltantes": faltantes, "cliente": None}
    if p.get("id_cotizacion"):          # cotización por mayor: aviso también en «Pedidos» con lo que falta pedir
        try:
            with engine.connect() as c:
                res["cliente"] = cabecera(c, id_preventa)["nombre_corto"].strip()
            import cotizacion_cli
            cotizacion_cli.aviso_pago(id_preventa, res)
        except Exception as e:
            print(f"[preventas] no se pudo avisar al grupo de cotizaciones: {e}")
    if faltantes and avisar:
        with engine.connect() as c:
            cab = cabecera(c, id_preventa)
        res["cliente"] = cab["nombre_corto"].strip()
        try:
            import pedido_proveedor      # la lista completa por pedir, lista para confirmar con «conforme»
            pedido_proveedor.avisar_venta(f"🧾 Venta {id_venta} de {res['cliente']} (preventa #{id_preventa}): falta pedir al "
                                          "proveedor.\nCuando llegue y salga al cliente, márcalo en Ventas → 📝 Preventas → «Llegó».",
                                          GRUPO_INVENTARIO)
        except Exception as e:
            print(f"[preventas] no se pudo avisar al grupo Inventario: {e}")
    return res


def _despues_de_venta(id_cliente, skus, en_segundo_plano):
    from utils import sync_woo_background, recalcular_compradores
    if en_segundo_plano:
        if skus:
            threading.Thread(target=sync_woo_background, args=(skus,), daemon=True).start()
        threading.Thread(target=recalcular_compradores, args=([int(id_cliente)],), daemon=True).start()
    else:
        try:
            if skus:
                sync_woo_background(skus)
            recalcular_compradores([int(id_cliente)])
        except Exception as e:
            print(f"[preventas] sincronización posterior falló: {e}")


# ------------------------------------------------------------------ lo que hay que pedir al proveedor
def faltantes_pendientes():
    with engine.connect() as c:
        asegurar_tablas(c)
        return c.execute(text("""SELECT f.*, cl.nombre_corto, COALESCE(v.stock_interno, 0) AS propio, COALESCE(v.stock_externo, 0) AS proveedor
            FROM preventa_faltantes f JOIN ventas ve ON ve.id_venta = f.id_venta JOIN clientes cl ON cl.id_cliente = ve.id_cliente
            LEFT JOIN variantes v ON v.sku = f.sku
            WHERE f.estado IN ('por_pedir', 'pedido') AND NOT ve.anulado ORDER BY f.creado""")).mappings().fetchall()


def marcar_faltante(id_faltante, estado):
    """estado: 'pedido' o 'cancelado'. Para 'entregado' usar entregar_faltante (descuenta el stock)."""
    with engine.begin() as c:
        c.execute(text("UPDATE preventa_faltantes SET estado=:e, actualizado=NOW() WHERE id=:i"), {"e": estado, "i": int(id_faltante)})


def entregar_faltante(id_faltante):
    """Llegó del proveedor (la compra ya lo sumó al stock) y sale al cliente: se descuenta ahora."""
    with engine.begin() as c:
        f = entregar_faltante_en(c, id_faltante)
    _despues_de_venta(f["id_cliente"], [f["sku"]], True)


def entregar_faltante_en(c, id_faltante):
    """Lo mismo dentro de una transacción abierta (la usa la recepción de pedido_proveedor). Devuelve el faltante."""
    f = c.execute(text("""SELECT f.*, ve.id_cliente FROM preventa_faltantes f JOIN ventas ve USING (id_venta)
                          WHERE f.id=:i FOR UPDATE OF f"""), {"i": int(id_faltante)}).mappings().fetchone()
    if not f or f["estado"] in ("entregado", "cancelado"):
        raise ValueError("Ese pendiente ya no está abierto.")
    propio = c.execute(text("SELECT stock_interno FROM variantes WHERE sku=:s"), {"s": f["sku"]}).scalar() or 0
    if propio < f["cantidad"]:
        raise ValueError(f"En la tienda hay {propio} de {f['sku']} y se necesitan {f['cantidad']}: registra primero la "
                         "recepción de la compra (Compras) para que entre al stock.")
    partes = _descontar(c, f["sku"], int(f["cantidad"]), f"Venta #{f['id_venta']} (llegó del proveedor)", f["id_cliente"])
    ubi = next((u for u, _, _ in partes if u), None)
    c.execute(text("UPDATE DetalleVenta SET es_inventario = TRUE, id_ubicacion = COALESCE(:u, id_ubicacion), descripcion = REPLACE(descripcion, "
                   "' (por pedir al proveedor)', ' (llegó del proveedor)') WHERE id_detalle=:d"), {"u": ubi, "d": f["id_detalle"]})
    c.execute(text("UPDATE preventa_faltantes SET estado='entregado', actualizado=NOW() WHERE id=:i"), {"i": int(id_faltante)})
    return f


# ------------------------------------------------------------------ Yape → preventa
def por_yape(c, p):
    """Preventas abiertas que calzan con el Yape p (dict de yape_pagos). Devuelve (seguras, solo_monto):
    seguras = monto (total o pago esperado) y nombre del cliente; solo_monto = mismo monto, nombre distinto."""
    import yape_cli as yc
    asegurar_tablas(c)
    cands = c.execute(text("""SELECT p.*, cl.nombre AS cli_nombre, cl.apellido, cl.nombre_corto FROM preventas p JOIN clientes cl USING (id_cliente)
        WHERE p.estado IN ('abierta', 'archivada') AND p.creada BETWEEN :d AND :h
          AND (ABS(p.total - :m) < 0.01 OR ABS(COALESCE(p.pago_esperado, p.total) - :m) < 0.01)
        ORDER BY p.creada DESC"""),
        {"d": p["recibido"] - dt.timedelta(days=DIAS_YAPE), "h": p["recibido"] + dt.timedelta(hours=HORAS_YAPE_ANTES),
         "m": p["monto"]}).mappings().fetchall()
    seguras = [x for x in cands if yc.coincide_nombre(p["nombre"], x["cli_nombre"], x["apellido"], x["nombre_corto"])]
    return seguras, [x for x in cands if x not in seguras]


def convertir_con_yape(id_preventa, id_yape, por="yape"):
    """Convierte la preventa con el monto del Yape y deja el Yape asociado y descontado."""
    with engine.connect() as c:
        y = c.execute(text("SELECT * FROM yape_pagos WHERE id_wp=:i"), {"i": int(id_yape)}).mappings().fetchone()
    if not y:
        raise ValueError("No existe ese Yape.")
    if y["cobrado"]:
        raise ValueError("Ese Yape ya se descontó de otra venta.")
    r = convertir(id_preventa, _num(y["monto"]), yape_id=int(id_yape), por=por, en_segundo_plano=False)
    with engine.begin() as c:
        c.execute(text("""UPDATE yape_pagos SET revision='venta', id_venta=:v, cobrado=NOW(), revisado=NOW(),
                          id_cliente=(SELECT id_cliente FROM ventas WHERE id_venta=:v),
                          revision_nota=COALESCE(revision_nota || ' · ', '') || :n WHERE id_wp=:i"""),
                  {"v": r["id_venta"], "n": f"convirtió la preventa #{id_preventa}", "i": int(id_yape)})
        c.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    return r


if __name__ == "__main__":
    asegurar_tablas()
    if "--plan" in sys.argv:
        with engine.connect() as c:
            for d in plan_stock(c, int(sys.argv[sys.argv.index("--plan") + 1])):
                print(d["sku"], d["cantidad"], "tienda", d["de_tienda"], "falta", d["falta"], "proveedor", d["proveedor"])
    else:
        with engine.connect() as c:
            for p in c.execute(text("""SELECT p.*, cl.nombre_corto FROM preventas p JOIN clientes cl USING (id_cliente)
                                       ORDER BY id_preventa DESC LIMIT 30""")).mappings():
                print(f"#{p['id_preventa']} {p['creada']:%d-%m %H:%M} {p['nombre_corto']} S/{p['total']} {p['estado']} venta {p['id_venta']}")
