"""
pedido_proveedor.py — Lista de compra al proveedor (Zigma), armada en el grupo «Inventario» (pedido del usuario, 23-dic-2026).

La lista = lo vendido que falta pedir (preventa_faltantes en «por_pedir») + lo que se agregue o quite en el grupo.
Con «conforme» se envía al grupo del proveedor y los faltantes incluidos pasan a «pedido».

Seguro: solo se envía si la lista de ahora es IGUAL a la última que se mostró en «Inventario». Si entró otra venta o
cambió el stock del proveedor entre medio, no sale nada y hay que mostrarla y confirmarla de nuevo.
Lo que el proveedor ya no tiene no se envía (salvo que se agregue a propósito) y sigue pendiente.

PEDIDO_PROVEEDOR_PRUEBA=1 → usa un borrador aparte y simula el envío.
"""
import json
import os
import re
from datetime import datetime

from sqlalchemy import text

from database import engine

GRUPO_ZIGMA = "120363317612792728@g.us"     # «Pedidos KMLentes - Zigma Lentes»
LINEA_ZIGMA = "default"                     # solo la línea LENTES está en ese grupo


def _clave():
    return "prueba" if os.environ.get("PEDIDO_PROVEEDOR_PRUEBA") else "real"


def asegurar_tablas():
    with engine.begin() as c:
        # ajustes: {sku: unidades de más (+) o de menos (-) sobre lo vendido}; forzados: agregados aunque figuren agotados
        c.execute(text("""CREATE TABLE IF NOT EXISTS pedido_proveedor_borrador (
            clave TEXT PRIMARY KEY, ajustes JSONB NOT NULL DEFAULT '{}', forzados JSONB NOT NULL DEFAULT '[]', mostrado TEXT)"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS pedidos_proveedor (
            id SERIAL PRIMARY KEY, texto TEXT, items JSONB, autorizado TEXT, enviado TIMESTAMP DEFAULT NOW())"""))
        # unidades ya pedidas de un faltante que se pidió solo en parte
        if not c.execute(text("SELECT 1 FROM information_schema.columns WHERE table_name = 'preventa_faltantes' "
                              "AND column_name = 'cantidad_pedida'")).scalar():
            c.execute(text("ALTER TABLE preventa_faltantes ADD COLUMN IF NOT EXISTS cantidad_pedida INTEGER NOT NULL DEFAULT 0"))
        c.execute(text("INSERT INTO pedido_proveedor_borrador (clave) VALUES (:k) ON CONFLICT DO NOTHING"), {"k": _clave()})


def _borrador(c, bloquear=False):
    b = c.execute(text("SELECT * FROM pedido_proveedor_borrador WHERE clave = :k" + (" FOR UPDATE" if bloquear else "")),
                  {"k": _clave()}).mappings().fetchone()
    return dict(b["ajustes"]), set(b["forzados"]), b["mostrado"]


def _guardar(c, ajustes, forzados):
    c.execute(text("UPDATE pedido_proveedor_borrador SET ajustes = CAST(:a AS jsonb), forzados = CAST(:f AS jsonb) WHERE clave = :k"),
              {"a": json.dumps(ajustes), "f": json.dumps(sorted(forzados)), "k": _clave()})


def _faltantes(c, bloquear=False):
    return c.execute(text("""SELECT f.id, f.sku, f.cantidad - f.cantidad_pedida AS cantidad FROM preventa_faltantes f JOIN ventas v ON v.id_venta = f.id_venta
        WHERE f.estado = 'por_pedir' AND NOT v.anulado ORDER BY f.creado, f.id""" + (" FOR UPDATE OF f" if bloquear else ""))
                     ).mappings().fetchall()


def mensaje_zigma(lista):
    """Lo que recibe el proveedor: saludo según la hora + la lista. La comparación «¿es la que se mostró?» usa solo la
    lista, para que el cambio de «Buenos días» a «Buenas tardes» no obligue a confirmar otra vez."""
    h = datetime.now().hour
    saludo = "Buenos días" if h < 12 else "Buenas tardes" if h < 19 else "Buenas noches"
    return f"{saludo}, queríamos hacer este pedido:\n\n{lista}"


def nombre_linea(v):
    """«Producto Compra» de la pestaña Compras. «Nombre Proveedor» es del producto, no de la medida: si el lente lleva
    medida se agrega, para no pedirlo sin decir cuál."""
    n = v["nombre_compra"]
    if (v["nombre_proveedor"] or "").strip() and re.search(r"-(?!0000)\d{4}$", v["sku"]):
        n += f" · medida {v['medida']}"
    return n


def _armar(c, faltantes, ajustes, forzados):
    """→ (texto para el proveedor, {sku: cantidad} que se envía, líneas de lo que el proveedor no tiene)."""
    import cotizacion_cli
    cant = {}
    for f in faltantes:
        cant[f["sku"]] = cant.get(f["sku"], 0) + int(f["cantidad"])
    for sku, n in ajustes.items():
        cant[sku] = cant.get(sku, 0) + int(n)
    lineas, items, agotados = [], {}, []
    for sku, n in cant.items():
        if n <= 0:
            continue
        v = cotizacion_cli.info_sku(c, sku)
        nombre = nombre_linea(v) if v else sku
        if v and (int(v["stock_externo"] or 0) > 0 or sku in forzados):
            lineas.append(f"* {n}u {nombre}")
            items[sku] = n
        else:
            agotados.append(f"* *❌ {n}u {nombre}*")
    return "\n".join(lineas), items, agotados


def _marcar_mostrado(texto):
    with engine.begin() as c:
        c.execute(text("UPDATE pedido_proveedor_borrador SET mostrado = :t WHERE clave = :k"), {"t": texto, "k": _clave()})


def vista_previa():
    """→ (mensaje para «Inventario», texto que se enviaría). No la da por mostrada: ver mostrar()."""
    asegurar_tablas()
    with engine.begin() as c:
        ajustes, forzados, _ = _borrador(c, bloquear=True)
        falt = _faltantes(c)
        # un «quitar» sobre algo que ya no está por pedir no debe esconder ventas futuras de ese producto
        vendido = {}
        for f in falt:
            vendido[f["sku"]] = vendido.get(f["sku"], 0) + int(f["cantidad"])
        limpios = {s: max(int(n), -vendido.get(s, 0)) for s, n in ajustes.items()}
        limpios = {s: n for s, n in limpios.items() if n}
        if limpios != ajustes:
            _guardar(c, limpios, forzados)
        texto, _items, agotados = _armar(c, falt, limpios, forzados)
    if texto:
        msg = ("📋 *Así se enviará a Zigma:*\n\n" + mensaje_zigma(texto)
               + "\n\n¿Agrego otros modelos o cambio algo? Si está bien, responde «conforme» y lo envío.")
    else:
        msg = "No hay nada para pedir a Zigma por ahora."
    if agotados:
        msg += "\n\n⚠️ *No va en el pedido (el proveedor ya no lo tiene):*\n" + "\n".join(agotados)
    return msg, texto


def mostrar():
    msg, texto = vista_previa()
    _marcar_mostrado(texto)
    return msg


def cambiar(sku_cant, modo, aunque_agotado=False):
    """modo: 'agregar' (suma), 'cantidad' (deja en total N) o 'quitar'. sku_cant: [(sku, n)]. ValueError si algo no vale
    (no se cambia nada)."""
    import cotizacion_cli
    asegurar_tablas()
    with engine.begin() as c:
        ajustes, forzados, _ = _borrador(c, bloquear=True)
        vendido = {}
        for f in _faltantes(c):
            vendido[f["sku"]] = vendido.get(f["sku"], 0) + int(f["cantidad"])
        for sku, n in sku_cant:
            v = cotizacion_cli.info_sku(c, sku)
            if not v:
                raise ValueError(f"El SKU {sku} no existe en el panel. No se cambió nada.")
            s = v["sku"]
            actual = vendido.get(s, 0) + int(ajustes.get(s, 0))
            if modo != "agregar" and actual <= 0:
                raise ValueError(f"{s} no está en la lista. No se cambió nada.")
            nuevo = {"agregar": max(actual, 0) + n, "cantidad": n, "quitar": 0}[modo]
            if modo == "agregar" and int(v["stock_externo"] or 0) <= 0 and s not in forzados:
                if not aunque_agotado:
                    raise ValueError(f"El proveedor figura sin stock de {s} {v['descripcion']}. No se cambió nada: pregunta si lo "
                                     "piden igual (--aunque-agotado).")
                forzados.add(s)
            ajustes[s] = nuevo - vendido.get(s, 0)
            if not ajustes[s]:
                del ajustes[s]
            if nuevo <= 0:
                forzados.discard(s)
        _guardar(c, ajustes, forzados)


def enviar(autorizado):
    """Envía la lista al grupo de Zigma si es la misma que se mostró. ValueError si no se envió."""
    import grupos_wsp
    asegurar_tablas()
    prueba = _clave() == "prueba"
    with engine.begin() as c:
        ajustes, forzados, mostrado = _borrador(c, bloquear=True)
        falt = _faltantes(c, bloquear=True)
        texto, items, _ = _armar(c, falt, ajustes, forzados)
        if not texto:
            raise ValueError("No hay nada para enviar a Zigma.")
        if texto != mostrado:
            raise ValueError("NO se envió: la lista cambió desde la última que se mostró (o aún no se había mostrado). "
                             "Muéstrala con «lista-zigma» y pide el «conforme» otra vez.")
        mensaje = mensaje_zigma(texto)
        if prueba:
            return "(SIMULADO, no se envió nada) A Zigma le llegaría:\n\n" + mensaje
        ok, err = grupos_wsp.enviar_texto_grupo(GRUPO_ZIGMA, mensaje, LINEA_ZIGMA)
        if not ok:
            raise ValueError(f"WhatsApp no confirmó el envío ({err[:150]}). Puede que sí haya salido: que miren el grupo de "
                             "Zigma antes de volver a intentarlo, para no pedir doble.")
        # Lo vendido que cubre este envío pasa a «pedido»; si se redujo la cantidad, lo que no alcanza sigue por pedir
        resta = dict(items)
        for f in falt:
            n = min(resta.get(f["sku"], 0), int(f["cantidad"]))
            if n > 0:
                resta[f["sku"]] -= n
                c.execute(text("""UPDATE preventa_faltantes SET cantidad_pedida = cantidad_pedida + :n, actualizado = NOW(),
                                  estado = CASE WHEN cantidad_pedida + :n >= cantidad THEN 'pedido' ELSE estado END WHERE id = :i"""),
                          {"n": n, "i": f["id"]})
        c.execute(text("INSERT INTO pedidos_proveedor (texto, items, autorizado) VALUES (:t, CAST(:i AS jsonb), :a)"),
                  {"t": mensaje, "i": json.dumps(items), "a": autorizado})
        c.execute(text("UPDATE pedido_proveedor_borrador SET ajustes = '{}', forzados = '[]', mostrado = NULL WHERE clave = :k"),
                  {"k": _clave()})
    return "Enviado al grupo de Zigma:\n\n" + mensaje


def avisar_venta(encabezado, grupo_inventario):
    """Aviso en «Inventario» al convertir una venta con faltantes: la lista completa tal como saldría a Zigma."""
    import grupos_wsp
    msg, texto = vista_previa()
    ok = grupos_wsp.enviar_a_grupo(grupo_inventario, encabezado + "\n\n" + msg)
    if ok:
        _marcar_mostrado(texto)
    return ok
