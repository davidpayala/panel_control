"""
pedido_proveedor.py — Lista de compra al proveedor (Zigma), armada en el grupo «Inventario» (pedido del usuario, 23-dic-2026).

La lista = lo vendido que falta pedir (preventa_faltantes en «por_pedir») + lo que se agregue o quite en el grupo.
Con «conforme» se envía al grupo del proveedor y los faltantes incluidos pasan a «pedido».

Seguro: solo se envía si la lista de ahora es IGUAL a la última que se mostró en «Inventario». Si entró otra venta o
cambió el stock del proveedor entre medio, no sale nada y hay que mostrarla y confirmarla de nuevo.
Lo que el proveedor ya no tiene no se envía (salvo que se agregue a propósito) y sigue pendiente.

Líquido de contacto (usuario, 23-dic): nunca debe faltar en la tienda. Si un tamaño se queda en cero (sin contar lo que ya
está vendido), se recomienda pedir más: en la lista y con un aviso propio en «Inventario» (avisar_liquido, cada minuto
desde agente_grupos.py, una vez por cada vez que se acaba). Es solo recomendación: no se agrega sola.

PEDIDO_PROVEEDOR_PRUEBA=1 → usa un borrador aparte y simula el envío.
"""
import json
import os
import re
import sys
from datetime import datetime

from sqlalchemy import text

from database import engine

GRUPO_ZIGMA = "120363317612792728@g.us"     # «Pedidos KMLentes - Zigma Lentes»
LINEA_ZIGMA = "default"                     # solo la línea LENTES está en ese grupo
LIQUIDOS = ["7751030000173", "7751030000494",   # Solución Multimax 60ml y StarLens 120ml
            "EL065-A", "EL065-B", "EL065-C"]    # Líquido para Lentes FreshLady 60, 100 y 360ml
LIQUIDO_MINIMO = 2                          # unidades que se recomiendan como mínimo
PREGUNTA_MOTO = "🛵 ¿Cuánto cobra el motorizado por traerlo? Cuando me digas el monto, registro la compra «En Camino»."
PARES_CONSULTAR = 3     # desde cuántos pares del MISMO lente hay que preguntarle a Zigma si los tiene
PEDIR_RECIBIDO = ("📦 Cuando llegue y lo revises, responde «recibido conforme» y completo el ingreso al stock. "
                  "Si falta algo, dime qué.")
PRECIOS_INICIALES = {"lente-sin-medida": 17, "lente-con-medida": 27, "estuche-simple": 0.50}   # usuario, 23-dic-2026
VENTA_MAX_LENTE = 65                        # los lentes de más precio de venta son especiales: no usan la lista
DIAS_CORREGIR_COSTO = 3                     # hasta cuándo un costo nuevo corrige también el pedido ya registrado
DIAS_EN_CAMINO = 7                          # líquido pedido a Zigma hace menos de esto: ya viene, no se recomienda otra vez


def _clave():
    return "prueba" if os.environ.get("PEDIDO_PROVEEDOR_PRUEBA") else "real"


def asegurar_tablas():
    with engine.begin() as c:
        # ajustes: {sku: unidades de más (+) o de menos (-) sobre lo vendido}; forzados: agregados aunque figuren agotados
        c.execute(text("""CREATE TABLE IF NOT EXISTS pedido_proveedor_borrador (
            clave TEXT PRIMARY KEY, ajustes JSONB NOT NULL DEFAULT '{}', forzados JSONB NOT NULL DEFAULT '[]', mostrado TEXT)"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS pedidos_proveedor (
            id SERIAL PRIMARY KEY, texto TEXT, items JSONB, autorizado TEXT, enviado TIMESTAMP DEFAULT NOW())"""))
        c.execute(text("CREATE TABLE IF NOT EXISTS liquido_avisado (sku TEXT PRIMARY KEY, avisado TIMESTAMP DEFAULT NOW())"))
        if not c.execute(text("SELECT 1 FROM information_schema.columns WHERE table_name = 'pedidos_proveedor' "
                              "AND column_name = 'extras'")).scalar():     # lo pedido para la tienda, no para un cliente
            c.execute(text("ALTER TABLE pedidos_proveedor ADD COLUMN IF NOT EXISTS extras JSONB NOT NULL DEFAULT '{}'"))
        if not c.execute(text("SELECT 1 FROM information_schema.columns WHERE table_name = 'pedidos_proveedor' "
                              "AND column_name = 'en_camino'")).scalar():
            c.execute(text("ALTER TABLE pedidos_proveedor ADD COLUMN IF NOT EXISTS en_camino TIMESTAMP, "
                           "ADD COLUMN IF NOT EXISTS nota_compra TEXT"))
        if not c.execute(text("SELECT 1 FROM information_schema.columns WHERE table_name = 'pedidos_proveedor' "
                              "AND column_name = 'recibidos'")).scalar():
            c.execute(text("ALTER TABLE pedidos_proveedor ADD COLUMN IF NOT EXISTS recibidos JSONB NOT NULL DEFAULT '{}', "
                           "ADD COLUMN IF NOT EXISTS recibido TIMESTAMP"))
        # motorizado de cada compra (día + nota), aparte del costo de los productos; sirve también para compras del panel
        if not c.execute(text("SELECT to_regclass('compra_motorizado')")).scalar():
            c.execute(text("""CREATE TABLE IF NOT EXISTS compra_motorizado (fecha DATE NOT NULL, nota TEXT NOT NULL,
                              monto NUMERIC NOT NULL, actualizado TIMESTAMP DEFAULT NOW(), PRIMARY KEY (fecha, nota))"""))
        if not c.execute(text("SELECT to_regclass('precios_zigma')")).scalar():
            c.execute(text("CREATE TABLE IF NOT EXISTS precios_zigma (tipo TEXT PRIMARY KEY, costo NUMERIC NOT NULL, "
                           "actualizado TIMESTAMP DEFAULT NOW())"))
            for t, m in PRECIOS_INICIALES.items():
                c.execute(text("INSERT INTO precios_zigma (tipo, costo) VALUES (:t, :m) ON CONFLICT DO NOTHING"), {"t": t, "m": m})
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


def liquido_por_pedir(c, ajustes):
    """Líquidos sin unidades libres para la tienda → [(sku, nombre, cantidad recomendada)]. Libre = en mano + en camino
    − lo ya pedido para clientes que falta entregar. Si ya se agregó algo a esta lista para la tienda, no se recomienda (lo
    vendido que está por pedir lo cubre la propia lista). Cantidad = lo que se vende en un mes."""
    import cotizacion_cli
    faltan = []
    for sku in LIQUIDOS:
        v = cotizacion_cli.info_sku(c, sku)
        if not v:
            continue
        if int(ajustes.get(sku, 0)) > 0:
            continue
        debe = c.execute(text("""SELECT COALESCE(SUM(CASE WHEN f.estado = 'pedido' THEN f.cantidad ELSE f.cantidad_pedida END), 0) FROM preventa_faltantes f JOIN ventas v ON v.id_venta = f.id_venta
                                 WHERE f.sku = :s AND f.estado IN ('por_pedir', 'pedido') AND NOT v.anulado"""), {"s": sku}).scalar()
        libre = int(v["stock_interno"] or 0) + int(v["stock_transito"] or 0) - int(debe)
        viene = c.execute(text("""SELECT 1 FROM pedidos_proveedor WHERE COALESCE((extras->>:s)::int, 0) > 0
                                  AND enviado > NOW() - make_interval(days => :d) LIMIT 1"""), {"s": sku, "d": DIAS_EN_CAMINO}).scalar()
        if libre > 0 or viene:
            continue
        v90 = c.execute(text("""SELECT COALESCE(SUM(d.cantidad), 0) FROM detalleventa d JOIN ventas ve ON ve.id_venta = d.id_venta
                                WHERE d.sku = :s AND NOT ve.anulado AND ve.fecha_venta > NOW() - INTERVAL '90 days'"""), {"s": sku}).scalar()
        faltan.append((sku, " ".join(x for x in (v["modelo"], v["nombre"]) if x), max(-(-int(v90) // 3), LIQUIDO_MINIMO)))
    return faltan


def _texto_liquido(faltan):
    return ("🧴 *Recomiendo pedir más líquido:* nos quedamos sin stock para la tienda.\n"
            + "\n".join(f"• {nombre}: sugiero {n}u (lo que se vende en un mes) · {sku}" for sku, nombre, n in faltan)
            + "\nSi quieres, responde «agrega el líquido» o dime otra cantidad.")


def avisar_liquido(grupo_inventario):
    """Aviso en «Inventario» cuando un líquido se queda en cero, por cualquier venta o salida. Una vez hasta que haya stock."""
    asegurar_tablas()
    with engine.begin() as c:
        ajustes, _, _ = _borrador(c)
        faltan = {f[0] for f in liquido_por_pedir(c, ajustes)}
        c.execute(text("DELETE FROM liquido_avisado WHERE NOT (sku = ANY(:s))"), {"s": list(faltan)})
        nuevos = faltan - {r[0] for r in c.execute(text("SELECT sku FROM liquido_avisado"))}
    if nuevos and 7 <= datetime.now().hour < 22:
        return avisar_venta("🧴 Se acabó el líquido de contacto en la tienda.", grupo_inventario)
    return False


# ------------------------------------------------------------------ muchos pares del mismo lente: consultar antes
def por_consultar(c, cantidades):
    """La hoja de Zigma solo dice si TIENE el lente, no cuántos: el 10 de stock_externo es simbólico (usuario, 23-dic).
    cantidades: {sku: unidades que saldrían del proveedor}. → [(info_sku, n)] que hay que consultar. Los líquidos no:
    suele haber muchos."""
    import cotizacion_cli
    out = []
    for sku, n in cantidades.items():
        if sku and int(n or 0) >= PARES_CONSULTAR:
            v = cotizacion_cli.info_sku(c, sku)
            if v and (v["categoria"] or "").startswith("Estilo") and (v["prov_disponible"] or int(v["stock_externo"] or 0) > 0):
                out.append((v, int(n)))
    return out


def texto_consultar(lista):
    if not lista:
        return ""
    return ("📞 *Consultar a Zigma si tiene esta cantidad* (su hoja solo dice que lo tiene, no cuántos):\n"
            + "\n".join(f"* {n}u {nombre_linea(v)}" for v, n in lista))


def _marcar_mostrado(texto):
    with engine.begin() as c:
        c.execute(text("UPDATE pedido_proveedor_borrador SET mostrado = :t WHERE clave = :k"), {"t": texto, "k": _clave()})
        if _clave() == "real":      # la lista ya trae la recomendación de líquido: que no salga otra vez aparte
            for sku, _, _ in liquido_por_pedir(c, _borrador(c)[0]):
                c.execute(text("INSERT INTO liquido_avisado (sku) VALUES (:s) ON CONFLICT DO NOTHING"), {"s": sku})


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
        texto, items, agotados = _armar(c, falt, limpios, forzados)
        consultar = texto_consultar(por_consultar(c, items))
        liquido = liquido_por_pedir(c, limpios)
    if texto:
        msg = ("📋 *Así se enviará a Zigma:*\n\n" + mensaje_zigma(texto)
               + "\n\n¿Agrego otros modelos o cambio algo? Si está bien, responde «conforme» y lo envío.")
    else:
        msg = "No hay nada para pedir a Zigma por ahora."
    if agotados:
        msg += "\n\n⚠️ *No va en el pedido (el proveedor ya no lo tiene):*\n" + "\n".join(agotados)
    if consultar:
        msg += "\n\n" + consultar
    if liquido:
        msg += "\n\n" + _texto_liquido(liquido)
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
            return "(SIMULADO, no se envió nada) A Zigma le llegaría:\n\n" + mensaje + "\n\n" + PREGUNTA_MOTO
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
        c.execute(text("INSERT INTO pedidos_proveedor (texto, items, autorizado, extras) "
                       "VALUES (:t, CAST(:i AS jsonb), :a, CAST(:x AS jsonb))"),
                  {"t": mensaje, "i": json.dumps(items), "a": autorizado,
                   "x": json.dumps({s: n for s, n in resta.items() if n > 0})})
        c.execute(text("UPDATE pedido_proveedor_borrador SET ajustes = '{}', forzados = '[]', mostrado = NULL WHERE clave = :k"),
                  {"k": _clave()})
    return "Enviado al grupo de Zigma:\n\n" + mensaje + "\n\n" + PREGUNTA_MOTO


def avisar_venta(encabezado, grupo_inventario):
    """Aviso en «Inventario» al convertir una venta con faltantes: la lista completa tal como saldría a Zigma."""
    import grupos_wsp
    msg, texto = vista_previa()
    ok = grupos_wsp.enviar_a_grupo(grupo_inventario, encabezado + "\n\n" + msg)
    if ok:
        _marcar_mostrado(texto)
    return ok


# ------------------------------------------------------------------ compra «en camino» (pestaña Compras)
def tipo_precio(v):
    """Tipo de la lista de Zigma que le toca a un SKU (dict de cotizacion_cli.info_sku), o None: usa su último costo."""
    if (v["categoria"] or "").startswith("Estilo") and float(v["precio"] or 0) > 0:
        if re.search(r"-(?!0000)\d{4}$", v["sku"]):
            return "lente-con-medida"
        return "lente-sin-medida" if float(v["precio"]) <= VENTA_MAX_LENTE else None
    return "estuche-simple" if (v["modelo"] or "").strip().lower() == "estuche simple" else None


def lista_precios():
    asegurar_tablas()
    with engine.connect() as c:
        return {r.tipo: r.costo for r in c.execute(text("SELECT tipo, costo FROM precios_zigma ORDER BY tipo"))}


def cambiar_precio(tipo, monto):
    """Nuevo precio de Zigma para las próximas compras (las ya registradas no cambian)."""
    asegurar_tablas()
    with engine.begin() as c:
        if not c.execute(text("UPDATE precios_zigma SET costo = :m, actualizado = NOW() WHERE tipo = :t"),
                         {"m": monto, "t": tipo}).rowcount:
            raise ValueError(f"«{tipo}» no está en la lista: " + ", ".join(PRECIOS_INICIALES))


def _solo_real():
    if _clave() == "prueba":
        raise ValueError("(MODO PRUEBA) No se registró nada: esta acción cambia datos reales.")


def registrar_en_camino(id_pedido=None, preguntar_moto=True):
    """El motorizado ya va por el pedido: suma cada producto a «En Camino», igual que Compras → Registrar Pedido (mismo
    movimiento PEDIDO_IMPORT). La nota agrupa todo el pedido para recibirlo junto. Una sola vez por pedido."""
    import cotizacion_cli
    _solo_real()
    asegurar_tablas()
    with engine.begin() as c:
        ps = c.execute(text("""SELECT * FROM pedidos_proveedor WHERE en_camino IS NULL AND (CAST(:i AS int) IS NULL OR id = :i)
                               ORDER BY id FOR UPDATE"""), {"i": id_pedido}).mappings().fetchall()
        if not ps:
            raise ValueError("No hay ningún pedido enviado a Zigma sin registrar en camino.")
        if len(ps) > 1:
            raise ValueError("Hay varios pedidos enviados sin registrar en camino, di cuál: "
                             + "; ".join(f"#{p['id']} del {p['enviado']:%d/%m %H:%M} ({sum(p['items'].values())}u)" for p in ps))
        p = ps[0]
        nota = f"Zigma {p['enviado']:%d/%m} (pedido #{p['id']})"
        lineas, sin_costo = [], []
        precios = {r.tipo: r.costo for r in c.execute(text("SELECT tipo, costo FROM precios_zigma"))}
        for sku, n in p["items"].items():
            v = c.execute(text("SELECT COALESCE(stock_transito, 0) AS camino, COALESCE(costo_compra, 0) AS costo FROM variantes "
                               "WHERE sku = :s FOR UPDATE"), {"s": sku}).fetchone()
            if not v:
                raise ValueError(f"El SKU {sku} ya no existe en el panel. No se registró nada.")
            info = cotizacion_cli.info_sku(c, sku)
            costo = precios.get(tipo_precio(info), v.costo)
            c.execute(text("UPDATE variantes SET stock_transito = COALESCE(stock_transito, 0) + :n, costo_compra = :c WHERE sku = :s"),
                      {"n": n, "c": costo, "s": sku})
            c.execute(text("""INSERT INTO movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, costo_unitario, nota, fecha)
                              VALUES (:s, 'PEDIDO_IMPORT', :n, :a, :d, :c, :nota, NOW())"""),
                      {"s": sku, "n": n, "a": v.camino, "d": v.camino + n, "c": costo, "nota": nota})
            nombre = nombre_linea(info)
            lineas.append(f"* {n}u {nombre}" + (f" · S/{costo:.2f} c/u" if costo else ""))
            if not costo:
                sin_costo.append(f"• {nombre}" + ("" if sku in nombre else f" · {sku}"))
        c.execute(text("UPDATE pedidos_proveedor SET en_camino = NOW(), nota_compra = :n WHERE id = :i"), {"n": nota, "i": p["id"]})
    msg = f"🛵 *Compra en camino registrada:* {nota}\n\n" + "\n".join(lineas)
    if sin_costo:
        msg += "\n\n💲 *Sin costo de compra anotado* (dime cuánto costó cada uno):\n" + "\n".join(sin_costo)
    if preguntar_moto:
        msg += "\n\n🛵 ¿Cuánto cobró el motorizado?"
    return msg + "\n\n" + PEDIR_RECIBIDO


def anotar_costos(costos):
    """costos: [(sku, monto)]. Costo de referencia del SKU (se usa en las próximas compras) y, si está en un pedido
    registrado en camino hace menos de DIAS_CORREGIR_COSTO, también el costo de esa compra. Las anteriores no cambian."""
    _solo_real()
    asegurar_tablas()
    pedidos, solo_ref = set(), []
    with engine.begin() as c:
        for sku, monto in costos:
            if not c.execute(text("UPDATE variantes SET costo_compra = :c WHERE sku = :s"), {"c": monto, "s": sku}).rowcount:
                raise ValueError(f"El SKU {sku} no existe en el panel. No se cambió nada.")
            p = c.execute(text("""SELECT id, nota_compra FROM pedidos_proveedor WHERE jsonb_exists(items, :s)
                                  AND en_camino > NOW() - make_interval(days => :d) ORDER BY id DESC LIMIT 1"""),
                          {"s": sku, "d": DIAS_CORREGIR_COSTO}).fetchone()
            if not p:
                solo_ref.append(sku)
                continue
            c.execute(text("UPDATE movimientos SET costo_unitario = :c WHERE sku = :s AND tipo_movimiento = 'PEDIDO_IMPORT' AND nota = :n"),
                      {"c": monto, "s": sku, "n": p.nota_compra})
            pedidos.add(p.id)
        resumen = [resumen_costo(c, i) for i in sorted(pedidos)]
    msg = "Costo anotado: " + ", ".join(f"{s} S/{m:.2f}" for s, m in costos)
    if solo_ref:
        msg += "\n(solo para las próximas compras, no hay pedido reciente: " + ", ".join(solo_ref) + ")"
    return "\n\n".join([msg] + resumen)


def _pendiente_de_recibir(c, id_pedido=None, bloquear=False):
    ps = c.execute(text("""SELECT * FROM pedidos_proveedor WHERE en_camino IS NOT NULL AND recibido IS NULL
                           AND (CAST(:i AS int) IS NULL OR id = :i) ORDER BY id""" + (" FOR UPDATE" if bloquear else "")),
                   {"i": id_pedido}).mappings().fetchall()
    if not ps:
        raise ValueError("No hay ningún pedido a Zigma en camino por recibir.")
    if len(ps) > 1:
        raise ValueError("Hay varios pedidos en camino, pregunta cuál llegó: "
                         + "; ".join(f"#{p['id']} «{p['nota_compra']}»" for p in ps))
    p = ps[0]
    queda = {s: int(n) - int(p["recibidos"].get(s, 0)) for s, n in p["items"].items()}
    return p, {s: n for s, n in queda.items() if n > 0}


def _reservas(c, skus):
    return c.execute(text("""SELECT f.id, f.sku, f.cantidad, f.id_venta, TRIM(cl.nombre_corto) AS cliente FROM preventa_faltantes f
        JOIN ventas v ON v.id_venta = f.id_venta JOIN clientes cl ON cl.id_cliente = v.id_cliente
        WHERE f.estado = 'pedido' AND NOT v.anulado AND f.sku = ANY(:s) ORDER BY f.creado, f.id"""), {"s": list(skus)}).mappings().fetchall()


def resumen_en_camino(id_pedido=None):
    """Mensaje para el grupo con lo que está por llegar y qué pasará al responder «recibido conforme»."""
    import cotizacion_cli
    asegurar_tablas()
    with engine.connect() as c:
        p, queda = _pendiente_de_recibir(c, id_pedido)
        info = {s: cotizacion_cli.info_sku(c, s) for s in queda}
        msg = f"🛵 *Compra en camino:* {p['nota_compra']}\n\n" + "\n".join(f"* {n}u {nombre_linea(info[s])}" for s, n in queda.items())
        msg += "\n\n" + resumen_costo(c, p["id"])
        ventas, libre = {}, dict(queda)
        for f in _reservas(c, queda):
            ventas.setdefault((f["id_venta"], f["cliente"]), []).append(int(f["cantidad"]))
            libre[f["sku"]] -= int(f["cantidad"])
        if ventas:
            msg += "\n\n*Al recibirlo:*\n" + "\n".join(f"• {sum(n)}u salen para la venta {v} de {cli}" for (v, cli), n in ventas.items())
            tienda = [f"{n}u {info[s]['descripcion']}" for s, n in libre.items() if n > 0]
            msg += "\n• Quedan en tienda: " + (", ".join(tienda) or "nada")
    return msg + "\n\n" + PEDIR_RECIBIDO


def recibir(faltaron=None, id_pedido=None):
    """Llegó el pedido: igual que Compras → Recepcionar (En Camino → stock, «Sin asignar» de estante) y además descuenta lo
    que ya estaba vendido (como «Llegó y sale»), para que la web no lo ofrezca. faltaron: {sku: n} que no llegó; sigue en
    camino. Todo o nada."""
    import cotizacion_cli
    import preventas
    import vencimientos as venc
    _solo_real()
    asegurar_tablas()
    faltaron = dict(faltaron or {})
    with engine.begin() as c:
        p, queda = _pendiente_de_recibir(c, id_pedido, bloquear=True)
        for s, n in faltaron.items():
            if n > queda.get(s, 0):
                raise ValueError(f"De {s} se esperaban {queda.get(s, 0)}u y dices que faltaron {n}. No se registró nada.")
        llego = {s: n - faltaron.get(s, 0) for s, n in queda.items() if n - faltaron.get(s, 0) > 0}
        if not llego:
            raise ValueError("Según eso no llegó nada. No se registró nada.")
        venc.asegurar_tabla(c)
        venc.asegurar_tabla_transito(c)
        info = {}
        for s, n in llego.items():
            v = c.execute(text("SELECT COALESCE(stock_interno, 0) AS mano, COALESCE(stock_transito, 0) AS camino FROM variantes "
                               "WHERE sku = :s FOR UPDATE"), {"s": s}).fetchone()
            if not v or v.camino < n:
                raise ValueError(f"De {s} figuran {v.camino if v else 0}u en camino y el pedido trae {n}: quizá ya se recibió en el "
                                 "panel. No se registró nada; que lo revisen en Compras.")
            vence = c.execute(text("SELECT vence FROM Vencimiento_Transito WHERE sku = :s"), {"s": s}).scalar()
            venc.recibir(c, s, None, vence)
            if v.camino == n:
                venc.cerrar_en_camino(c, s)
            c.execute(text("UPDATE variantes SET stock_interno = COALESCE(stock_interno, 0) + :n, stock_transito = stock_transito - :n "
                           "WHERE sku = :s"), {"n": n, "s": s})
            c.execute(text("""INSERT INTO movimientos (sku, tipo_movimiento, cantidad, stock_anterior, stock_nuevo, nota)
                              VALUES (:s, 'RECEPCION_IMPORT', :n, :a, :d, :nota)"""),
                      {"s": s, "n": n, "a": v.mano, "d": v.mano + n, "nota": f"Ingreso Grupal: {p['nota_compra']}"})
            info[s] = cotizacion_cli.info_sku(c, s)
        clientes, ventas, sin_alcanzar = set(), {}, []
        # todo el stock en mano, no solo lo de esta entrega: puede haber unidades de una entrega parcial anterior
        tienda = {r.sku: int(r.stock_interno) for r in c.execute(text("SELECT sku, stock_interno FROM variantes WHERE sku = ANY(:s)"),
                                                                 {"s": list(llego)})}
        for f in _reservas(c, llego):
            if tienda[f["sku"]] < int(f["cantidad"]):       # no llegó completo para esa venta: sigue pendiente
                sin_alcanzar.append(f"• Venta {f['id_venta']} de {f['cliente']}: {f['cantidad']}u {info[f['sku']]['descripcion']}")
                continue
            clientes.add(preventas.entregar_faltante_en(c, f["id"])["id_cliente"])
            tienda[f["sku"]] -= int(f["cantidad"])
            ventas[(f["id_venta"], f["cliente"])] = ventas.get((f["id_venta"], f["cliente"]), 0) + int(f["cantidad"])
        venc.aplicar_promos(c, list(llego), log=lambda *a: None)
        sin_ubicar = []
        for s in llego:
            n = min(venc.sin_estante(c, s), tienda[s])
            if n > 0:
                antes = c.execute(text("""SELECT u.nombre FROM Stock_Ubicaciones su JOIN Ubicaciones_Estandar u USING (id_ubicacion)
                                          WHERE su.sku = :s ORDER BY su.cantidad > 0 DESC, su.fecha_actualizacion DESC NULLS LAST LIMIT 1"""),
                                  {"s": s}).scalar()
                sin_ubicar.append(f"• {n}u {info[s]['descripcion']} · {s}" + (f" (la última vez: {antes})" if antes else ""))
        recibidos = {s: int(p["recibidos"].get(s, 0)) + llego.get(s, 0) for s in p["items"]}
        completo = all(recibidos[s] >= int(n) for s, n in p["items"].items())
        c.execute(text("UPDATE pedidos_proveedor SET recibidos = CAST(:r AS jsonb), recibido = CASE WHEN :ok THEN NOW() END WHERE id = :i"),
                  {"r": json.dumps(recibidos), "ok": completo, "i": p["id"]})
    _actualizar_web(list(llego), list(clientes))
    msg = f"✅ *Recibido:* {p['nota_compra']} · {sum(llego.values())}u ingresadas"
    if ventas:
        msg += "\n\n*Separado para clientes:*\n" + "\n".join(f"• Venta {v} de {cli}: {n}u" for (v, cli), n in ventas.items())
    if sin_alcanzar:
        msg += "\n\n⚠️ *No alcanzó para:*\n" + "\n".join(sin_alcanzar)
    if not completo:
        msg += "\n\n🛵 *Sigue en camino:*\n" + "\n".join(f"• {int(n) - recibidos[s]}u {s}" for s, n in p["items"].items() if recibidos[s] < int(n))
    if sin_ubicar:
        msg += ("\n\n📍 *¿En qué ubicación guardo lo que queda en tienda?*\n" + "\n".join(sin_ubicar)
                + "\nSi ves el vencimiento (mes/año), dímelo también.")
    return msg


def ubicar(destinos, vencen=None, marcas=None):
    """Pone en su estante lo que está «Sin asignar» (igual que Productos → Asignar a nuevo estante). destinos: [(sku, estante,
    cantidad o None = todo)]; vencen: {sku: 'MM/AAAA'}; marcas: {sku: marca} si el producto tiene varias. Todo o nada."""
    import cotizacion_cli
    import ubicaciones_marca as um
    import vencimientos as venc
    _solo_real()
    vencen, marcas = vencen or {}, marcas or {}
    hechos = []
    with engine.begin() as c:
        um.asegurar_columna(c)
        venc.asegurar_tabla(c)
        for sku, estante, cant in destinos:
            v = cotizacion_cli.info_sku(c, sku)
            if not v:
                raise ValueError(f"El SKU {sku} no existe. No se cambió nada.")
            s = v["sku"]
            c.execute(text("SELECT 1 FROM variantes WHERE sku = :s FOR UPDATE"), {"s": s})
            u = c.execute(text("SELECT id_ubicacion, nombre FROM Ubicaciones_Estandar WHERE UPPER(nombre) = UPPER(:n)"),
                          {"n": estante.strip()}).fetchone()
            if not u:
                nombres = [x[0] for x in c.execute(text("SELECT nombre FROM Ubicaciones_Estandar ORDER BY nombre"))]
                raise ValueError(f"No existe la ubicación «{estante}». No se cambió nada. Existen: {', '.join(nombres)}")
            libres = venc.sin_estante(c, s)
            n = cant or libres
            if libres <= 0 or n > libres:
                raise ValueError(f"De {s} hay {max(libres, 0)}u sin ubicación. No se cambió nada.")
            posibles = um.marcas_de_sku(c, s)
            marca = next((m for m in posibles if m.lower() == str(marcas.get(sku, "")).strip().lower()), None)
            if len(posibles) > 1 and not marca:
                raise ValueError(f"{s} puede ser de varias marcas ({', '.join(posibles)}): pregunta de cuál es. No se cambió nada.")
            vence = venc.leer_mes_anio(vencen.get(sku)) or venc.fecha(c, s, venc.SIN_ESTANTE)
            habia = venc.cantidad_en(c, s, u.id_ubicacion) > 0
            um.sumar_en_ubicacion(c, s, u.id_ubicacion, n, marca or (posibles[0] if posibles else None))
            venc.al_repartir(c, s, u.id_ubicacion, vence, habia)
            hechos.append(f"• {n}u {v['descripcion']} → *{u.nombre}*" + (f" · vence {vence:%m/%Y}" if vence else ""))
    return "📍 *Guardado:*\n" + "\n".join(hechos)


def _actualizar_web(skus, clientes):
    """Stock en la web y resumen de compradores. Si falla no se pierde la recepción (ya guardada)."""
    try:
        from utils import sync_woo_background, recalcular_compradores
        sync_woo_background(skus)
        if clientes:
            recalcular_compradores([int(x) for x in clientes])
    except Exception as e:
        print(f"⚠️ La recepción quedó guardada, pero no se pudo actualizar la web: {e}")


def guardar_motorizado(c, fecha, nota, monto):
    """Motorizado de una compra (monto None = borrar). Queda también en Compras → Facturas de compra como un gasto más, sin
    sustento, para que sume en el total del mes. Corregir el monto cambia la misma fila; borrarlo la deja «anulada».
    Después de confirmar la transacción, llamar a actualizar_indice_compras()."""
    nota = (nota or "").strip()
    p = {"f": fecha, "n": nota.lower(), "m": monto}
    ref = {"r": f"motorizado:{fecha:%Y-%m-%d}:{nota.lower()}"}
    if monto is None:
        c.execute(text("DELETE FROM compra_motorizado WHERE fecha = :f AND nota = :n"), p)
        c.execute(text("UPDATE facturas_compra SET estado = 'anulada', motivo = 'se quitó el motorizado de esa compra' "
                       "WHERE ref_externa = :r"), ref)
        return
    c.execute(text("""INSERT INTO compra_motorizado (fecha, nota, monto) VALUES (:f, :n, :m)
                      ON CONFLICT (fecha, nota) DO UPDATE SET monto = EXCLUDED.monto, actualizado = NOW()"""), p)
    # Tipo propio, no «Pago sin comprobante»: ese se empareja por monto con facturas cercanas y lo daría por duplicado
    c.execute(text("""INSERT INTO facturas_compra (tipo, fecha_emision, razon_social, moneda, total, total_pen, descripcion, origen,
                                                   origen_detalle, estado, motivo, sustento, ref_externa)
                      VALUES ('Envío en moto', :f, 'Motorizado', 'PEN', :m, :m, :d, 'panel', 'motorizado de una compra',
                              'registrada', 'es envío en moto, no factura ni boleta', FALSE, :r)
                      ON CONFLICT (ref_externa) WHERE ref_externa IS NOT NULL DO UPDATE
                      SET total = EXCLUDED.total, total_pen = EXCLUDED.total_pen, estado = 'registrada', motivo = EXCLUDED.motivo"""),
              {**ref, "f": fecha, "m": monto, "d": f"Envío del proveedor a la tienda: {nota or 'compra sin nota'}"})


def _saldo_zigma(c):
    import cuenta_zigma
    try:
        with c.begin_nested():
            return "\n" + cuenta_zigma.linea_saldo(c)
    except Exception as e:
        print(f"[pedido_proveedor] saldo Zigma: {e}", file=sys.stderr)
        return ""


def actualizar_indice_compras():
    """Excel índice del Synology. Si falla, el gasto ya está guardado y el Excel se rehace con la próxima compra."""
    try:
        import contextlib
        import facturas_compra
        with contextlib.redirect_stdout(sys.stderr):      # que su mensaje técnico no llegue a la respuesta del grupo
            facturas_compra.generar_indice()
    except Exception as e:
        print(f"⚠️ Guardado, pero no se pudo actualizar el Excel de compras: {e}", file=sys.stderr)


def anotar_motorizado(monto, id_pedido=None):
    """Lo que cobró el motorizado por traer el pedido. Va aparte: no se suma al costo de cada producto.
    Si el pedido aún no estaba «en camino», se registra ahora: con el monto dado, la moto ya está pedida."""
    _solo_real()
    asegurar_tablas()
    previo = ""
    with engine.connect() as c:
        u = c.execute(text("""SELECT id, en_camino FROM pedidos_proveedor WHERE CAST(:i AS int) IS NULL OR id = :i
                              ORDER BY id DESC LIMIT 1"""), {"i": id_pedido}).fetchone()
    if u and not u.en_camino:
        previo = registrar_en_camino(u.id, preguntar_moto=False) + "\n\n"
        id_pedido = u.id
    with engine.begin() as c:
        p = c.execute(text("""SELECT id, nota_compra, date(en_camino) AS dia FROM pedidos_proveedor
                              WHERE CAST(:i AS int) IS NULL OR id = :i ORDER BY id DESC LIMIT 1"""), {"i": id_pedido}).fetchone()
        if not p:
            raise ValueError("No encuentro ese pedido a Zigma.")
        guardar_motorizado(c, p.dia, p.nota_compra, monto)
        msg = previo + f"Motorizado anotado: S/{monto:.2f} (también en tus compras del mes)\n\n" + resumen_costo(c, p.id)
        msg += _saldo_zigma(c)
    actualizar_indice_compras()
    return msg


def compras_con_motorizado():
    """Compras desde el 23-dic-2026 (antes la moto iba repartida en el costo del producto), agrupadas por día y nota."""
    asegurar_tablas()
    with engine.connect() as c:
        return c.execute(text("""
            SELECT date(m.fecha) AS fecha, MIN(TRIM(m.nota)) AS nota, SUM(m.cantidad) AS unidades,
                   SUM(m.cantidad * COALESCE(m.costo_unitario, 0)) AS productos, MAX(cm.monto) AS motorizado
            FROM movimientos m LEFT JOIN compra_motorizado cm
                 ON cm.fecha = date(m.fecha) AND cm.nota = LOWER(TRIM(COALESCE(m.nota, '')))
            WHERE m.tipo_movimiento = 'PEDIDO_IMPORT' AND m.fecha >= DATE '2026-12-23'
            GROUP BY date(m.fecha), LOWER(TRIM(COALESCE(m.nota, ''))) ORDER BY 1 DESC, 2 LIMIT 60""")).mappings().fetchall()


def costo_sugerido(sku):
    """Precio de la lista de Zigma para el registro manual en Compras; None si no aplica (no lo trae Zigma o no está en la lista)."""
    import cotizacion_cli
    asegurar_tablas()
    with engine.connect() as c:
        v = cotizacion_cli.info_sku(c, sku)
        if not v or (int(v["stock_externo"] or 0) <= 0 and tipo_precio(v) != "estuche-simple"):
            return None
        m = c.execute(text("SELECT costo FROM precios_zigma WHERE tipo = :t"), {"t": tipo_precio(v)}).scalar()
        return float(m) if m is not None else None


def resumen_costo(c, id_pedido):
    p = c.execute(text("SELECT * FROM pedidos_proveedor WHERE id = :i"), {"i": id_pedido}).mappings().fetchone()
    filas = c.execute(text("""SELECT cantidad, COALESCE(costo_unitario, 0) AS costo FROM movimientos
                              WHERE tipo_movimiento = 'PEDIDO_IMPORT' AND nota = :n"""), {"n": p["nota_compra"]}).fetchall()
    prod = sum(f.cantidad * f.costo for f in filas)
    falta = sum(1 for f in filas if not f.costo)
    moto = c.execute(text("SELECT monto FROM compra_motorizado WHERE fecha = date(CAST(:f AS timestamp)) AND nota = LOWER(:n)"),
                     {"f": p["en_camino"], "n": p["nota_compra"]}).scalar()
    return (f"💲 *Pedido a Zigma #{id_pedido}*: productos S/{prod:.2f}" + (f" (faltan {falta} costos)" if falta else "")
            + (f" + motorizado S/{moto:.2f} = *S/{prod + moto:.2f}*" if moto is not None else " · motorizado sin anotar"))
