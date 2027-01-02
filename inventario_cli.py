#!/home/panel-control/panel-control/.venv/bin/python
"""
inventario_cli.py — Acciones de inventario para el agente del grupo «Inventario».

Es lo ÚNICO que Claude puede ejecutar desde el grupo. El stock del proveedor lo actualiza solo
recurrente/stock_proveedor.py (7:40 y 14:40); los movimientos de stock propio se hacen en el panel.

    ./inventario_cli.py stock TEXTO            # stock propio, del proveedor y en tránsito (SKU, modelo o color)
    ./inventario_cli.py proveedor              # última actualización del proveedor y modelos sin código KM
    ./inventario_cli.py mapeo TEXTO            # cómo se traduce un modelo del proveedor a SKU KM
    ./inventario_cli.py mapear TIPO "CLAVE" SKU   # asigna un modelo nuevo del proveedor a un SKU KM existente
    ./inventario_cli.py lista-zigma            # pedido al proveedor tal como se enviará (lo vendido por pedir + lo agregado)
    ./inventario_cli.py agregar SKU=CANT [SKU=CANT…] [--aunque-agotado]   # SUMA unidades al pedido y muestra cómo queda
    ./inventario_cli.py cantidad SKU=N [SKU=N…]  # deja ese producto del pedido en N unidades en total
    ./inventario_cli.py quitar SKU [SKU…]      # lo saca del pedido
    ./inventario_cli.py enviar-zigma --autorizado "texto exacto del usuario"   # ENVÍA el pedido al grupo del proveedor
            # si el pedido anterior aún no sale (sin moto), se SUMA a ese mismo pedido y a Zigma le llega como «por favor agregar…»
    ./inventario_cli.py pedido-zigma [--pedido N]   # el pedido ya enviado que falta llegar, completo y para qué ventas es
    ./inventario_cli.py ya-pedido SKU=CANT [SKU=CANT…] [--pedido N]   # anota lo que YA le pidieron a Zigma a mano, en su grupo; NO le escribe
    ./inventario_cli.py agotado SKU[=CANT] [SKU…] [--pedido N]   # Zigma NO tiene algo ya pedido: lo saca del pedido y dice qué venta afecta
    ./inventario_cli.py en-camino [--pedido N]   # el motorizado ya va por el pedido enviado a Zigma: lo registra «En Camino» en Compras
    ./inventario_cli.py costo SKU=MONTO [SKU=MONTO…]  # costo unitario de compra (S/): pedido reciente y próximas compras
    ./inventario_cli.py por-recibir [--pedido N]   # pedido a Zigma en camino: qué trae, costo y para qué venta es
    ./inventario_cli.py recibir --autorizado "texto exacto" [--falto SKU=N …] [--pedido N]   # LLEGÓ: pasa a stock y separa lo vendido
    ./inventario_cli.py ubicar SKU=ESTANTE[:CANT] […] [--vence SKU=MM/AAAA …] [--marca SKU=MARCA …]
            # pone en su estante lo recibido que está sin ubicación (sin CANT = todo; dos estantes: SKU=01A:2 SKU=01B:1)
    ./inventario_cli.py cuenta-zigma            # cuánto se le debe a Zigma y qué compras están sin pagar
    ./inventario_cli.py pago-zigma MONTO [--operacion N] [--fecha AAAA-MM-DD]   # se le PAGÓ a Zigma: baja la deuda
    ./inventario_cli.py cargo-zigma MONTO "QUÉ ES" [--fecha AAAA-MM-DD]   # deuda por algo que NO está en el inventario (negativo = a favor)
    ./inventario_cli.py precios-zigma [TIPO=MONTO…]  # lista de Zigma (lente-sin-medida, lente-con-medida, estuche-simple); con TIPO=MONTO la cambia
    ./inventario_cli.py motorizado MONTO [--pedido N]  # lo que cobra la moto por traer el pedido de Zigma (S/); si faltaba, lo registra «En Camino»
    ./inventario_cli.py vencimientos [--meses N]  # productos en estante que vencen en menos de N meses (por defecto 6)
"""
import argparse
import os
import sys
from datetime import date, timedelta

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())

from sqlalchemy import text

from database import engine


def stock(a):
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT v.sku, COALESCE(p.marca, '') || ' ' || COALESCE(p.modelo, '') || ' ' || COALESCE(p.nombre, '') AS prod,
                   v.medida, v.stock_interno, v.stock_externo, v.stock_transito, v.precio, p.publicado
            FROM variantes v JOIN productos p USING (id_producto)
            WHERE CONCAT_WS(' ', v.sku, p.marca, p.modelo, p.nombre, p.color_principal, v.nombre_variante, p.nombre_proveedor)
                  ILIKE ALL(:q)
            ORDER BY v.sku LIMIT 40"""), {"q": [f"%{w}%" for w in a.texto.split()] or ["%"]}).fetchall()
    if not filas:
        print("Sin resultados.")
    for f in filas:
        print(f"  {f.sku} · {f.prod.strip()}{' · medida ' + str(f.medida) if f.medida not in (None, '', 0) else ''} · propio {f.stock_interno or 0}"
              f" · proveedor {'sí tiene (no dice cuántos)' if (f.stock_externo or 0) > 0 else 'no tiene'} · en camino {f.stock_transito or 0} · S/{f.precio}"
              + ("" if f.publicado in (None, True) else " · oculto en la web"))


def proveedor(_a):
    log = os.path.expanduser("~/logs_proveedor/stock_proveedor.log")
    if os.path.exists(log):
        lineas = open(log, encoding="utf-8", errors="replace").read().splitlines()
        print("ÚLTIMA ACTUALIZACIÓN (log):")
        print("\n".join(lineas[-25:]))
    with engine.connect() as c:
        nm = c.execute(text("SELECT * FROM proveedor_no_mapeados ORDER BY visto DESC")).mappings().fetchall()
    print(f"\nMODELOS DEL PROVEEDOR SIN CÓDIGO KM ({len(nm)}):")
    for r in nm:
        print(f"  tipo {r['tipo']} · clave «{r['clave']}» · {r['codigo'] or ''} {r['modelo'] or ''} {r['color'] or ''} · {r['estado'] or ''} · visto {r['visto']}")


def mapeo(a):
    q = f"%{a.texto.strip()}%"
    with engine.connect() as c:
        for r in c.execute(text("SELECT * FROM proveedor_mapeo WHERE clave ILIKE :q OR sku ILIKE :q OR modelo ILIKE :q "
                                "OR color ILIKE :q ORDER BY tipo, clave LIMIT 30"), {"q": q}).mappings():
            print(f"  {r['tipo']} · «{r['clave']}» → {r['sku']}")


def mapear(a):
    with engine.begin() as c:
        nm = c.execute(text("SELECT * FROM proveedor_no_mapeados WHERE tipo = :t AND clave = :k"),
                       {"t": a.tipo, "k": a.clave}).mappings().fetchone()
        existe = c.execute(text("SELECT 1 FROM variantes WHERE sku = :s"), {"s": a.sku}).scalar()
        if not existe:
            sys.exit(f"El SKU {a.sku} no existe en el panel. Crear productos nuevos se hace en el panel.")
        ya = c.execute(text("SELECT sku FROM proveedor_mapeo WHERE tipo = :t AND clave = :k"), {"t": a.tipo, "k": a.clave}).scalar()
        if ya and not nm:
            sys.exit(f"Esa clave ya está asignada a {ya}. Si hay que cambiarla, que lo vea David en el panel.")
        if not nm:
            sys.exit("No encuentro ese modelo entre los no asignados: revisa tipo y clave con «proveedor».")
        c.execute(text("""INSERT INTO proveedor_mapeo (tipo, clave, sku, codigo, modelo, color)
                          VALUES (:t, :k, :s, :co, :m, :col) ON CONFLICT DO NOTHING"""),
                  {"t": a.tipo, "k": a.clave, "s": a.sku, "co": nm["codigo"], "m": nm["modelo"], "col": nm["color"]})
        c.execute(text("DELETE FROM proveedor_no_mapeados WHERE tipo = :t AND clave = :k"), {"t": a.tipo, "k": a.clave})
    print(f"«{a.clave}» ({a.tipo}) → {a.sku}. Su stock se toma en la próxima actualización del proveedor (7:40 o 14:40).")


def _items(lista):
    out = []
    for it in lista:
        sku, _, cant = it.partition("=")
        if not cant.isdigit() or int(cant) < 1:
            sys.exit(f"«{it}» no vale: usa SKU=CANTIDAD (ej. NL018C=2).")
        out.append((sku.strip().upper(), int(cant)))
    return out


def lista_zigma(_a):
    import pedido_proveedor
    print(pedido_proveedor.mostrar())


def _cambiar(items, modo, **kw):
    import pedido_proveedor
    try:
        pedido_proveedor.cambiar(items, modo, **kw)
    except ValueError as e:
        sys.exit(str(e))
    print(pedido_proveedor.mostrar())


def enviar_zigma(a):
    import pedido_proveedor
    try:
        print(pedido_proveedor.enviar(a.autorizado))
    except ValueError as e:
        sys.exit(str(e))


def en_camino(a):
    import pedido_proveedor
    try:
        print(pedido_proveedor.registrar_en_camino(a.pedido))
    except ValueError as e:
        sys.exit(str(e))


def pedido_zigma(a):
    import pedido_proveedor
    try:
        print(pedido_proveedor.ver_pedido(a.pedido))
    except ValueError as e:
        sys.exit(str(e))


def ya_pedido(a):
    import pedido_proveedor
    try:
        print(pedido_proveedor.ya_pedido(_items(a.items), a.pedido))
    except ValueError as e:
        sys.exit(str(e))


def agotado(a):
    import pedido_proveedor
    try:
        print(pedido_proveedor.agotado([_items([x])[0] if "=" in x else (x.strip().upper(), None) for x in a.items], a.pedido))
    except ValueError as e:
        sys.exit(str(e))


def por_recibir(a):
    import pedido_proveedor
    try:
        print(pedido_proveedor.resumen_en_camino(a.pedido))
    except ValueError as e:
        sys.exit(str(e))


def recibir(a):
    import pedido_proveedor
    try:
        print(pedido_proveedor.recibir(dict(_items(a.falto)), a.pedido))
    except ValueError as e:
        sys.exit(str(e))


def ubicar(a):
    import pedido_proveedor

    def pares(lista):
        out = []
        for it in lista:
            sku, _, val = it.partition("=")
            if not val.strip():
                raise ValueError(f"«{it}» no vale: usa SKU=VALOR.")
            out.append((sku.strip().upper(), val.strip()))
        return out
    try:
        destinos = []
        for sku, val in pares(a.destinos):
            est, _, cant = val.partition(":")
            if cant and (not cant.isdigit() or int(cant) < 1):
                raise ValueError(f"Cantidad no válida en «{sku}={val}».")
            destinos.append((sku, est, int(cant) if cant else None))
        print(pedido_proveedor.ubicar(destinos, dict(pares(a.vence)), dict(pares(a.marca))))
    except ValueError as e:
        sys.exit(str(e))


def cuenta_zigma_(_a):
    import cuenta_zigma
    print(cuenta_zigma.resumen())


def _asiento_zigma(a):
    import cuenta_zigma
    if os.environ.get("PEDIDO_PROVEEDOR_PRUEBA"):
        sys.exit("(MODO PRUEBA) No se anotó nada.")
    try:
        f = date.fromisoformat(a.fecha) if a.fecha else None
        if a.cmd == "pago-zigma":
            print(cuenta_zigma.pagar(a.monto, f, a.operacion))
        else:
            cuenta_zigma.anotar("compra" if a.monto > 0 else "ajuste", a.monto, a.concepto, f)
            print(f"Anotado: {a.concepto}\n\n" + cuenta_zigma.resumen())
    except ValueError as e:
        sys.exit(f"No se anotó: {e}")


def precios_zigma(a):
    import pedido_proveedor
    try:
        for it in a.cambios:
            tipo, _, m = it.partition("=")
            if not 0 < float(m or 0) < 10000:
                raise ValueError(f"«{it}» no vale: usa TIPO=MONTO.")
            pedido_proveedor.cambiar_precio(tipo.strip(), float(m))
    except ValueError as e:
        sys.exit(str(e))
    for t, m in pedido_proveedor.lista_precios().items():
        print(f"  {t}: S/{m:.2f}")


def motorizado(a):
    import pedido_proveedor
    if not 0 <= a.monto < 1000:
        sys.exit("Monto no válido.")
    try:
        print(pedido_proveedor.anotar_motorizado(a.monto, a.pedido))
    except ValueError as e:
        sys.exit(str(e))


def costo(a):
    import pedido_proveedor
    pares = []
    for it in a.items:
        sku, _, m = it.partition("=")
        try:
            monto = float(m)
        except ValueError:
            monto = 0
        if not 0 < monto < 10000:
            sys.exit(f"«{it}» no vale: usa SKU=MONTO (ej. NL025A=20).")
        pares.append((sku.strip().upper(), monto))
    try:
        print(pedido_proveedor.anotar_costos(pares))
    except ValueError as e:
        sys.exit(str(e))


def vencimientos(a):
    limite = date.today() + timedelta(days=int(a.meses * 30.5))
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT vu.sku, vu.vence, u.nombre AS estante, COALESCE(su.cantidad, 0) AS cant,
                   COALESCE(p.modelo || ' ' || p.nombre, '') AS prod
            FROM vencimiento_ubicacion vu
            JOIN variantes v ON v.sku = vu.sku JOIN productos p ON p.id_producto = v.id_producto
            LEFT JOIN ubicaciones_estandar u ON u.id_ubicacion = vu.id_ubicacion
            LEFT JOIN stock_ubicaciones su ON su.sku = vu.sku AND su.id_ubicacion = vu.id_ubicacion
            WHERE vu.vence IS NOT NULL AND vu.vence <= :l AND COALESCE(su.cantidad, v.stock_interno, 0) > 0
            ORDER BY vu.vence"""), {"l": limite}).fetchall()
    print(f"VENCEN ANTES DE {limite:%d-%m-%Y} ({len(filas)}):")
    for f in filas:
        print(f"  {f.vence:%m-%Y} · {f.sku} · {f.prod} · {f.estante or 'sin estante'} · {f.cant} u."
              + (" · VENCIDO" if f.vence < date.today() else ""))


def main():
    ap = argparse.ArgumentParser(description="Acciones de inventario")
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("stock"); p.add_argument("texto"); p.set_defaults(f=stock)
    sp.add_parser("proveedor").set_defaults(f=proveedor)
    p = sp.add_parser("mapeo"); p.add_argument("texto"); p.set_defaults(f=mapeo)
    p = sp.add_parser("mapear"); p.add_argument("tipo"); p.add_argument("clave"); p.add_argument("sku"); p.set_defaults(f=mapear)
    sp.add_parser("lista-zigma").set_defaults(f=lista_zigma)
    p = sp.add_parser("agregar"); p.add_argument("items", nargs="+"); p.add_argument("--aunque-agotado", action="store_true")
    p.set_defaults(f=lambda a: _cambiar(_items(a.items), "agregar", aunque_agotado=a.aunque_agotado))
    p = sp.add_parser("cantidad"); p.add_argument("items", nargs="+")
    p.set_defaults(f=lambda a: _cambiar(_items(a.items), "cantidad"))
    p = sp.add_parser("quitar"); p.add_argument("skus", nargs="+")
    p.set_defaults(f=lambda a: _cambiar([(x.strip().upper(), 0) for x in a.skus], "quitar"))
    p = sp.add_parser("enviar-zigma"); p.add_argument("--autorizado", required=True); p.set_defaults(f=enviar_zigma)
    p = sp.add_parser("en-camino"); p.add_argument("--pedido", type=int); p.set_defaults(f=en_camino)
    p = sp.add_parser("pedido-zigma"); p.add_argument("--pedido", type=int); p.set_defaults(f=pedido_zigma)
    p = sp.add_parser("ya-pedido"); p.add_argument("items", nargs="+"); p.add_argument("--pedido", type=int); p.set_defaults(f=ya_pedido)
    p = sp.add_parser("agotado"); p.add_argument("items", nargs="+"); p.add_argument("--pedido", type=int); p.set_defaults(f=agotado)
    p = sp.add_parser("costo"); p.add_argument("items", nargs="+"); p.set_defaults(f=costo)
    p = sp.add_parser("por-recibir"); p.add_argument("--pedido", type=int); p.set_defaults(f=por_recibir)
    p = sp.add_parser("recibir"); p.add_argument("--autorizado", required=True); p.add_argument("--pedido", type=int)
    p.add_argument("--falto", nargs="+", default=[]); p.set_defaults(f=recibir)
    p = sp.add_parser("ubicar"); p.add_argument("destinos", nargs="+"); p.add_argument("--vence", nargs="+", default=[])
    p.add_argument("--marca", nargs="+", default=[]); p.set_defaults(f=ubicar)
    sp.add_parser("cuenta-zigma").set_defaults(f=cuenta_zigma_)
    p = sp.add_parser("pago-zigma"); p.add_argument("monto", type=float); p.add_argument("--operacion"); p.add_argument("--fecha")
    p.set_defaults(f=_asiento_zigma)
    p = sp.add_parser("cargo-zigma"); p.add_argument("monto", type=float); p.add_argument("concepto"); p.add_argument("--fecha")
    p.set_defaults(f=_asiento_zigma)
    p = sp.add_parser("precios-zigma"); p.add_argument("cambios", nargs="*"); p.set_defaults(f=precios_zigma)
    p = sp.add_parser("motorizado"); p.add_argument("monto", type=float); p.add_argument("--pedido", type=int)
    p.set_defaults(f=motorizado)
    p = sp.add_parser("vencimientos"); p.add_argument("--meses", type=float, default=6); p.set_defaults(f=vencimientos)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
