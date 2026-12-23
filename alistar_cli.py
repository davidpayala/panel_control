#!/home/panel-control/panel-control/.venv/bin/python
"""
alistar_cli.py — Acciones del grupo «Alistar» para el agente: qué falta alistar y qué ya se alistó.

Es lo ÚNICO que Claude puede ejecutar desde el grupo. Las listas las publica sola alistar.py (cada minuto).
Aquí no se cambia stock, ubicaciones ni ventas: solo la marca de «alistado».

    ./alistar_cli.py pendientes                   # ventas con productos por alistar y los que esperan al proveedor
    ./alistar_cli.py venta N                      # lista completa de la venta: qué está alistado y qué no
    ./alistar_cli.py cliente TEXTO                # números de venta publicados de un cliente
    ./alistar_cli.py alistado N [--solo SKU …] [--menos SKU …]   # marca toda la venta, solo esos SKU, o todo menos esos
    ./alistar_cli.py deshacer N [--solo SKU …]    # quita la marca

Con ALISTAR_PRUEBA=1 las marcas no se guardan.
"""
import argparse
import os
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())

from sqlalchemy import text

from database import engine
import alistar

SQL_LINEAS = """
    SELECT d.id_detalle, d.id_venta, d.sku, d.descripcion, d.cantidad, u.nombre AS ubicacion, va.medida, a.alistado,
           a.id_detalle IS NOT NULL AS publicado, COALESCE(f.estado, '') AS falta, COALESCE(v.anulado, FALSE) AS anulado,
           TRIM(cl.nombre_corto) AS cliente, v.tipo_envio
    FROM DetalleVenta d JOIN Ventas v USING (id_venta) JOIN Clientes cl USING (id_cliente)
    LEFT JOIN alistar_enviado a ON a.id_detalle = d.id_detalle
    LEFT JOIN Ubicaciones_Estandar u ON u.id_ubicacion = d.id_ubicacion
    LEFT JOIN Variantes va ON va.sku = d.sku
    LEFT JOIN preventa_faltantes f ON f.id_detalle = d.id_detalle
    WHERE d.id_venta >= :desde AND COALESCE(f.estado, '') <> 'cancelado' {filtro}
    ORDER BY d.id_venta, u.nombre NULLS LAST, d.id_detalle"""


def lineas(c, filtro="", **k):
    return c.execute(text(SQL_LINEAS.format(filtro=filtro)), {"desde": alistar.DESDE_VENTA, **k}).mappings().fetchall()


def espera(d):
    return d["falta"] in ("por_pedir", "pedido")


def linea(d):
    marca = "⏳" if espera(d) else "✅" if d["alistado"] else "⬜"
    donde = "espera al proveedor" if espera(d) else d["ubicacion"] or "sin ubicación registrada"
    return f"{marca} {d['cantidad']}u {alistar.nombre(d)} [{donde}]" + (f" alistado {d['alistado']:%d/%m %H:%M}" if d["alistado"] else "")


def unidades(ds):
    return sum(d["cantidad"] for d in ds)


def pendientes(_a):
    with engine.connect() as c:
        todas = [d for d in lineas(c) if not d["anulado"]]
    ventas = {}
    for d in todas:
        ventas.setdefault(d["id_venta"], []).append(d)
    hubo = False
    for idv, ds in ventas.items():
        faltan = [d for d in ds if not espera(d) and not d["alistado"]]
        prov = [d for d in ds if espera(d)]
        if not faltan and not prov:
            continue
        hubo = True
        print(f"Venta {idv} — {ds[0]['cliente']} ({ds[0]['tipo_envio']}): por alistar {unidades(faltan)}u, "
              f"espera al proveedor {unidades(prov)}u, alistado {unidades([d for d in ds if d['alistado']])}u")
        for d in faltan:
            print("  " + linea(d))
    if not hubo:
        print("No hay nada por alistar.")


def venta(a):
    with engine.connect() as c:
        ds = lineas(c, "AND d.id_venta = :v", v=a.id)
    if not ds:
        raise ValueError(f"La venta {a.id} no existe o es anterior a la {alistar.DESDE_VENTA} (no se lleva aquí).")
    print(f"Venta {a.id} — {ds[0]['cliente']} ({ds[0]['tipo_envio']})" + (" · ANULADA" if ds[0]["anulado"] else ""))
    for d in ds:
        print(linea(d))


def cliente(a):
    with engine.connect() as c:
        ds = lineas(c, "AND TRANSLATE(LOWER(cl.nombre_corto), 'áéíóúü', 'aeiouu') LIKE "
                       "'%' || TRANSLATE(LOWER(:t), 'áéíóúü', 'aeiouu') || '%'", t=a.texto)
    vistos = {d["id_venta"]: d for d in ds}
    for idv, d in vistos.items():
        print(f"Venta {idv} — {d['cliente']}" + (" · ANULADA" if d["anulado"] else ""))
    if not vistos:
        print("Ninguna venta de ese cliente en el grupo.")


def _elegir(ds, skus, idv):
    pedidos = {s.upper() for s in skus}
    faltan = pedidos - {(d["sku"] or "").upper() for d in ds}
    if faltan:
        raise ValueError(f"En la venta {idv} no hay {', '.join(sorted(faltan))} por marcar. No se cambió nada.")
    return pedidos


def marcar(a, poner):
    if poner and a.solo and a.menos:
        raise ValueError("Usa --solo o --menos, no los dos.")
    with engine.connect() as c:
        with c.begin() as t:
            ds = lineas(c, "AND d.id_venta = :v", v=a.id)
            if not ds:
                raise ValueError(f"La venta {a.id} no existe o es anterior a la {alistar.DESDE_VENTA} (no se lleva aquí).")
            if poner and ds[0]["anulado"]:
                raise ValueError(f"La venta {a.id} está ANULADA: no hay que alistarla. No se cambió nada.")
            sel = [d for d in ds if d["publicado"] and not espera(d) and bool(d["alistado"]) != poner]
            if not sel:
                raise ValueError(f"En la venta {a.id} no hay nada por {'marcar' if poner else 'deshacer'}.")
            if a.solo:
                p = _elegir(sel, a.solo, a.id)
                sel = [d for d in sel if (d["sku"] or "").upper() in p]
            elif poner and a.menos:
                p = _elegir(sel, a.menos, a.id)
                sel = [d for d in sel if (d["sku"] or "").upper() not in p]
            c.execute(text(f"UPDATE alistar_enviado SET alistado = {'NOW()' if poner else 'NULL'} WHERE id_detalle = ANY(:i)"),
                      {"i": [d["id_detalle"] for d in sel]})
            ds = lineas(c, "AND d.id_venta = :v", v=a.id)
            if os.getenv("ALISTAR_PRUEBA") == "1":
                t.rollback()
    faltan = [d for d in ds if not espera(d) and not d["alistado"]]
    prov = [d for d in ds if espera(d)]
    print(f"Venta {a.id} — {ds[0]['cliente']}: {'marcadas como alistadas' if poner else 'desmarcadas'} {unidades(sel)}u.")
    print(f"Quedan por alistar {unidades(faltan)}u; esperan al proveedor {unidades(prov)}u.")
    for d in faltan:
        print("  " + linea(d))
    if not faltan and not prov:
        print("Venta COMPLETA.")


def main():
    ap = argparse.ArgumentParser(description="Acciones del grupo Alistar")
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("pendientes").set_defaults(f=pendientes)
    p = sp.add_parser("venta"); p.add_argument("id", type=int); p.set_defaults(f=venta)
    p = sp.add_parser("cliente"); p.add_argument("texto"); p.set_defaults(f=cliente)
    p = sp.add_parser("alistado"); p.add_argument("id", type=int); p.add_argument("--solo", nargs="+", metavar="SKU")
    p.add_argument("--menos", nargs="+", metavar="SKU"); p.set_defaults(f=lambda a: marcar(a, True))
    p = sp.add_parser("deshacer"); p.add_argument("id", type=int); p.add_argument("--solo", nargs="+", metavar="SKU")
    p.set_defaults(f=lambda a: marcar(a, False))
    a = ap.parse_args()
    alistar.asegurar_tabla()
    try:
        a.f(a)
    except ValueError as e:
        sys.exit(str(e))


if __name__ == "__main__":
    main()
