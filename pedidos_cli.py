#!/home/panel-control/panel-control/.venv/bin/python
"""
pedidos_cli.py — Acciones de pedidos de la web (kmlentes.pe) para el agente del grupo «Pedidos web».

Es lo ÚNICO que Claude puede ejecutar desde el grupo. Los pedidos los registra solos recurrente/pedidos_web.py
(cada 5 min): cliente, venta, stock y mensaje al cliente. Aquí solo se consultan y se corrige su confirmación.

    ./pedidos_cli.py estado [--dias N]        # pedidos recientes: cliente, total, envío, confirmación, venta
    ./pedidos_cli.py pedido ID                # detalle: productos, alertas de stock, respuesta del cliente, estado
    ./pedidos_cli.py ruta ID                  # datos para el courier (como en el aviso de confirmado)
    ./pedidos_cli.py confirmar ID [--nota T]  # el usuario confirmó con el cliente (p. ej. por llamada): pasa a
                                              #   «confirmado» y en la web a «Procesando»
    ./pedidos_cli.py por-aprobar              # pedidos armados del chat que esperan el «conforme» (con su #)
    ./pedidos_cli.py aprobar ID               # «conforme»: crea la venta (si corresponde) y le envía el mensaje al cliente
    ./pedidos_cli.py descartar ID             # no se envía nada (lo atiende una persona)
    ./pedidos_cli.py seguimientos             # «💬 Seguimiento #N» (Interesado en venta sin conversación) por aprobar
    ./pedidos_cli.py seguimiento-enviar ID    # «conforme» a un seguimiento: le envía el mensaje al cliente
    ./pedidos_cli.py seguimiento-descartar ID # no se le envía (lo atiende una persona)
    ./pedidos_cli.py preventas                # preventas (proformas) abiertas, con lo que falta pedir al proveedor
    ./pedidos_cli.py ventas-auto [--dias N]   # ventas y pagos registrados solos con un Yape (preventas convertidas,
                                              #   adelantos, pagos completos) y pagos de clientes sin venta
    ./pedidos_cli.py adelanto                 # clientes en la lista de adelanto (se les pide S/10 antes)
"""
import argparse
import os
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())
sys.path.insert(0, os.path.join(os.getcwd(), "recurrente"))

from sqlalchemy import text

from database import engine

CONF = {"pendiente": "esperando que responda SÍ", "sin_respuesta": "NO RESPONDE (llamar)", "confirmado": "confirmado",
        "revisar": "respondió otra cosa / quiere cancelar: revisar chat", "espera_pago": "espera pago (Yape/transferencia)"}


def _pw():
    import pedidos_web
    return pedidos_web


def estado(a):
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT p.*, c.estado AS estado_cliente FROM pedidos_web p LEFT JOIN clientes c USING (id_cliente)
            WHERE p.fecha_pedido > NOW() - make_interval(days => :d) ORDER BY p.id_pedido DESC"""), {"d": a.dias}).mappings().fetchall()
    if not filas:
        print(f"No hay pedidos web en los últimos {a.dias} días.")
    for p in filas:
        print(f"#{p['id_pedido']} · {p['fecha_pedido']:%d-%m %H:%M} · {p['nombre']} ({p['telefono']}) · S/{p['total']} · {p['envio']} · "
              f"{p['pago']} · " + (f"CERRADO ({'completado' if p['estado_web'] == 'completed' else 'cancelado'} en la web)"
                                   if p['estado_web'] in ('completed', 'cancelled') else
                                   f"confirmación: {CONF.get(p['confirmacion'], p['confirmacion'])}") + f" · venta {p['id_venta'] or '—'} · "
              f"web {p['estado_web'] or '—'} · cliente en panel: {p['estado_cliente'] or '—'}" + (" · ⚠️ alertas de stock" if p["alertas"] else ""))


def pedido(a):
    with engine.connect() as c:
        p = c.execute(text("SELECT p.*, c.estado AS estado_cliente FROM pedidos_web p LEFT JOIN clientes c USING (id_cliente) "
                           "WHERE id_pedido = :i"), {"i": a.id}).mappings().fetchone()
        if not p:
            sys.exit(f"No existe el pedido web #{a.id}.")
        det = c.execute(text("SELECT sku, descripcion, cantidad, subtotal FROM detalleventa WHERE id_venta = :v"),
                        {"v": p["id_venta"]}).fetchall() if p["id_venta"] else []
    for k, v in p.items():
        if v not in (None, ""):
            print(f"{k}: {v}")
    print("PRODUCTOS:")
    for d in det:
        print(f"  {d.cantidad} × {d.sku} {d.descripcion} · S/{d.subtotal}")


def ruta(a):
    with engine.connect() as c:
        print(_pw().ruta_courier(c, a.id) or "Sin datos.")


def confirmar(a):
    pw = _pw()
    with engine.begin() as c:
        p = c.execute(text("SELECT confirmacion FROM pedidos_web WHERE id_pedido = :i"), {"i": a.id}).scalar()
        if p is None:
            sys.exit(f"No existe el pedido web #{a.id}.")
        if p == "confirmado":
            sys.exit("Ya estaba confirmado.")
        c.execute(text("""UPDATE pedidos_web SET confirmacion = 'confirmado', fecha_confirmacion = NOW(),
                          respuesta = COALESCE(respuesta || ' | ', '') || :r WHERE id_pedido = :i"""),
                  {"r": f"confirmado por el usuario en el grupo{': ' + a.nota if a.nota else ''}", "i": a.id})
    web = ""
    try:
        w = pw.woo()
        w.put(f"orders/{a.id}", {"status": "processing"})
        w.post(f"orders/{a.id}/notes", {"note": f"Confirmado con el cliente (panel){': ' + a.nota if a.nota else ''}"})
        with engine.begin() as c:
            c.execute(text("UPDATE pedidos_web SET estado_web = 'processing' WHERE id_pedido = :i"), {"i": a.id})
        web = " En la web quedó «Procesando»."
    except Exception as e:
        web = f" (No se pudo cambiar en la web: {e})"
    print(f"Pedido #{a.id} confirmado (antes: {CONF.get(p, p)}).{web}")
    with engine.connect() as c:
        print("\nDatos para el courier:\n" + (pw.ruta_courier(c, a.id) or ""))


def adelanto(_a):
    with engine.connect() as c:
        for r in c.execute(text("SELECT * FROM lista_adelanto WHERE activo ORDER BY fecha DESC")).mappings():
            print(f"  {r['nombre'] or '—'} · tel {r['telefono'] or '—'} · DNI {r['dni'] or '—'} · {r['motivo'] or ''} · {r['fecha']:%d-%m-%Y}")


def preventas_abiertas(a):
    import preventas as pv
    pv.asegurar_tablas()
    with engine.connect() as c:
        filas = c.execute(text("""SELECT p.*, cl.nombre_corto FROM preventas p JOIN clientes cl USING (id_cliente)
                                  WHERE p.estado = 'abierta' ORDER BY p.creada""")).mappings().fetchall()
        if not filas:
            print("No hay preventas abiertas.")
        for p in filas:
            plan = pv.plan_stock(c, p["id_preventa"])
            items = "; ".join(f"{d['cantidad']}×{d['sku'] or d['descripcion'][:30]}" + (f" (pedir {d['falta']} al proveedor)" if d["falta"] else "")
                              for d in plan)
            print(f"  preventa #{p['id_preventa']} · {p['creada']:%d-%m %H:%M} · {p['nombre_corto'].strip()} · total S/{p['total']}"
                  f" · espera Yape de S/{p['pago_esperado']} · {items}")


def ventas_auto(a):
    import yape_capturas
    yape_capturas.asegurar()
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT 'preventa' AS tipo, p.convertida_en AS cuando, cl.nombre_corto, p.id_venta, p.total AS monto,
                   'preventa #' || p.id_preventa || ' por ' || p.convertida_por AS detalle
            FROM preventas p JOIN clientes cl USING (id_cliente)
            WHERE p.estado = 'convertida' AND p.convertida_por <> 'panel' AND p.convertida_en > NOW() - make_interval(days => :d)
            UNION ALL
            SELECT k.accion, k.procesado, cl.nombre_corto, y.id_venta, y.monto, 'captura del ' || to_char(k.fecha, 'DD-MM HH24:MI')
            FROM yape_capturas k JOIN yape_pagos y ON y.id_wp = k.id_wp LEFT JOIN clientes cl ON cl.id_cliente = k.id_cliente
            WHERE k.accion IN ('adelanto', 'completa', 'falta_venta') AND k.procesado > NOW() - make_interval(days => :d)
            ORDER BY 2"""), {"d": a.dias}).mappings().fetchall()
    if not filas:
        print("Nada registrado solo en ese rango.")
    for f in filas:
        print(f"  {f['cuando']:%d-%m %H:%M} · {f['tipo']} · {(f['nombre_corto'] or '?').strip()} · S/{f['monto']}"
              + (f" · venta {f['id_venta']}" if f["id_venta"] else " · SIN VENTA") + f" · {f['detalle']}")


def por_aprobar(_a):
    import pedido_auto
    pedido_auto.asegurar()
    with engine.connect() as c:
        filas = c.execute(text("""SELECT p.id, p.creado, cl.nombre_corto, p.analisis FROM pedido_auto p JOIN clientes cl USING (id_cliente)
                                  WHERE p.estado = 'por_aprobar' ORDER BY p.id""")).mappings().fetchall()
    if not filas:
        print("No hay pedidos esperando el «conforme».")
    for f in filas:
        plan = (f["analisis"] or {}).get("plan") or {}
        items = "; ".join(f"{i['cantidad']}×{i['descripcion']}" for i in plan.get("items", []))
        print(f"  pedido #{f['id']} · {f['creado']:%d-%m %H:%M} · {f['nombre_corto'].strip()} · {items} · total S/{plan.get('total')}"
              + (" · CON DUDAS" if plan.get("dudas") else "") + (" · al aprobar crea la venta" if plan.get("crear_venta") else ""))


def aprobar(a):
    import pedido_auto
    try:
        print(f"Pedido #{a.id}:\n" + pedido_auto.ejecutar(a.id, por="aprobado en el grupo"))
    except ValueError as e:
        sys.exit(str(e))


def descartar(a):
    import pedido_auto
    print(f"Pedido #{a.id} descartado: no se le envía nada." if pedido_auto.descartar(a.id)
          else f"El pedido #{a.id} no está esperando aprobación.")


def seguimientos(_a):
    import seguimiento_interes as si
    si.asegurar()
    filas = si.por_aprobar()
    if not filas:
        print("No hay seguimientos esperando el «conforme».")
    for f in filas:
        print(f"  seguimiento #{f['id']} · {f['creado']:%d-%m %H:%M} · {(f['nombre_corto'] or '').strip()} · {f['interes']}\n"
              f"    mensaje: {f['mensaje']}")


def seguimiento_enviar(a):
    import seguimiento_interes as si
    try:
        print(si.enviar(a.id, por="aprobado en el grupo"))
    except ValueError as e:
        sys.exit(str(e))


def seguimiento_descartar(a):
    import seguimiento_interes as si
    print(f"Seguimiento #{a.id} descartado: no se le envía nada." if si.descartar(a.id)
          else f"El seguimiento #{a.id} no está esperando aprobación.")


def main():
    ap = argparse.ArgumentParser(description="Acciones de pedidos web")
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("estado"); p.add_argument("--dias", type=int, default=7); p.set_defaults(f=estado)
    p = sp.add_parser("pedido"); p.add_argument("id", type=int); p.set_defaults(f=pedido)
    p = sp.add_parser("ruta"); p.add_argument("id", type=int); p.set_defaults(f=ruta)
    p = sp.add_parser("confirmar"); p.add_argument("id", type=int); p.add_argument("--nota"); p.set_defaults(f=confirmar)
    sp.add_parser("adelanto").set_defaults(f=adelanto)
    sp.add_parser("preventas").set_defaults(f=preventas_abiertas)
    sp.add_parser("por-aprobar").set_defaults(f=por_aprobar)
    p = sp.add_parser("aprobar"); p.add_argument("id", type=int); p.set_defaults(f=aprobar)
    p = sp.add_parser("descartar"); p.add_argument("id", type=int); p.set_defaults(f=descartar)
    sp.add_parser("seguimientos").set_defaults(f=seguimientos)
    p = sp.add_parser("seguimiento-enviar"); p.add_argument("id", type=int); p.set_defaults(f=seguimiento_enviar)
    p = sp.add_parser("seguimiento-descartar"); p.add_argument("id", type=int); p.set_defaults(f=seguimiento_descartar)
    p = sp.add_parser("ventas-auto"); p.add_argument("--dias", type=int, default=7); p.set_defaults(f=ventas_auto)
    a = ap.parse_args()
    sys.argv = [sys.argv[0]]       # pedidos_web lee sys.argv al importarse (--sin-wsp)
    a.f(a)


if __name__ == "__main__":
    main()
