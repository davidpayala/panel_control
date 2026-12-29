#!/home/panel-control/panel-control/.venv/bin/python
"""
yape_cli.py — Pagos Yape (986 203 398) para la revisión automática y el agente del grupo «Revisión Yape».

Es lo ÚNICO que Claude puede ejecutar desde el grupo. Consultas para investigar de dónde viene un Yape y acciones
sobre la revisión (asociar, ignorar, descontar del saldo de la venta).

Consultas:
    ./yape_cli.py pagos [--dias N]                 # Yapes recibidos y cómo quedó su revisión
    ./yape_cli.py pago ID                          # detalle de un Yape
    ./yape_cli.py clientes NOMBRE                  # clientes cuyo nombre coincide con el de Yape («Angel Rey*»)
    ./yape_cli.py ventas --desde F --hasta F [--monto M]   # ventas en ese rango (F = AAAA-MM-DD[THH:MM]) con saldo
    ./yape_cli.py preventas [--dias N]             # preventas (proformas) abiertas esperando pago, con su monto esperado
    ./yape_cli.py chats --desde F --hasta F [--cliente ID]  # mensajes de clientes en ese rango que hablan de pago o
                                                   #   mandan imagen (posible captura del Yape)
    ./yape_cli.py pedidos-web --dias N             # pedidos de la web esperando pago
    ./yape_cli.py eservice --dias N                # entregas E-service «pago a tienda» y abonos de E-service

Acciones:
    ./yape_cli.py asociar ID_YAPE ID_VENTA [--nota T]   # el Yape es de esa venta (solo lo registra)
    ./yape_cli.py convertir-preventa ID_YAPE ID_PREVENTA   # el Yape es el pago de esa preventa: la convierte en venta
                                                   #   (descuenta stock, avisa lo que hay que pedir al proveedor)
    ./yape_cli.py cobrar ID_YAPE                   # descuenta el Yape del saldo pendiente de su venta asociada
    ./yape_cli.py es-otro-pago ID_YAPE             # quedó en duda por parecer repetido y NO lo es: se cuenta y se revisa como los demás
    ./yape_cli.py es-el-mismo ID_YAPE              # quedó en duda y sí es el mismo pago: no se cuenta
    ./yape_cli.py ignorar ID_YAPE [--nota T]       # no es del negocio (personal, familia, otra cosa)
    ./yape_cli.py ignorar-siempre "NOMBRE" [--nota T]   # sus Yapes futuros se ignoran sin avisar (tal como lo muestra
                                                   #   Yape, p. ej. «Angel Rey*»); también marca los ya recibidos
    ./yape_cli.py ignorados                        # nombres que siempre se ignoran
    ./yape_cli.py quitar-ignorado "NOMBRE"         # vuelve a revisarlos
"""
import argparse
import datetime as dt
import os
import re
import sys
import unicodedata

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())

from sqlalchemy import text

from database import engine

PEND = ("COALESCE(CASE WHEN TRIM(v.pendiente_pago::text) ~ '^-?[0-9]+([.][0-9]+)?$' "
        "THEN TRIM(v.pendiente_pago::text)::numeric END, 0)")


def asegurar():
    import yape_pagos
    yape_pagos.asegurar_tablas()
    with engine.begin() as c:
        for col, tipo in (("revision", "TEXT"), ("id_venta", "INTEGER"), ("id_cliente", "INTEGER"), ("revision_nota", "TEXT"),
                          ("revisado", "TIMESTAMP"), ("avisado", "TIMESTAMP"), ("cobrado", "TIMESTAMP")):
            c.execute(text(f"ALTER TABLE yape_pagos ADD COLUMN IF NOT EXISTS {col} {tipo}"))


def _f(s):
    return dt.datetime.fromisoformat(s if "T" in s or " " in s else s + "T00:00:00")


def tokens(s):
    s = unicodedata.normalize("NFKD", str(s or "")).encode("ascii", "ignore").decode().lower()
    return [w for w in re.findall(r"[a-z]{2,}", s)]


def coincide_nombre(nombre_yape, *nombres):
    """Yape enmascara el nombre («Angel Rey*» = nombre + 3 letras del apellido): cada palabra de Yape debe ser el
    comienzo de alguna palabra del nombre del cliente. Devuelve cuántas palabras coinciden (0 = nada)."""
    ty = [t for t in tokens(nombre_yape) if len(t) >= 2]
    tc = [t for n in nombres for t in tokens(n)]
    if not ty or not tc:
        return 0
    n = sum(1 for t in ty if any(c.startswith(t) for c in tc))
    return n if n == len(ty) or n >= 2 else 0


# ------------------------------------------------------------------ consultas
def pagos(a):
    asegurar()
    with engine.connect() as c:
        for p in c.execute(text("""SELECT y.*, cl.nombre_corto FROM yape_pagos y LEFT JOIN clientes cl USING (id_cliente)
                                   WHERE y.es_pago AND y.recibido > NOW() - make_interval(days => :d) ORDER BY y.recibido DESC"""),
                           {"d": a.dias}).mappings():
            print(f"  Yape #{p['id_wp']} · {p['recibido']:%d-%m %H:%M} · {p['nombre']} · S/{p['monto']} · revisión: {p['revision'] or 'pendiente'}"
                  + (f" · venta {p['id_venta']}" if p["id_venta"] else "") + (f" · {p['nombre_corto']}" if p["nombre_corto"] else "")
                  + (f" · {p['uso']}" if p["uso"] else "") + (f" · {p['revision_nota']}" if p["revision_nota"] else "")
                  + (" · descontado del saldo" if p["cobrado"] else "") + f" · llegó por {p['fuentes']}")
        for p in c.execute(text("SELECT * FROM yape_pagos WHERE duda_de IS NOT NULL AND NOT es_pago ORDER BY recibido DESC")).mappings():
            print(f"  EN DUDA (no contado) Yape #{p['id_wp']} · {p['recibido']:%d-%m %H:%M} · {p['nombre']} · S/{p['monto']} · ¿el mismo que #{p['duda_de']}?")


def pago(a):
    asegurar()
    with engine.connect() as c:
        p = c.execute(text("SELECT * FROM yape_pagos WHERE id_wp = :i"), {"i": a.id}).mappings().fetchone()
    if not p:
        sys.exit("No existe ese Yape.")
    for k, v in p.items():
        if v is not None:
            print(f"{k}: {v}")


def clientes(a):
    with engine.connect() as c:
        filas = c.execute(text("""SELECT c.id_cliente, c.nombre, c.apellido, c.nombre_corto, c.estado,
                                         (SELECT MAX(fecha_venta) FROM ventas v WHERE v.id_cliente = c.id_cliente AND NOT v.anulado) AS ult,
                                         (SELECT MAX(fecha) FROM mensajes m WHERE m.id_cliente = c.id_cliente) AS ult_msg
                                  FROM clientes c WHERE c.nombre ILIKE :p OR c.nombre_corto ILIKE :p OR c.apellido ILIKE :p"""),
                          {"p": f"%{(tokens(a.nombre) or [''])[0]}%"}).mappings().fetchall()
    res = [(coincide_nombre(a.nombre, f["nombre"], f["apellido"], f["nombre_corto"]), f) for f in filas]
    res = sorted([r for r in res if r[0]], key=lambda r: (-r[0], -(r[1]["ult_msg"] or dt.datetime.min).timestamp()))
    if not res:
        print("Ningún cliente coincide con ese nombre.")
    for n, f in res[:15]:
        compra = f"última compra {f['ult']:%d-%m-%Y}" if f["ult"] else "sin compras"
        msg = f" · último mensaje {f['ult_msg']:%d-%m %H:%M}" if f["ult_msg"] else ""
        print(f"  cliente {f['id_cliente']} · {f['nombre_corto']} ({f['nombre'] or ''} {f['apellido'] or ''}) · estado {f['estado']} · {compra}{msg}")


def ventas(a):
    with engine.connect() as c:
        filas = c.execute(text(f"""
            SELECT v.id_venta, v.fecha_venta, v.total_venta, {PEND} AS pend, v.tipo_envio, c.id_cliente, c.nombre_corto, c.nombre, c.apellido,
                   (SELECT STRING_AGG(y.id_wp::text, ',') FROM yape_pagos y WHERE y.id_venta = v.id_venta) AS yapes
            FROM ventas v JOIN clientes c USING (id_cliente)
            WHERE NOT v.anulado AND v.fecha_venta BETWEEN :d AND :h
              AND (CAST(:m AS numeric) IS NULL OR ABS(v.total_venta - :m) < 0.01 OR ABS({PEND} - :m) < 0.01)
            ORDER BY v.fecha_venta"""), {"d": _f(a.desde), "h": _f(a.hasta), "m": a.monto}).mappings().fetchall()
    if not filas:
        print("Sin ventas en ese rango" + (f" por S/{a.monto}" if a.monto else "") + ".")
    for v in filas:
        print(f"  venta {v['id_venta']} · {v['fecha_venta']:%d-%m %H:%M} · {v['nombre_corto']} (cliente {v['id_cliente']}) · total S/{v['total_venta']}"
              f" · saldo pendiente S/{v['pend']} · {v['tipo_envio']}" + (f" · Yapes ya asociados: {v['yapes']}" if v["yapes"] else ""))


def chats(a):
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT m.fecha, m.id_cliente, c.nombre_corto, m.telefono, m.session_name, m.contenido, (m.archivo_data IS NOT NULL) AS archivo
            FROM mensajes m LEFT JOIN clientes c USING (id_cliente)
            WHERE m.tipo = 'ENTRANTE' AND m.fecha BETWEEN :d AND :h AND (CAST(:cl AS integer) IS NULL OR m.id_cliente = :cl)
              AND (m.archivo_data IS NOT NULL OR m.contenido ~* '(yape|yapé|pag|plin|transfer|deposit|abon|captura|listo|ya est)'
                   OR CAST(:cl AS integer) IS NOT NULL)
            ORDER BY m.fecha LIMIT 80"""), {"d": _f(a.desde), "h": _f(a.hasta), "cl": a.cliente}).mappings().fetchall()
    if not filas:
        print("Sin mensajes de pago ni imágenes de clientes en ese rango.")
    for m in filas:
        t = (m["contenido"] or "").replace("\n", " ")[:140]
        print(f"  {m['fecha']:%d-%m %H:%M} · {m['nombre_corto'] or m['telefono']} (cliente {m['id_cliente']}, {'KM' if m['session_name'] == 'principal' else 'LENTES'})"
              f" · {'[imagen] ' if m['archivo'] else ''}{t}")


def preventas_abiertas(a):
    import preventas as pv
    pv.asegurar_tablas()
    with engine.connect() as c:
        filas = c.execute(text("""SELECT p.*, cl.nombre_corto, cl.nombre, cl.apellido FROM preventas p JOIN clientes cl USING (id_cliente)
                                  WHERE p.estado = 'abierta' AND p.creada > NOW() - make_interval(days => :d) ORDER BY p.creada"""),
                          {"d": a.dias}).mappings().fetchall()
        if not filas:
            print("No hay preventas abiertas en ese rango.")
        for p in filas:
            plan = pv.plan_stock(c, p["id_preventa"])
            items = "; ".join(f"{d['cantidad']}×{d['sku'] or d['descripcion'][:30]}" + (f" (faltan {d['falta']})" if d["falta"] else "")
                              for d in plan)
            print(f"  preventa #{p['id_preventa']} · {p['creada']:%d-%m %H:%M} · {p['nombre_corto']} ({p['nombre'] or ''} {p['apellido'] or ''},"
                  f" cliente {p['id_cliente']}) · total S/{p['total']} · pago esperado S/{p['pago_esperado']} · {items}")


def convertir_preventa(a):
    import preventas as pv
    try:
        r = pv.convertir_con_yape(a.id_preventa, a.id_yape, por="grupo Yape")
    except ValueError as e:
        sys.exit(str(e))
    print(f"Preventa #{a.id_preventa} convertida en la venta {r['id_venta']} con el Yape #{a.id_yape}. "
          f"Saldo pendiente S/{r['pendiente']:.2f}.")
    if r["faltantes"]:
        print(pv.texto_aviso_faltantes(r["faltantes"]) + "\n(avisado también en el grupo «Inventario - Compras»)")


def pedidos_web(a):
    with engine.connect() as c:
        for p in c.execute(text("""SELECT * FROM pedidos_web WHERE fecha_pedido > NOW() - make_interval(days => :d)
                                   AND COALESCE(estado_web, '') NOT IN ('completed', 'cancelled') ORDER BY id_pedido DESC"""),
                           {"d": a.dias}).mappings():
            print(f"  pedido web #{p['id_pedido']} · {p['fecha_pedido']:%d-%m %H:%M} · {p['nombre']} · S/{p['total']} · {p['pago']} · "
                  f"{p['confirmacion']} · venta {p['id_venta']}")


def eservice(a):
    with engine.connect() as c:
        for e in c.execute(text("""SELECT * FROM eservice_entregas WHERE dia >= CURRENT_DATE - :d AND
                                   (medio_chat IN ('tienda', 'mixto') OR cuadre_medio ILIKE '%prove%' OR cuadre_medio ILIKE '%tienda%')
                                   ORDER BY dia DESC"""), {"d": a.dias}).mappings():
            print(f"  entrega {e['dia']:%d-%m} · {e['cliente']} · ficha S/{e['monto_ficha']} · {e['medio_chat']} · venta {e['id_venta']} · Yape {e['yape_id'] or 'sin confirmar'}")
        for p in c.execute(text("""SELECT * FROM eservice_pagos WHERE sentido = 'nos_abonan' AND duplicado_de IS NULL
                                   AND fecha_msg > NOW() - make_interval(days => :d) ORDER BY fecha_msg DESC"""), {"d": a.dias}).mappings():
            print(f"  abono E-service {p['fecha_msg']:%d-%m %H:%M} · S/{p['monto']} · Yape {p['yape_id'] or 'sin confirmar'}")


# ------------------------------------------------------------------ acciones
def marcar(id_wp, revision, nota, id_venta=None, id_cliente=None):
    asegurar()
    with engine.begin() as c:
        n = c.execute(text("""UPDATE yape_pagos SET revision = :r, revision_nota = :n, id_venta = :v,
                              id_cliente = COALESCE(:c, (SELECT id_cliente FROM ventas WHERE id_venta = :v), id_cliente), revisado = NOW()
                              WHERE id_wp = :i"""), {"r": revision, "n": nota, "v": id_venta, "c": id_cliente, "i": id_wp}).rowcount
    return n


def asociar(a):
    with engine.connect() as c:
        v = c.execute(text(f"SELECT v.id_venta, {PEND} AS pend, c.nombre_corto FROM ventas v JOIN clientes c USING (id_cliente) "
                           "WHERE v.id_venta = :v AND NOT v.anulado"), {"v": a.id_venta}).mappings().fetchone()
    if not v:
        sys.exit(f"No existe la venta {a.id_venta} (o está anulada).")
    if not marcar(a.id_yape, "venta", f"asociado por el usuario{': ' + a.nota if a.nota else ''}", a.id_venta):
        sys.exit("No existe ese Yape.")
    print(f"Yape #{a.id_yape} asociado a la venta {a.id_venta} de {v['nombre_corto']} (saldo pendiente S/{v['pend']}). "
          "Para descontarlo del saldo: «cobrar».")


def cobrar(a):
    asegurar()
    with engine.begin() as c:
        p = c.execute(text("SELECT * FROM yape_pagos WHERE id_wp = :i"), {"i": a.id_yape}).mappings().fetchone()
        if not p or not p["id_venta"]:
            sys.exit("Ese Yape no está asociado a una venta.")
        if p["cobrado"]:
            sys.exit("Ese Yape ya se descontó del saldo.")
        pend = c.execute(text(f"SELECT {PEND} FROM ventas v WHERE id_venta = :v"), {"v": p["id_venta"]}).scalar()
        nuevo = max(float(pend or 0) - float(p["monto"]), 0)
        c.execute(text("UPDATE ventas SET pendiente_pago = :n WHERE id_venta = :v"), {"n": str(round(nuevo, 2)), "v": p["id_venta"]})
        c.execute(text("UPDATE yape_pagos SET cobrado = NOW() WHERE id_wp = :i"), {"i": a.id_yape})
        c.execute(text("UPDATE sync_estado SET version = version + 1 WHERE id = 1"))
    print(f"Venta {p['id_venta']}: saldo pendiente S/{pend} → S/{nuevo:.2f}.")


def resolver_duda(a):
    asegurar()
    otro = a.cmd == "es-otro-pago"
    with engine.begin() as c:
        o = c.execute(text("SELECT duda_de FROM yape_pagos WHERE id_wp = :i AND NOT es_pago FOR UPDATE"), {"i": a.id_yape}).scalar()
        if not o:
            sys.exit("Ese Yape no está en duda (míralo con «pago»).")
        c.execute(text("""UPDATE yape_pagos SET es_pago = TRUE, duda_de = NULL, avisado = NULL, revision = NULL WHERE id_wp = :i""" if otro else
                       """UPDATE yape_pagos SET duplicado_de = duda_de, duda_de = NULL WHERE id_wp = :i"""), {"i": a.id_yape})
    print(f"Yape #{a.id_yape}: " + ("es un pago distinto; se revisará en unos minutos." if otro else f"es el mismo que #{o}; no se cuenta."))


def ignorar(a):
    if not marcar(a.id_yape, "ajeno", f"no es del negocio{': ' + a.nota if a.nota else ''} (usuario)"):
        sys.exit("No existe ese Yape.")
    print(f"Yape #{a.id_yape} marcado como ajeno al negocio: se ignora.")


def _norm(n):
    return " ".join(tokens(n))


def asegurar_ignorados():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS yape_ignorar (
            nombre TEXT PRIMARY KEY, nota TEXT, creado TIMESTAMP DEFAULT NOW())"""))


def es_ignorado(nombre):
    """Devuelve la nota si el nombre está en la lista de «siempre ignorar» (comparado sin tildes, mayúsculas ni *)."""
    asegurar_ignorados()
    with engine.connect() as c:
        for n, nota in c.execute(text("SELECT nombre, nota FROM yape_ignorar")):
            if _norm(n) == _norm(nombre):
                return nota or "en la lista de ignorados"
    return None


def ignorar_siempre(a):
    asegurar_ignorados()
    asegurar()
    with engine.begin() as c:
        c.execute(text("INSERT INTO yape_ignorar (nombre, nota) VALUES (:n, :o) ON CONFLICT (nombre) DO UPDATE SET nota = EXCLUDED.nota"),
                  {"n": a.nombre.strip(), "o": a.nota or "pedido del usuario"})
        ids = [r[0] for r in c.execute(text("SELECT id_wp, nombre FROM yape_pagos WHERE es_pago")) if _norm(r[1]) == _norm(a.nombre)]
        for i in ids:
            c.execute(text("""UPDATE yape_pagos SET revision = 'ajeno', revisado = NOW(), avisado = COALESCE(avisado, NOW()),
                              revision_nota = :n WHERE id_wp = :i"""), {"n": f"siempre se ignora ({a.nota or 'pedido del usuario'})", "i": i})
    print(f"«{a.nombre}» se ignorará siempre, sin avisar." + (f" Marcados como ajenos: {', '.join('#' + str(i) for i in ids)}." if ids else ""))


def ignorados(_a):
    asegurar_ignorados()
    with engine.connect() as c:
        filas = c.execute(text("SELECT * FROM yape_ignorar ORDER BY creado")).fetchall()
    print("\n".join(f"  {f.nombre} · {f.nota or ''} · desde {f.creado:%d-%m-%Y}" for f in filas) or "La lista está vacía.")


def quitar_ignorado(a):
    asegurar_ignorados()
    with engine.begin() as c:
        n = c.execute(text("DELETE FROM yape_ignorar WHERE nombre = :n"), {"n": a.nombre.strip()}).rowcount
    print(f"«{a.nombre}» ya no se ignora." if n else "No estaba en la lista (usa «ignorados» para ver el nombre exacto).")


def main():
    ap = argparse.ArgumentParser(description="Pagos Yape")
    sp = ap.add_subparsers(dest="cmd", required=True)
    p = sp.add_parser("pagos"); p.add_argument("--dias", type=int, default=3); p.set_defaults(f=pagos)
    p = sp.add_parser("pago"); p.add_argument("id", type=int); p.set_defaults(f=pago)
    p = sp.add_parser("clientes"); p.add_argument("nombre"); p.set_defaults(f=clientes)
    p = sp.add_parser("ventas"); p.add_argument("--desde", required=True); p.add_argument("--hasta", required=True)
    p.add_argument("--monto", type=float); p.set_defaults(f=ventas)
    p = sp.add_parser("chats"); p.add_argument("--desde", required=True); p.add_argument("--hasta", required=True)
    p.add_argument("--cliente", type=int); p.set_defaults(f=chats)
    p = sp.add_parser("preventas"); p.add_argument("--dias", type=int, default=30); p.set_defaults(f=preventas_abiertas)
    p = sp.add_parser("convertir-preventa"); p.add_argument("id_yape", type=int); p.add_argument("id_preventa", type=int)
    p.set_defaults(f=convertir_preventa)
    p = sp.add_parser("pedidos-web"); p.add_argument("--dias", type=int, default=7); p.set_defaults(f=pedidos_web)
    p = sp.add_parser("eservice"); p.add_argument("--dias", type=int, default=3); p.set_defaults(f=eservice)
    p = sp.add_parser("asociar"); p.add_argument("id_yape", type=int); p.add_argument("id_venta", type=int); p.add_argument("--nota")
    p.set_defaults(f=asociar)
    p = sp.add_parser("cobrar"); p.add_argument("id_yape", type=int); p.set_defaults(f=cobrar)
    for cmd in ("es-otro-pago", "es-el-mismo"):
        p = sp.add_parser(cmd); p.add_argument("id_yape", type=int); p.set_defaults(f=resolver_duda)
    p = sp.add_parser("ignorar"); p.add_argument("id_yape", type=int); p.add_argument("--nota"); p.set_defaults(f=ignorar)
    p = sp.add_parser("ignorar-siempre"); p.add_argument("nombre"); p.add_argument("--nota"); p.set_defaults(f=ignorar_siempre)
    sp.add_parser("ignorados").set_defaults(f=ignorados)
    p = sp.add_parser("quitar-ignorado"); p.add_argument("nombre"); p.set_defaults(f=quitar_ignorado)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
