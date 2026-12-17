#!/home/panel-control/panel-control/.venv/bin/python
"""
eservice_cli.py — Acciones de E-service (courier motorizado) para el agente del grupo «Revisión Eservice».

Es lo ÚNICO que Claude puede ejecutar desde el grupo. Nada de aquí escribe en el grupo del motorizado ni a clientes:
el agradecimiento al cliente lo manda eservice.py (cron cada 15 min) cuando una entrega queda «ok».

    ./eservice_cli.py estado                         # saldo, entregas por revisar, últimos cuadres y avisos
    ./eservice_cli.py saldo [--completo]             # cuenta: cuadres, abonos y pagos con el saldo acumulado
    ./eservice_cli.py entregas [--dias N]            # entregas recientes con su venta, cobro, verificación y acción
    ./eservice_cli.py entrega TEXTO                  # detalle de una entrega (teléfono o nombre del cliente)
    ./eservice_cli.py cuadre AAAA-MM-DD              # filas del cuadre de ese día
    ./eservice_cli.py vincular TELEFONO AAAA-MM-DD ID_VENTA   # la entrega es de esa venta
    ./eservice_cli.py entrega-ok TELEFONO AAAA-MM-DD [--nota T]   # el usuario confirma entregada y cobrada
                                                     #   (en ≤15 min: pendiente 0, «Sin empezar» y agradecimiento)
    ./eservice_cli.py sin-accion TELEFONO AAAA-MM-DD [--nota T]   # no tocar esa venta ni escribir al cliente
    ./eservice_cli.py pago MONTO --sentido pagamos|nos_abonan [--fecha AAAA-MM-DD] [--nota T]
                                                     # pago sin captura en el grupo (lo registra a mano)
    ./eservice_cli.py corte SALDO [--fecha AAAA-MM-DDTHH:MM] --nota T   # el usuario confirma el saldo real a una fecha
"""
import argparse
import datetime as dt
import json
import os
import re
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())

from sqlalchemy import text

from database import engine
import eservice as es


def _tel(x):
    d = re.sub(r"\D", "", x or "")
    return d[-9:] if len(d) >= 9 else None


def _entrega(c, tel, dia):
    e = c.execute(text("SELECT * FROM eservice_entregas WHERE telefono = :t AND dia = :d"),
                  {"t": _tel(tel) or tel, "d": dt.date.fromisoformat(dia)}).mappings().fetchone()
    if not e:
        sys.exit(f"No hay entrega de {tel} el {dia}. Usa «entregas» para ver las existentes.")
    return e


def _linea(e):
    return (f"{e['dia']:%d-%m} · {e['cliente']} · tel {e['telefono']} · {e['distrito'] or ''} · ficha {es.soles(e['monto_ficha']) if e['monto_ficha'] is not None else '—'}"
            f" · cobro chat {e['medio_chat'] or '—'} · venta {e['id_venta'] or '—'} (pendiente {e['pendiente_venta'] if e['pendiente_venta'] is not None else '—'})"
            f" · cuadre {e['cuadre_estado'] or '—'}/{e['cuadre_medio'] or '—'}/{e['cuadre_cobrar'] if e['cuadre_cobrar'] is not None else '—'}"
            f" · verificación {e['verificacion'] or '—'}" + (f" ({e['detalle']})" if e['detalle'] else "")
            + f" · acción {e['accion'] or 'ninguna aún'}")


def estado(_a):
    es.asegurar_tablas()
    cfg = es.config()
    movs = es.cuenta()
    s = round(sum(m[2] for m in movs), 2)
    print(f"SALDO: {es.soles(abs(s))} " + ("a tu favor (E-service te debe)" if s > 0.5 else "a favor de E-service (debes pagar)" if s < -0.5 else "(cuadrado)"))
    if cfg.get("corte"):
        print(f"  desde el corte confirmado {cfg['corte']['fecha']} (saldo {cfg['corte']['saldo']})")
    viejas = es.deuda_antigua(movs, cfg["dias_alarma"])
    if viejas:
        print(f"  cuadres a favor con más de {cfg['dias_alarma']} días sin abono: " + ", ".join(f"{f:%d-%m} {es.soles(m)}" for f, m in viejas))
    with engine.connect() as c:
        # sin los intentos fallidos que luego se reprogramaron y entregaron (otra entrega posterior del mismo teléfono)
        rev = c.execute(text("""SELECT * FROM eservice_entregas e WHERE verificacion NOT IN ('ok') AND dia >= CURRENT_DATE - 10
                                AND NOT EXISTS (SELECT 1 FROM eservice_entregas p WHERE p.telefono = e.telefono AND p.dia > e.dia
                                                AND p.verificacion = 'ok')
                                ORDER BY dia DESC""")).mappings().fetchall()
        qs = c.execute(text("SELECT fecha_cuadre, resultado, origen, jsonb_array_length(COALESCE(filas, '[]'::jsonb)) AS n FROM eservice_cuadres "
                            "WHERE vigente ORDER BY fecha_cuadre DESC NULLS LAST LIMIT 5")).fetchall()
        al = c.execute(text("SELECT clave, texto, ultimo_envio, veces FROM eservice_alertas ORDER BY ultimo_envio DESC NULLS LAST LIMIT 8")).fetchall()
    print(f"\nENTREGAS NO «OK» (10 días) ({len(rev)}):")
    for e in rev:
        print("  " + _linea(e))
    print("\nÚLTIMOS CUADRES:")
    for q in qs:
        print(f"  {q.fecha_cuadre} · {q.n} pedidos · resultado {es.soles(q.resultado)} · {q.origen}")
    print("\nÚLTIMOS AVISOS AL GRUPO:")
    for a in al:
        print(f"  {a.ultimo_envio:%d-%m %H:%M} ({a.veces}x) {a.clave}: {a.texto[:160]}")
    print(f"\nAcciones automáticas desde {cfg['desde_acciones']} ({'activas' if cfg.get('acciones') else 'APAGADAS'}). eservice.py corre cada 15 min.")


def saldo(a):
    movs = es.cuenta(a.completo)
    mostrar = movs if a.completo else movs[-40:]
    acumulado = sum(m[2] for m in movs[:len(movs) - len(mostrar)])
    for f, concepto, imp, _ in mostrar:
        acumulado += imp
        print(f"{f:%Y-%m-%d %H:%M}  {concepto:22} {imp:+9.2f}  saldo {acumulado:+9.2f}")
    print(f"SALDO: {acumulado:+.2f}  (positivo = E-service te debe)")


def entregas(a):
    with engine.connect() as c:
        for e in c.execute(text("SELECT * FROM eservice_entregas WHERE dia >= CURRENT_DATE - :n ORDER BY dia DESC, fecha DESC"),
                           {"n": a.dias}).mappings():
            print("  " + _linea(e))


def entrega(a):
    t = _tel(a.texto)
    with engine.connect() as c:
        filas = c.execute(text("SELECT * FROM eservice_entregas WHERE " + ("telefono = :t" if t else "cliente ILIKE :q")
                               + " ORDER BY dia DESC LIMIT 5"), {"t": t, "q": f"%{a.texto}%"}).mappings().fetchall()
    if not filas:
        sys.exit("Sin resultados.")
    for e in filas:
        print(_linea(e))
        print(f"   textos del chat: {(e['textos'] or '')[:400]}")
        print(f"   fotos {len(e['fotos'] or [])} · foto de entrega {'sí' if e['foto_entrega'] else 'no'} · yape {e['yape_id'] or '—'}")


def cuadre(a):
    with engine.connect() as c:
        q = c.execute(text("SELECT * FROM eservice_cuadres WHERE vigente AND fecha_cuadre = :d"),
                      {"d": dt.date.fromisoformat(a.dia)}).mappings().fetchone()
    if not q:
        sys.exit("No hay cuadre vigente ese día.")
    print(f"Cuadre {q['fecha_cuadre']} · resultado {es.soles(q['resultado'])} · {q['origen']}")
    for f in q["filas"] or []:
        print(f"  {f.get('cliente')} · {f.get('numero')} · precio {f.get('precio')} · cobrar {f.get('cobrar')} · {f.get('medio')} · {f.get('estado')}")


def vincular(a):
    with engine.begin() as c:
        e = _entrega(c, a.telefono, a.dia)
        v = c.execute(text(f"SELECT id_venta, id_cliente, {es_pend()} AS pend FROM ventas v WHERE id_venta = :v AND NOT anulado"),
                      {"v": a.id_venta}).mappings().fetchone()
        if not v:
            sys.exit(f"No existe la venta {a.id_venta} (o está anulada).")
        c.execute(text("UPDATE eservice_entregas SET id_venta = :v, id_cliente = :c, pendiente_venta = :p, actualizado = NOW() "
                       "WHERE telefono = :t AND dia = :d"), {"v": v["id_venta"], "c": v["id_cliente"], "p": v["pend"],
                                                            "t": e["telefono"], "d": e["dia"]})
    print(f"Entrega de {e['cliente']} ({e['dia']:%d-%m}) vinculada a la venta {a.id_venta}. Se vuelve a verificar en la próxima revisión.")


def es_pend():
    import guias_shalom
    return guias_shalom.PENDIENTE_SQL


def entrega_ok(a):
    with engine.begin() as c:
        e = _entrega(c, a.telefono, a.dia)
        if e["accion"]:
            sys.exit(f"Esa entrega ya tiene acción: {e['accion']}.")
        if not e["id_cliente"]:
            sys.exit("La entrega no está vinculada a una venta/cliente: primero «vincular».")
        c.execute(text("UPDATE eservice_entregas SET verificacion = 'ok', detalle = :n, actualizado = NOW() WHERE telefono = :t AND dia = :d"),
                  {"n": f"confirmado por el usuario en el grupo{': ' + a.nota if a.nota else ''}", "t": e["telefono"], "d": e["dia"]})
    cfg = es.config()
    if e["dia"] < dt.date.fromisoformat(cfg["desde_acciones"]):
        print(f"Marcada OK. Es anterior a {cfg['desde_acciones']}: no se manda agradecimiento ni se cambia la venta.")
    else:
        print("Marcada OK. En la próxima revisión (≤15 min): pendiente 0, «Sin empezar» y agradecimiento al cliente "
              "(si el pago fue a tu Yape, espera a ver la notificación).")


def sin_accion(a):
    with engine.begin() as c:
        e = _entrega(c, a.telefono, a.dia)
        c.execute(text("UPDATE eservice_entregas SET accion = :n, accion_en = NOW() WHERE telefono = :t AND dia = :d"),
                  {"n": f"omitida por el usuario{': ' + a.nota if a.nota else ''}", "t": e["telefono"], "d": e["dia"]})
    print(f"Listo: no se hará nada automático con la entrega de {e['cliente']} ({e['dia']:%d-%m}).")


def pago(a):
    fecha = dt.datetime.fromisoformat(a.fecha) if a.fecha else dt.datetime.now()
    with engine.begin() as c:
        es.asegurar_tablas()
        nuevo = min(0, c.execute(text("SELECT COALESCE(MIN(id_mensaje), 0) FROM eservice_pagos")).scalar()) - 1
        c.execute(text("""INSERT INTO eservice_pagos (id_mensaje, fecha_msg, sentido, monto, app, datos)
                          VALUES (:i, :f, :s, :m, 'manual', :d)"""),
                  {"i": nuevo, "f": fecha, "s": a.sentido, "m": a.monto,
                   "d": json.dumps({"origen": "grupo Revisión Eservice", "nota": a.nota}, ensure_ascii=False)})
    print(f"Registrado: {'pagamos' if a.sentido == 'pagamos' else 'E-service nos abonó'} {es.soles(a.monto)} el {fecha:%d-%m}. "
          f"Saldo ahora: {es.soles(es.saldo())} (positivo = te deben).")


def corte(a):
    if not a.nota:
        sys.exit("Falta --nota con lo que dijo el usuario.")
    fecha = dt.datetime.fromisoformat(a.fecha) if a.fecha else dt.datetime.now()
    with engine.begin() as c:
        v = c.execute(text("SELECT valor FROM ajustes WHERE clave = 'eservice'")).scalar()
        cfg = json.loads(v) if v else {}
        antes = cfg.get("corte")
        cfg["corte"] = {"fecha": fecha.isoformat(timespec="seconds"), "saldo": a.saldo, "nota": a.nota}
        c.execute(text("INSERT INTO ajustes (clave, valor) VALUES ('eservice', :v) ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor"),
                  {"v": json.dumps(cfg, ensure_ascii=False)})
    print(f"Corte guardado: saldo {a.saldo} al {fecha:%d-%m %H:%M} (antes: {antes}). Saldo actual: {es.soles(es.saldo())}.")


def main():
    ap = argparse.ArgumentParser(description="Acciones E-service")
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("estado").set_defaults(f=estado)
    p = sp.add_parser("saldo"); p.add_argument("--completo", action="store_true"); p.set_defaults(f=saldo)
    p = sp.add_parser("entregas"); p.add_argument("--dias", type=int, default=7); p.set_defaults(f=entregas)
    p = sp.add_parser("entrega"); p.add_argument("texto"); p.set_defaults(f=entrega)
    p = sp.add_parser("cuadre"); p.add_argument("dia"); p.set_defaults(f=cuadre)
    p = sp.add_parser("vincular"); p.add_argument("telefono"); p.add_argument("dia"); p.add_argument("id_venta", type=int)
    p.set_defaults(f=vincular)
    for n, fn in (("entrega-ok", entrega_ok), ("sin-accion", sin_accion)):
        p = sp.add_parser(n); p.add_argument("telefono"); p.add_argument("dia"); p.add_argument("--nota"); p.set_defaults(f=fn)
    p = sp.add_parser("pago"); p.add_argument("monto", type=float); p.add_argument("--sentido", required=True, choices=["pagamos", "nos_abonan"])
    p.add_argument("--fecha"); p.add_argument("--nota"); p.set_defaults(f=pago)
    p = sp.add_parser("corte"); p.add_argument("saldo", type=float); p.add_argument("--fecha"); p.add_argument("--nota")
    p.set_defaults(f=corte)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
