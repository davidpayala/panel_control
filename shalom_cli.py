#!/home/panel-control/panel-control/.venv/bin/python
"""
shalom_cli.py — Acciones de Shalom para el agente del grupo «Seguimiento shalom» (agente_grupos.py).

Es lo ÚNICO que Claude puede ejecutar desde el grupo: consultas y correcciones de guías, registros,
rastreo y agencias. Cada comando imprime un resumen corto en texto.

    ./shalom_cli.py estado
    ./shalom_cli.py guia ID
    ./shalom_cli.py ventas-sin-guia
    ./shalom_cli.py buscar TEXTO
    ./shalom_cli.py enviar-guia ID_GUIA ID_VENTA [--nro N] [--codigo C]
    ./shalom_cli.py corregir-guia ID_GUIA [--nro N] [--codigo C]
    ./shalom_cli.py releer-guia ID_GUIA
    ./shalom_cli.py descartar-guia ID_GUIA
    ./shalom_cli.py pagado ID_GUIA|NRO_ORDEN
    ./shalom_cli.py plan ID_VENTA [--caja C] [--cobro M] [--aereo si|no] [--destino AGENCIA] [--origen AGENCIA]
    ./shalom_cli.py registrar ID_VENTA [mismas opciones que plan]
    ./shalom_cli.py rastrear NRO CODIGO
    ./shalom_cli.py cambiar-codigo NRO_VIEJO NRO_NUEVO CODIGO_NUEVO
    ./shalom_cli.py agencias TEXTO
    ./shalom_cli.py agencia-cliente ID_CLIENTE "AGENCIA EXACTA"
"""
import argparse
import json
import os
import sys

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())

from sqlalchemy import text

from database import engine
import guias_shalom

PEND = guias_shalom.PENDIENTE_SQL


def _m(x):
    return guias_shalom._monto(x)


def _f(d):
    return f"{d:%d/%m %H:%M}" if d else "—"


# ------------------------------------------------------------------ consultas
def estado(_a):
    import rastreo_shalom
    import shalom_registro as sr
    guias_shalom.asegurar_tabla()
    sr.asegurar_tablas()
    rastreo_shalom.asegurar_tabla()
    with engine.connect() as c:
        rev = c.execute(text("""SELECT g.id, g.nro_orden, g.codigo, g.motivo, g.datos, g.creado, c.nombre_corto
                                FROM guias_agencia g LEFT JOIN clientes c USING (id_cliente)
                                WHERE g.estado IN ('revisar', 'pendiente') ORDER BY g.id""")).mappings().fetchall()
        env = c.execute(text("""SELECT g.id, g.nro_orden, g.codigo, g.enviado, g.monto_cobro, g.pagado_shalom, c.nombre_corto
                                FROM guias_agencia g LEFT JOIN clientes c USING (id_cliente)
                                WHERE g.estado = 'enviada' AND (g.enviado > NOW() - INTERVAL '3 days' OR NOT g.pagado_shalom)
                                ORDER BY g.enviado DESC""")).mappings().fetchall()
        porreg = c.execute(text("""
            SELECT v.id_venta, v.fecha_venta, c.nombre_corto, c.estado,
                   (SELECT r.estado || ' · ' || COALESCE(r.detalle, '') FROM shalom_registros r WHERE r.id_venta = v.id_venta
                    ORDER BY r.id DESC LIMIT 1) AS ultimo
            FROM ventas v JOIN clientes c ON c.id_cliente = v.id_cliente
            JOIN etapascliente e ON LOWER(TRIM(e.subgrupo)) = LOWER(TRIM(c.estado)) AND e.grupo ILIKE 'etapa 2'
            WHERE v.anulado = FALSE AND v.tipo_envio ILIKE 'agencia%' AND v.fecha_venta >= NOW() - INTERVAL '10 days'
              AND v.id_venta = (SELECT MAX(v2.id_venta) FROM ventas v2 WHERE v2.id_cliente = v.id_cliente AND v2.anulado = FALSE)
              AND EXISTS (SELECT 1 FROM direcciones d WHERE d.id_cliente = v.id_cliente AND d.activo
                          AND COALESCE(d.agencia_nombre, '') ILIKE '%shalom%')
              AND NOT EXISTS (SELECT 1 FROM shalom_registros r WHERE r.id_venta = v.id_venta
                              AND r.estado IN ('registrado', 'omitido', 'prueba'))
            ORDER BY v.id_venta""")).mappings().fetchall()
        regs = c.execute(text("""SELECT r.id_venta, r.estado, r.nro_orden, r.codigo, r.monto_envio, r.actualizado, c.nombre_corto
                                 FROM shalom_registros r JOIN ventas v USING (id_venta) JOIN clientes c ON c.id_cliente = v.id_cliente
                                 WHERE r.actualizado > NOW() - INTERVAL '2 days' ORDER BY r.id DESC LIMIT 15""")).mappings().fetchall()
        ras = c.execute(text("""SELECT r.nro_orden, r.codigo, r.estado, r.desde, r.aviso_destino, r.pago_estado, r.pago_monto,
                                       r.actualizado, c.nombre_corto
                                FROM shalom_rastreo r LEFT JOIN clientes c ON c.id_cliente = r.id_cliente
                                WHERE r.agradecido IS NULL ORDER BY r.creado DESC""")).mappings().fetchall()
    print(f"GUÍAS POR REVISAR / LEYÉNDOSE ({len(rev)}):")
    for g in rev:
        d = g["datos"] or {}
        print(f"  guía #{g['id']} · N° {g['nro_orden'] or '?'} · código {g['codigo'] or '?'} · {g['nombre_corto'] or 'sin venta'} · "
              f"destinatario {d.get('destinatario_nombre') or '?'} DNI {d.get('destinatario_dni') or '?'} tel {d.get('destinatario_telefono') or '?'}"
              f" · motivo: {g['motivo'] or 'leyéndose'}")
    print(f"\nGUÍAS ENVIADAS (3 días o sin pagar en Shalom) ({len(env)}):")
    for g in env:
        print(f"  guía #{g['id']} · {g['nombre_corto']} · N° {g['nro_orden']} · código {g['codigo']} · enviada {_f(g['enviado'])}"
              f"{' · contraentrega S/' + _m(g['monto_cobro']) if float(g['monto_cobro'] or 0) > 0 else ''}"
              f" · {'pagado en Shalom' if g['pagado_shalom'] else 'envío SIN marcar pagado'}")
    print(f"\nVENTAS POR REGISTRAR EN SHALOM ({len(porreg)}):")
    for v in porreg:
        print(f"  venta {v['id_venta']} · {v['nombre_corto']} · {v['fecha_venta']:%d/%m} · estado {v['estado']}"
              + (f" · último intento: {v['ultimo'][:150]}" if v['ultimo'] else ""))
    print(f"\nREGISTROS RECIENTES ({len(regs)}):")
    for r in regs:
        print(f"  venta {r['id_venta']} · {r['nombre_corto']} · {r['estado']} · N° {r['nro_orden'] or '—'} · código {r['codigo'] or '—'}"
              f"{' · envío S/' + format(float(r['monto_envio']), '.2f') if r['monto_envio'] is not None else ''} · {_f(r['actualizado'])}")
    print(f"\nENVÍOS EN SEGUIMIENTO ({len(ras)}):")
    for r in ras:
        pago = {"pagado": "pagado", "pendiente": f"SIN PAGAR{' S/' + format(float(r['pago_monto']), '.2f') if r['pago_monto'] is not None else ''}"}.get(r['pago_estado'] or '', 'pago ?')
        print(f"  {r['nombre_corto'] or '—'} · N° {r['nro_orden']} · código {r['codigo']} · {r['estado'] or 'sin revisar'}"
              f"{' (' + r['desde'] + ')' if r['desde'] else ''} · {pago}"
              f"{' · avisado de llegada ' + _f(r['aviso_destino']) if r['aviso_destino'] else ''} · revisado {_f(r['actualizado'])}")


def guia(a):
    with engine.connect() as c:
        g = c.execute(text("""SELECT g.*, c.nombre_corto FROM guias_agencia g LEFT JOIN clientes c USING (id_cliente)
                              WHERE g.id = :i"""), {"i": a.id}).mappings().fetchone()
    if not g:
        sys.exit(f"No existe la guía #{a.id}")
    print(json.dumps({k: v for k, v in dict(g).items()}, ensure_ascii=False, indent=1, default=str))


def ventas_sin_guia(_a):
    with engine.connect() as c:
        vs = guias_shalom.ventas_sin_guia(c)
    if not vs:
        print("No hay ventas por agencia sin guía.")
    for v in vs:
        print(f"  venta {v['id_venta']} · {v['nombre_corto']} (cliente {v['id_cliente']}) · {v['fecha_venta']:%d/%m} · "
              f"clave {v['clave_seguridad'] or '—'}{' · cobrar S/' + _m(v['pendiente']) if float(v['pendiente'] or 0) > 0 else ''}")


def buscar(a):
    q = f"%{a.texto.strip()}%"
    dig = "".join(ch for ch in a.texto if ch.isdigit())
    with engine.connect() as c:
        cls = c.execute(text("""
            SELECT DISTINCT c.id_cliente, c.nombre_corto, c.estado FROM clientes c
            LEFT JOIN telefonoscliente t ON t.id_cliente = c.id_cliente
            LEFT JOIN direcciones d ON d.id_cliente = c.id_cliente AND d.activo
            WHERE c.nombre_corto ILIKE :q OR c.nombre ILIKE :q OR c.apellido ILIKE :q OR d.nombre_receptor ILIKE :q
               OR (:dig <> '' AND length(:dig) >= 6 AND (t.telefono LIKE '%' || :dig || '%' OR c.dni = :dig
                   OR regexp_replace(COALESCE(d.dni_receptor, ''), '\\D', '', 'g') = :dig
                   OR regexp_replace(COALESCE(d.telefono_receptor, ''), '\\D', '', 'g') LIKE '%' || :dig || '%'))
            LIMIT 8"""), {"q": q, "dig": dig}).mappings().fetchall()
        if not cls:
            print("Sin resultados.")
        for cl in cls:
            print(f"cliente {cl['id_cliente']} · {cl['nombre_corto']} · estado {cl['estado']}")
            for d in c.execute(text("""SELECT id_direccion, tipo_envio, agencia_nombre, sede_entrega, shalom_destino, nombre_receptor,
                                              dni_receptor, telefono_receptor FROM direcciones WHERE id_cliente = :i AND activo"""),
                               {"i": cl["id_cliente"]}).mappings():
                print(f"   dirección {d['id_direccion']} · {d['tipo_envio']} · {d['agencia_nombre'] or ''} · escribió «{d['sede_entrega'] or ''}» · "
                      f"agencia Shalom guardada: {d['shalom_destino'] or '—'} · recibe {d['nombre_receptor'] or '?'} DNI {d['dni_receptor'] or '?'} tel {d['telefono_receptor'] or '?'}")
            for v in c.execute(text(f"""SELECT v.id_venta, v.fecha_venta, v.tipo_envio, v.total_venta, v.clave_seguridad, {PEND} AS pendiente,
                                              (SELECT g.id || ' ' || g.estado FROM guias_agencia g WHERE g.id_venta = v.id_venta ORDER BY g.id DESC LIMIT 1) AS guia,
                                              (SELECT r.estado || ' N° ' || COALESCE(r.nro_orden, '—') FROM shalom_registros r WHERE r.id_venta = v.id_venta ORDER BY r.id DESC LIMIT 1) AS reg
                                       FROM ventas v WHERE v.id_cliente = :i AND NOT v.anulado ORDER BY v.id_venta DESC LIMIT 3"""),
                               {"i": cl["id_cliente"]}).mappings():
                print(f"   venta {v['id_venta']} · {v['fecha_venta']:%d/%m/%Y} · {v['tipo_envio']} · total S/{_m(v['total_venta'])} · "
                      f"pendiente S/{_m(v['pendiente'])} · clave {v['clave_seguridad'] or '—'} · guía {v['guia'] or '—'} · registro {v['reg'] or '—'}")


# ------------------------------------------------------------------ guías
def _set_nro_codigo(id_guia, nro, codigo):
    campos = {}
    if nro:
        campos["nro_orden"] = "".join(ch for ch in nro if ch.isdigit())
    if codigo:
        campos["codigo"] = "".join(ch for ch in codigo if ch.isalnum()).upper()
    if campos:
        with engine.begin() as c:
            c.execute(text("UPDATE guias_agencia SET " + ", ".join(f"{k} = :{k}" for k in campos) + " WHERE id = :i"),
                      {**campos, "i": id_guia})
    return campos


def enviar_guia(a):
    with engine.connect() as c:
        est = c.execute(text("SELECT estado FROM guias_agencia WHERE id = :i"), {"i": a.id_guia}).scalar()
    if est is None:
        sys.exit(f"No existe la guía #{a.id_guia}")
    if est == "enviada" and not a.reenviar:
        sys.exit(f"La guía #{a.id_guia} ya fue enviada al cliente (usa --reenviar solo si te lo piden expresamente).")
    _set_nro_codigo(a.id_guia, a.nro, a.codigo)
    print(guias_shalom.enviar_guia(a.id_guia, a.id_venta))


def corregir_guia(a):
    campos = _set_nro_codigo(a.id_guia, a.nro, a.codigo)
    print(f"Guía #{a.id_guia} corregida: {campos}" if campos else "Nada que corregir.")


def releer_guia(a):
    with engine.begin() as c:
        n = c.execute(text("UPDATE guias_agencia SET estado = 'pendiente', intentos = 0 WHERE id = :i AND estado <> 'enviada'"),
                      {"i": a.id_guia}).rowcount
    print("Se volverá a leer en el próximo minuto." if n else "No se puede (no existe o ya se envió).")


def descartar_guia(a):
    with engine.begin() as c:
        n = c.execute(text("UPDATE guias_agencia SET estado = 'descartada' WHERE id = :i AND estado <> 'enviada'"),
                      {"i": a.id_guia}).rowcount
    print(f"Guía #{a.id_guia} descartada." if n else "No se puede (no existe o ya se envió).")


def pagado(a):
    with engine.begin() as c:
        n = c.execute(text("UPDATE guias_agencia SET pagado_shalom = TRUE WHERE id::text = :x OR nro_orden = :x"), {"x": a.ref}).rowcount
        n2 = c.execute(text("UPDATE shalom_rastreo SET pago_estado = 'pagado', pago_fecha = NOW() WHERE nro_orden = :x"), {"x": a.ref}).rowcount
    print(f"Marcado como pagado en Shalom (guías: {n}, seguimiento: {n2}).")


# ------------------------------------------------------------------ registro
def _opciones(a):
    import shalom_registro as sr
    op = {}
    if a.caja:
        cajas = [c for c in sr.CAJAS if a.caja.lower() in c.lower()] if hasattr(sr, "CAJAS") else [a.caja]
        op["caja"] = cajas[0] if cajas else a.caja
    if a.cobro is not None:
        op["cobro"] = float(a.cobro)
    if a.aereo:
        op["aereo"] = a.aereo.lower() in ("si", "sí", "1", "true")
    for k in ("destino", "origen"):
        v = getattr(a, k)
        if v:
            nombres = [t["nombre"] for t in sr.terminales(origen=(k == "origen"))]
            if v not in nombres:
                sug = [n for _, n in sr.sugerir_destinos(v, sr.terminales(origen=(k == "origen")), n=5)]
                sys.exit(f"La agencia «{v}» no es un nombre exacto. Parecidas: {sug}")
            op[k] = v
    return op


def plan(a):
    import shalom_registro as sr
    with engine.connect() as c:
        pl = sr.plan(c, a.id_venta, _opciones(a) or None)
    print(json.dumps(pl, ensure_ascii=False, indent=1, default=str))


def registrar(a):
    import shalom_registro as sr
    r = sr.registrar_venta(a.id_venta, opciones=_opciones(a) or None)
    print(json.dumps(r, ensure_ascii=False, default=str))


# ------------------------------------------------------------------ rastreo y agencias
def rastrear(a):
    import rastreo_shalom as rs
    if os.path.isdir(rs.LIBS_EXTRA):
        os.environ["LD_LIBRARY_PATH"] = rs.LIBS_EXTRA
    from playwright.sync_api import sync_playwright
    with sync_playwright() as pw:
        rz = rs.Rastreador(pw)
        try:
            print(rz.consultar(a.nro, a.codigo))
        finally:
            rz.cerrar()


def cambiar_codigo(a):
    import rastreo_shalom as rs
    rs.asegurar_tabla()
    res = rs.actualizar_codigo(a.nro_viejo, a.nro_nuevo, a.codigo_nuevo)
    if res and res[0] == "error":
        print(f"NO se guardó: Shalom no reconoce N° {a.nro_nuevo} / código {a.codigo_nuevo} ({res[1]})")
    else:
        print(f"Código actualizado. Shalom dice: {res}")


def agencias(a):
    import shalom_registro as sr
    for p, n in sr.sugerir_destinos(a.texto, sr.terminales(), n=8):
        print(f"  {n}  (puntaje {p})")


def agencia_cliente(a):
    import shalom_registro as sr
    if a.agencia not in [t["nombre"] for t in sr.terminales()]:
        sys.exit(f"«{a.agencia}» no es un nombre exacto de agencia de destino. Usa el comando agencias para buscarla.")
    with engine.begin() as c:
        n = c.execute(text("""UPDATE direcciones SET shalom_destino = :d, shalom_destino_auto = FALSE
                              WHERE id_cliente = :i AND activo AND COALESCE(agencia_nombre, '') ILIKE '%shalom%'"""),
                      {"d": a.agencia, "i": a.id_cliente}).rowcount
    print(f"Agencia guardada en {n} dirección(es) Shalom del cliente {a.id_cliente}." if n else
          "El cliente no tiene una dirección activa de agencia Shalom.")


def main():
    ap = argparse.ArgumentParser(description="Acciones Shalom")
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("estado").set_defaults(f=estado)
    p = sp.add_parser("guia"); p.add_argument("id", type=int); p.set_defaults(f=guia)
    sp.add_parser("ventas-sin-guia").set_defaults(f=ventas_sin_guia)
    p = sp.add_parser("buscar"); p.add_argument("texto"); p.set_defaults(f=buscar)
    p = sp.add_parser("enviar-guia"); p.add_argument("id_guia", type=int); p.add_argument("id_venta", type=int)
    p.add_argument("--nro"); p.add_argument("--codigo"); p.add_argument("--reenviar", action="store_true"); p.set_defaults(f=enviar_guia)
    p = sp.add_parser("corregir-guia"); p.add_argument("id_guia", type=int); p.add_argument("--nro"); p.add_argument("--codigo")
    p.set_defaults(f=corregir_guia)
    p = sp.add_parser("releer-guia"); p.add_argument("id_guia", type=int); p.set_defaults(f=releer_guia)
    p = sp.add_parser("descartar-guia"); p.add_argument("id_guia", type=int); p.set_defaults(f=descartar_guia)
    p = sp.add_parser("pagado"); p.add_argument("ref"); p.set_defaults(f=pagado)
    for nombre, fn in (("plan", plan), ("registrar", registrar)):
        p = sp.add_parser(nombre); p.add_argument("id_venta", type=int)
        p.add_argument("--caja"); p.add_argument("--cobro", type=float); p.add_argument("--aereo")
        p.add_argument("--destino"); p.add_argument("--origen"); p.set_defaults(f=fn)
    p = sp.add_parser("rastrear"); p.add_argument("nro"); p.add_argument("codigo"); p.set_defaults(f=rastrear)
    p = sp.add_parser("cambiar-codigo"); p.add_argument("nro_viejo"); p.add_argument("nro_nuevo"); p.add_argument("codigo_nuevo")
    p.set_defaults(f=cambiar_codigo)
    p = sp.add_parser("agencias"); p.add_argument("texto"); p.set_defaults(f=agencias)
    p = sp.add_parser("agencia-cliente"); p.add_argument("id_cliente", type=int); p.add_argument("agencia"); p.set_defaults(f=agencia_cliente)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
