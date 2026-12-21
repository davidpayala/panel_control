#!/home/panel-control/panel-control/.venv/bin/python
"""
sunat_cli.py — Acciones de boletas SUNAT para el agente del grupo «SUNAT» (agente_grupos.py).

Es lo ÚNICO que Claude puede ejecutar desde el grupo. No emite boletas: eso lo hace la corrida de las 5:00
(recurrente/boletas_sunat.py) o el botón del panel (Ventas → Facturación Individual → Boletas automáticas).

    ./sunat_cli.py estado                       # hoy, mes, límites, última corrida y problemas abiertos
    ./sunat_cli.py ventas                       # ventas sin boleta y por qué se emiten o se saltan
    ./sunat_cli.py corrida [FECHA AAAA-MM-DD]   # detalle de la corrida de ese día (por defecto la última)
    ./sunat_cli.py boleta-emitida ID_VENTA EBxx-nnn   # «sí salió»: guarda el número en la venta (caso por revisar)
    ./sunat_cli.py no-salio ID_VENTA            # «no salió»: la venta vuelve a la cola de emisión
    ./sunat_cli.py declaraciones               # declaraciones mensuales: pendientes y hechas
    ./sunat_cli.py declaracion-hecha [AAAA-MM] [--nota TEXTO]   # el usuario ya la registró (por defecto, todas las pendientes)
    ./sunat_cli.py config [CLAVE VALOR]         # ver o cambiar límites: activo (1/0), monto_max, max_dia, max_mes, espera_seg
  Facturas de COMPRA (las que emiten los proveedores; facturas_compra.py las registra desde Gmail y desde este grupo):
    ./sunat_cli.py facturas [AAAA-MM]           # lista del mes (por defecto el actual) + por revisar + totales e IGV
    ./sunat_cli.py factura ID                   # detalle de una factura y sus archivos en el Synology
    ./sunat_cli.py factura-corregir ID campo=valor [campo=valor ...] [--aceptar]
        campos: tipo, serie_numero, fecha_emision (AAAA-MM-DD), ruc_emisor, razon_social, ruc_receptor, moneda (PEN/USD),
        subtotal, igv, total, descripcion. --aceptar la registra aunque no cuadre o falten datos.
    ./sunat_cli.py compra-manual AAAA-MM-DD MONTO [--proveedor X] [--descripcion Y]   # compra SIN documento (sin sustento)
    ./sunat_cli.py compra-confirmar si|no ID [ID ...]   # gastos «por confirmar» (tarjeta BCP, reembolsos): ¿son del negocio?
    ./sunat_cli.py compra-unir ID_PAGO ID_COMPROBANTE   # el pago sin sustento es la misma compra que el comprobante (no suma)
    ./sunat_cli.py compra-separar ID_PAGO               # deshace la unión: el pago vuelve a sumar por su cuenta
  Regla: con sustento = factura o boleta a nombre del RUC 10432992883; lo demás se registra «sin sustento» y suma igual
  para el total de compras del mes (la categoría del Nuevo RUS se calcula con TODAS las compras).
"""
import argparse
import os
import re
import sys
from datetime import date

os.chdir(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.getcwd())
sys.path.insert(0, os.path.join(os.getcwd(), "recurrente"))

from sqlalchemy import text

from database import engine
import boletas_sunat as bs


def _por_revisar(c):
    return c.execute(text("""
        SELECT l.id, l.fecha, l.id_venta, l.monto, l.boleta, l.detalle FROM sunat_boletas_log l
        WHERE l.estado = 'POR_REVISAR' AND l.id_venta IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM sunat_boletas_log r WHERE r.estado = 'REVISADA' AND r.id_venta = l.id_venta AND r.id > l.id)
          AND EXISTS (SELECT 1 FROM ventas v WHERE v.id_venta = l.id_venta AND v.facturado = FALSE)
        ORDER BY l.id""")).mappings().fetchall()


def estado(_a):
    hoy = bs.hoy_lima()
    with engine.begin() as c:
        bs.preparar_tablas(c)
        cfg = bs.leer_config(c)
        est = bs.estado_boletas(c, hoy)
        ult = c.execute(text("SELECT corrida, MIN(fecha) AS ini, origen FROM sunat_boletas_log "
                             "WHERE corrida = (SELECT MAX(corrida) FROM sunat_boletas_log) GROUP BY corrida, origen")).mappings().fetchone()
        resumen = c.execute(text("SELECT estado, COUNT(*) FROM sunat_boletas_log WHERE corrida = :c GROUP BY estado"),
                            {"c": ult["corrida"]}).fetchall() if ult else []
        fin = c.execute(text("SELECT detalle FROM sunat_boletas_log WHERE corrida = :c AND estado IN ('INFO', 'ERROR') "
                             "ORDER BY id DESC LIMIT 1"), {"c": ult["corrida"]}).scalar() if ult else None
        prs = _por_revisar(c)
        sin_boleta = c.execute(text("SELECT COUNT(*), COALESCE(SUM(total_venta), 0) FROM ventas "
                                    "WHERE facturado = FALSE AND COALESCE(anulado, FALSE) = FALSE")).fetchone()
    print(f"HOY {hoy}: {est['hoy']} boletas emitidas · último monto {est['ultimo_monto'] or '—'}")
    print(f"MES: S/{est['mes']:.2f} emitidos de un máximo de S/{cfg['max_mes']:.0f}")
    print(f"LÍMITES: activo={'sí' if cfg['activo'] else 'NO'} · máx. por venta S/{cfg['monto_max']:.0f} · "
          f"máx. {cfg['max_dia']} por día · máx. S/{cfg['max_mes']:.0f} por mes · espera {cfg['espera_seg']} s")
    if ult:
        print(f"ÚLTIMA CORRIDA {ult['corrida']} ({ult['origen']}): " + ", ".join(f"{e} {n}" for e, n in resumen)
              + (f" · {fin}" if fin else ""))
    print(f"VENTAS SIN BOLETA: {sin_boleta[0]} (S/{float(sin_boleta[1]):.2f})")
    print(f"POR REVISAR (no se sabe si salió la boleta) ({len(prs)}):")
    for p in prs:
        print(f"  venta {p['id_venta']} · S/{p['monto']} · {p['fecha']:%d/%m %H:%M} · {p['detalle'][:200]}")
    print("Emisión automática: todos los días a las 5:00 (ventas de días anteriores).")


def ventas(_a):
    hoy = bs.hoy_lima()
    with engine.begin() as c:
        cfg = bs.leer_config(c)
        est = bs.estado_boletas(c, hoy)
        vs = bs.ventas_pendientes(c, hoy)
    emitir, saltar = bs.plan(vs, cfg, est)
    print(f"SE EMITIRÍAN EN LA PRÓXIMA CORRIDA ({len(emitir)}):")
    for v in emitir:
        print(f"  venta {v['id_venta']} · {v['fecha_venta']:%d/%m} · {bs.nombre_cliente(v)} · S/{v['total_venta']}")
    print(f"SE SALTAN ({len(saltar)}):")
    for v, m in saltar:
        print(f"  venta {v['id_venta']} · {v['fecha_venta']:%d/%m} · {bs.nombre_cliente(v)} · S/{v['total_venta']}: {m}")


def corrida(a):
    with engine.connect() as c:
        if a.fecha:
            cid = c.execute(text("SELECT MAX(corrida) FROM sunat_boletas_log WHERE CAST(fecha AS date) = :f"),
                            {"f": date.fromisoformat(a.fecha)}).scalar()
        else:
            cid = c.execute(text("SELECT MAX(corrida) FROM sunat_boletas_log")).scalar()
        if not cid:
            sys.exit("No hay corrida ese día.")
        filas = c.execute(text("SELECT estado, id_venta, monto, boleta, detalle FROM sunat_boletas_log WHERE corrida = :c "
                               "ORDER BY id"), {"c": cid}).fetchall()
    print(f"CORRIDA {cid}:")
    for f in filas:
        print(f"  [{f.estado}] venta {f.id_venta or '-'} S/{f.monto or '-'} {f.boleta or ''} {f.detalle or ''}"[:300])


def boleta_emitida(a):
    numero = a.numero.strip().upper()
    if not re.fullmatch(r"EB\d{2}-\d+", numero):
        sys.exit("El número debe tener la forma EB01-123.")
    with engine.connect() as c:
        v = c.execute(text("SELECT id_venta, id_cliente, facturado, numero_boleta FROM ventas WHERE id_venta = :v"),
                      {"v": a.id_venta}).mappings().fetchone()
        doc = c.execute(text("SELECT documento FROM sunat_boletas_log WHERE id_venta = :v AND documento IS NOT NULL "
                             "ORDER BY id DESC LIMIT 1"), {"v": a.id_venta}).scalar()
    if not v:
        sys.exit(f"No existe la venta {a.id_venta}.")
    if v["facturado"]:
        sys.exit(f"La venta {a.id_venta} ya tiene boleta {v['numero_boleta']}.")
    dni = doc if doc and doc.isdigit() and len(doc) == 8 else None
    bs.guardar_boleta(a.id_venta, v["id_cliente"], numero, dni)
    bs.registrar("grupo", "grupo", a.id_venta, None, "REVISADA", f"el usuario confirmó en el grupo que salió: {numero}", boleta=numero)
    print(f"Guardada la boleta {numero} en la venta {a.id_venta}.")


def no_salio(a):
    with engine.connect() as c:
        fact = c.execute(text("SELECT facturado FROM ventas WHERE id_venta = :v"), {"v": a.id_venta}).scalar()
    if fact is None:
        sys.exit(f"No existe la venta {a.id_venta}.")
    if fact:
        sys.exit(f"La venta {a.id_venta} ya tiene boleta.")
    bs.registrar("grupo", "grupo", a.id_venta, None, "REVISADA", "el usuario confirmó en el grupo que NO salió: vuelve a la cola")
    print(f"La venta {a.id_venta} vuelve a la cola: se emitirá en la próxima corrida si cumple las reglas.")


def declaraciones(_a):
    with engine.begin() as c:
        bs._tabla_declaraciones(c)
        filas = c.execute(text("SELECT * FROM sunat_declaraciones ORDER BY periodo DESC LIMIT 12")).mappings().fetchall()
    if not filas:
        print("Aún no hay declaraciones registradas.")
    for f in filas:
        est = f"HECHA {f['hecha']:%d/%m/%Y}" if f["hecha"] else f"PENDIENTE (recordada {f['avisos']} veces)"
        print(f"  {bs.nombre_periodo(f['periodo'])} ({f['periodo']}): {est}" + (f" · {f['nota']}" if f["nota"] else ""))
    print(f"Recordatorio: cada día desde el día {bs.DIA_DECLARACION} del mes (8:47) hasta que se marque como hecha.")


def declaracion_hecha(a):
    with engine.begin() as c:
        bs._tabla_declaraciones(c)
        if a.periodo:
            if not re.fullmatch(r"\d{4}-\d{2}", a.periodo):
                sys.exit("El periodo debe ser AAAA-MM.")
            c.execute(text("INSERT INTO sunat_declaraciones (periodo) VALUES (:p) ON CONFLICT DO NOTHING"), {"p": a.periodo})
        filas = c.execute(text("UPDATE sunat_declaraciones SET hecha = NOW() - INTERVAL '5 hours', nota = :n "
                               "WHERE hecha IS NULL" + (" AND periodo = :p" if a.periodo else "") + " RETURNING periodo"),
                          {"p": a.periodo, "n": a.nota}).fetchall()
    if filas:
        print("Marcada como hecha: " + ", ".join(bs.nombre_periodo(f[0]) for f in filas) + ". Ya no se recordará.")
    else:
        print("No había declaraciones pendientes" + (f" de {a.periodo}" if a.periodo else "") + ".")


def config(a):
    with engine.begin() as c:
        bs.preparar_tablas(c)
        if a.clave:
            if a.clave not in bs.CONFIG_DEFECTO:
                sys.exit(f"Clave desconocida. Válidas: {list(bs.CONFIG_DEFECTO)}")
            if a.valor is None:
                sys.exit("Falta el valor.")
            val = a.valor.strip()
            if a.clave == "activo" and val not in ("0", "1"):
                sys.exit("activo debe ser 1 o 0.")
            float(val)
            if a.clave == "espera_seg" and float(val) < 20:
                sys.exit("SUNAT exige al menos 20 s entre boletas.")
            antes = c.execute(text("SELECT valor FROM sunat_config WHERE clave = :k"), {"k": a.clave}).scalar()
            c.execute(text("UPDATE sunat_config SET valor = :v, actualizado = NOW() WHERE clave = :k"), {"v": val, "k": a.clave})
            print(f"{a.clave}: {antes} → {val}")
        for k, v in c.execute(text("SELECT clave, valor FROM sunat_config ORDER BY clave")):
            print(f"  {k} = {v}")


def facturas(a):
    import facturas_compra as fc
    fc.asegurar_tablas()
    periodo = a.periodo or date.today().strftime("%Y-%m")
    with engine.connect() as c:
        filas = c.execute(text("""
            SELECT id, fecha_emision, tipo, serie_numero, ruc_emisor, razon_social, moneda, igv, total, origen, estado, motivo, sustento,
                   total_pen
            FROM facturas_compra WHERE TO_CHAR(fecha_emision, 'YYYY-MM') = :p OR estado IN ('revisar', 'confirmar')
            ORDER BY estado DESC, fecha_emision, id"""), {"p": periodo}).mappings().fetchall()
    if not filas:
        print(f"No hay facturas de compra de {periodo} ni por revisar.")
        return
    tot = {}
    for f in filas:
        print(f"#{f['id']} [{f['estado']}{'' if f['sustento'] else ', SIN SUSTENTO'}] {f['fecha_emision'] or '?'} {f['tipo'] or ''} {f['serie_numero'] or '-'} · "
              f"{f['razon_social'] or '?'} (RUC {f['ruc_emisor'] or '-'}) · {f['moneda']} {f['total']}"
              + (f" = S/ {f['total_pen']}" if f["moneda"] == "USD" else "") + f" IGV {f['igv']} · {f['origen']}"
              + (f" · {'REVISAR' if f['estado'] == 'revisar' else 'motivo'}: {f['motivo']}" if f["motivo"] else ""))
        if f["estado"] == "registrada" and f["fecha_emision"] and f["fecha_emision"].strftime("%Y-%m") == periodo:
            s = -1 if f["tipo"] == "Nota de crédito" else 1
            t = tot.setdefault("PEN", [0, 0.0, 0.0])
            t[0] += 1; t[1 if f["sustento"] else 2] += s * float(f["total_pen"] or 0)
    for mon, (n, con, sin) in tot.items():
        print(f"Totales {periodo} ({mon}): {n} compras · con sustento {con:,.2f} · sin sustento {sin:,.2f} · TOTAL {con + sin:,.2f}")
        mayor = con + sin
        print("  Compras → categoría " + ("1 (hasta S/ 5,000)" if mayor <= 5000 else "2 (hasta S/ 8,000)" if mayor <= 8000
                                           else "⛔ superan S/ 8,000") + " (compara también con las ventas del mes)")


def factura(a):
    import facturas_compra as fc
    with engine.connect() as c:
        f = c.execute(text("SELECT * FROM facturas_compra WHERE id = :i"), {"i": a.id}).mappings().first()
        arch = c.execute(text("SELECT ruta_nas FROM facturas_compra_archivos WHERE id_factura = :i ORDER BY id"), {"i": a.id}).fetchall()
    if not f:
        sys.exit(f"No existe la factura #{a.id}.")
    for k in ("id", "estado", "motivo", "tipo", "serie_numero", "fecha_emision", "ruc_emisor", "razon_social", "ruc_receptor",
              "moneda", "subtotal", "igv", "total", "descripcion", "origen", "origen_detalle", "creado"):
        print(f"{k}: {f[k]}")
    for (r,) in arch:
        print("archivo: Synology → " + r.replace("/volume1/Neko/", ""))


def factura_corregir(a):
    import facturas_compra as fc
    cambios = {}
    for par in a.cambios:
        if "=" not in par:
            sys.exit(f"Formato campo=valor: {par}")
        k, v = par.split("=", 1)
        if k not in fc.CAMPOS_EDITABLES:
            sys.exit(f"Campo desconocido {k}. Válidos: {sorted(fc.CAMPOS_EDITABLES)}")
        cambios[k] = v
    try:
        estado, motivo = fc.corregir(a.id, cambios, a.aceptar)
    except ValueError as e:
        sys.exit(str(e))
    print(f"Factura #{a.id}: {estado}" + (f" ({motivo})" if motivo else ""))


def compra_manual(a):
    import facturas_compra as fc
    try:
        id_f = fc.registrar_manual(a.fecha, a.monto, a.proveedor, a.descripcion, origen="whatsapp",
                                   detalle="anotada desde el grupo SUNAT")
    except ValueError as e:
        sys.exit(str(e))
    print(f"Compra #{id_f} anotada sin sustento: {a.fecha} S/ {float(a.monto):,.2f}"
          + (f" · {a.proveedor}" if a.proveedor else "") + (f" · {a.descripcion}" if a.descripcion else ""))


def compra_confirmar(a):
    import facturas_compra as fc
    for i in a.ids:
        try:
            fc.confirmar(i, a.respuesta.lower() in ("si", "sí", "s", "yes"))
            print(f"#{i}: {'del negocio (suma)' if a.respuesta.lower().startswith('s') else 'no es del negocio (descartada)'}")
        except ValueError as e:
            print(f"#{i}: {e}")


def compra_unir(a):
    import facturas_compra as fc
    try:
        fc.unir_duplicado(a.pago, a.comprobante)
    except ValueError as e:
        sys.exit(str(e))
    print(f"#{a.pago} unida a la #{a.comprobante}: ya no suma por separado.")


def compra_separar(a):
    import facturas_compra as fc
    try:
        fc.separar_duplicado(a.pago)
    except ValueError as e:
        sys.exit(str(e))
    print(f"#{a.pago} separada: vuelve a sumar como compra aparte.")


def main():
    ap = argparse.ArgumentParser(description="Acciones de boletas SUNAT")
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("estado").set_defaults(f=estado)
    sp.add_parser("ventas").set_defaults(f=ventas)
    p = sp.add_parser("corrida"); p.add_argument("fecha", nargs="?"); p.set_defaults(f=corrida)
    p = sp.add_parser("boleta-emitida"); p.add_argument("id_venta", type=int); p.add_argument("numero"); p.set_defaults(f=boleta_emitida)
    p = sp.add_parser("no-salio"); p.add_argument("id_venta", type=int); p.set_defaults(f=no_salio)
    sp.add_parser("declaraciones").set_defaults(f=declaraciones)
    p = sp.add_parser("declaracion-hecha"); p.add_argument("periodo", nargs="?"); p.add_argument("--nota")
    p.set_defaults(f=declaracion_hecha)
    p = sp.add_parser("config"); p.add_argument("clave", nargs="?"); p.add_argument("valor", nargs="?"); p.set_defaults(f=config)
    p = sp.add_parser("facturas"); p.add_argument("periodo", nargs="?"); p.set_defaults(f=facturas)
    p = sp.add_parser("factura"); p.add_argument("id", type=int); p.set_defaults(f=factura)
    p = sp.add_parser("factura-corregir"); p.add_argument("id", type=int); p.add_argument("cambios", nargs="*")
    p.add_argument("--aceptar", action="store_true"); p.set_defaults(f=factura_corregir)
    p = sp.add_parser("compra-confirmar"); p.add_argument("respuesta", choices=["si", "sí", "no"])
    p.add_argument("ids", type=int, nargs="+"); p.set_defaults(f=compra_confirmar)
    p = sp.add_parser("compra-unir"); p.add_argument("pago", type=int); p.add_argument("comprobante", type=int)
    p.set_defaults(f=compra_unir)
    p = sp.add_parser("compra-separar"); p.add_argument("pago", type=int); p.set_defaults(f=compra_separar)
    p = sp.add_parser("compra-manual"); p.add_argument("fecha"); p.add_argument("monto", type=float)
    p.add_argument("--proveedor"); p.add_argument("--descripcion"); p.set_defaults(f=compra_manual)
    a = ap.parse_args()
    a.f(a)


if __name__ == "__main__":
    main()
