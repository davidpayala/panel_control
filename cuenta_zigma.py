"""
cuenta_zigma.py — Cuánto se le debe a Zigma (proveedor de lentes). Pedido del usuario, 23-dic-2026.

Saldo = compras − pagos.
  · Compras: salen solas de los movimientos de compra del panel (PEDIDO_IMPORT con nota «zigma…») desde INICIO: tanto las del
    grupo «Inventario - Compras» como las registradas a mano en Compras. Si se corrige un costo, el saldo se corrige solo.
  · zigma_cuenta: pagos, cargos de cosas que no están en el inventario y ajustes. También el histórico que se pagó el 23-dic
    (compras del 05 al 18-dic, S/617), que por eso no se toma de los movimientos.
La moto NO entra: se le paga al motorizado, no a Zigma.
Cada pago se registra además en Compras → Facturas de compra (el gasto cuenta cuando se paga).
"""
import json
import sys
from collections import OrderedDict
from datetime import date
from decimal import Decimal

from sqlalchemy import text

from database import engine

INICIO = date(2026, 12, 23)         # compras anteriores: histórico ya pagado, en zigma_cuenta
RE_NOTA = r"^\s*z+i*g+m+a"          # «zigma», «ZIGMA», «ziigma», «zgma», «Zigma 23/12 (pedido #8)»


def asegurar_tablas():
    with engine.begin() as c:
        if not c.execute(text("SELECT to_regclass('zigma_cuenta')")).scalar():
            c.execute(text("""CREATE TABLE IF NOT EXISTS zigma_cuenta (
                id SERIAL PRIMARY KEY, fecha DATE NOT NULL, tipo TEXT NOT NULL,   -- compra | pago | ajuste
                monto NUMERIC NOT NULL, concepto TEXT, operacion TEXT UNIQUE, detalle JSONB, creado TIMESTAMP DEFAULT NOW())"""))


def _nombre(v):
    import pedido_proveedor
    t = pedido_proveedor.tipo_precio(v)
    if t == "lente-sin-medida":
        return "Lente Con diseño - Sin Medida"
    if t == "lente-con-medida":
        return "Lente Con diseño - Con Medida"
    return " ".join(x for x in (v["modelo"], v["nombre"]) if x)


def compras(c):
    """[{fecha, monto, lineas: [(n, nombre, monto)], sin_costo}] de la más antigua a la más nueva."""
    import cotizacion_cli
    dias = OrderedDict()
    for r in c.execute(text("SELECT fecha, monto, concepto, detalle FROM zigma_cuenta WHERE tipo = 'compra' ORDER BY fecha, id")):
        d = dias.setdefault(r.fecha, {"fecha": r.fecha, "monto": Decimal(0), "lineas": [], "sin_costo": 0})
        d["monto"] += r.monto
        d["lineas"] += [(x[0], x[1], Decimal(str(x[2]))) for x in (r.detalle or [[1, r.concepto, str(r.monto)]])]
    movs = {}
    for m in c.execute(text("""SELECT date(fecha) AS dia, sku, SUM(cantidad) AS n, SUM(cantidad * COALESCE(costo_unitario, 0)) AS monto,
                                      SUM(CASE WHEN COALESCE(costo_unitario, 0) = 0 THEN cantidad ELSE 0 END) AS sin_costo
                               FROM movimientos WHERE tipo_movimiento = 'PEDIDO_IMPORT' AND fecha >= :i AND nota ~* :re
                               GROUP BY 1, 2 ORDER BY 1, 2"""), {"i": INICIO, "re": RE_NOTA}):
        v = cotizacion_cli.info_sku(c, m.sku)
        g = movs.setdefault(m.dia, {}).setdefault(_nombre(v) if v else m.sku, [0, Decimal(0), 0])
        g[0] += int(m.n)
        g[1] += m.monto
        g[2] += int(m.sin_costo)
    for dia, grupos in movs.items():
        d = dias.setdefault(dia, {"fecha": dia, "monto": Decimal(0), "lineas": [], "sin_costo": 0})
        for nombre, (n, monto, falta) in sorted(grupos.items()):
            d["monto"] += monto
            d["lineas"].append((n, nombre, monto))
            d["sin_costo"] += falta
    return sorted(dias.values(), key=lambda d: d["fecha"])


def estado(c):
    """{saldo, comprado, pagado, ajustes, pendientes: compras aún no cubiertas (los pagos cubren primero lo más antiguo), a_cuenta}"""
    cs = compras(c)
    t = {r.tipo: r.m for r in c.execute(text("SELECT tipo, SUM(monto) AS m FROM zigma_cuenta GROUP BY tipo"))}
    comprado, pagado, ajustes = sum((d["monto"] for d in cs), Decimal(0)), t.get("pago", Decimal(0)), t.get("ajuste", Decimal(0))
    queda, pendientes, a_cuenta = pagado, [], Decimal(0)
    for d in cs:
        if queda >= d["monto"] and not d["sin_costo"]:
            queda -= d["monto"]
        else:
            pendientes.append(d)
            a_cuenta += min(queda, d["monto"])
            queda -= min(queda, d["monto"])
    return {"saldo": comprado + ajustes - pagado, "comprado": comprado, "pagado": pagado, "ajustes": ajustes,
            "pendientes": pendientes, "a_cuenta": a_cuenta, "sin_costo": sum(d["sin_costo"] for d in cs)}


def _s(m):
    m = Decimal(m)
    return f"S/{m:,.0f}" if m == m.to_integral_value() else f"S/{m:,.2f}"


def linea_saldo(c=None):
    if c is None:
        asegurar_tablas()
        with engine.connect() as c:
            return linea_saldo(c)
    e = estado(c)
    falta = f" (faltan costos de {e['sin_costo']}u)" if e["sin_costo"] else ""
    if e["saldo"] < 0:
        return f"📒 Saldo a tu favor con Zigma: *{_s(-e['saldo'])}*{falta}"
    return f"📒 Por pagar a Zigma: *{_s(e['saldo'])}*{falta}"


def resumen():
    """Lo pendiente con el mismo formato que David le manda a Zigma al pagar."""
    asegurar_tablas()
    with engine.connect() as c:
        e = estado(c)
        ultimo = c.execute(text("SELECT fecha, monto FROM zigma_cuenta WHERE tipo = 'pago' ORDER BY fecha DESC, id DESC LIMIT 1")).fetchone()
        msg = linea_saldo(c)
    for d in e["pendientes"]:
        msg += f"\n\n*{d['fecha']:%d/%m/%Y}*\n" + "\n".join(f"* {n}u {nombre} - {_s(m)}" for n, nombre, m in d["lineas"])
    if e["a_cuenta"]:
        msg += f"\n\nYa pagado a cuenta: {_s(e['a_cuenta'])}"
    if e["ajustes"]:
        msg += f"\n\nAjustes: {_s(e['ajustes'])}"
    if ultimo:
        msg += f"\n\nÚltimo pago: {_s(ultimo.monto)} el {ultimo.fecha:%d/%m/%Y}"
    return msg


def anotar(tipo, monto, concepto=None, fecha=None, operacion=None, detalle=None):
    """Asiento en la cuenta. operacion (n° de operación u otra referencia) no se puede repetir. Devuelve el id."""
    if tipo not in ("compra", "pago", "ajuste"):
        raise ValueError(f"tipo no válido: {tipo}")
    monto = Decimal(str(monto))
    if monto == 0 or (monto < 0 and tipo != "ajuste"):
        raise ValueError("el monto no es válido")
    asegurar_tablas()
    with engine.begin() as c:
        c.execute(text("LOCK TABLE zigma_cuenta IN SHARE ROW EXCLUSIVE MODE"))
        f = fecha or date.today()
        ya = c.execute(text("SELECT id, fecha, monto FROM zigma_cuenta WHERE operacion = :o"), {"o": operacion}).fetchone() if operacion else None
        if ya:
            raise ValueError(f"esa operación ya está anotada (#{ya.id}, {_s(ya.monto)} del {ya.fecha:%d/%m/%Y}). No se anotó otra vez.")
        if tipo == "pago" and not operacion:
            igual = c.execute(text("SELECT id FROM zigma_cuenta WHERE tipo = 'pago' AND monto = :m AND fecha = :f"), {"m": monto, "f": f}).scalar()
            if igual:
                raise ValueError(f"ya hay un pago de {_s(monto)} ese día (#{igual}). Si es otro, indica su número de operación.")
        return c.execute(text("""INSERT INTO zigma_cuenta (fecha, tipo, monto, concepto, operacion, detalle)
                                 VALUES (:f, :t, :m, :c, :o, CAST(:d AS jsonb)) RETURNING id"""),
                         {"f": f, "t": tipo, "m": monto, "c": concepto, "o": operacion,
                          "d": json.dumps(detalle) if detalle else None}).scalar()


def pagar(monto, fecha=None, operacion=None, concepto=None, archivo=None):
    """Pago a Zigma: baja el saldo y queda en Facturas de compra. archivo: (nombre, bytes, extensión) de la constancia."""
    fecha = fecha or date.today()
    id_p = anotar("pago", monto, concepto or "Pago a Zigma", fecha, operacion)
    msg = f"✅ *Pago a Zigma anotado:* {_s(Decimal(str(monto)))} del {fecha:%d/%m/%Y}" + (f" · operación {operacion}" if operacion else "")
    try:
        _registrar_compra(id_p, monto, fecha, operacion, concepto, archivo)
        msg += "\nTambién está en tus compras del mes."
    except Exception as e:
        print(f"[cuenta_zigma] pago {id_p}: {type(e).__name__}: {e}", file=sys.stderr)
        msg += "\n⚠️ El saldo quedó bien, pero no pude ponerlo en Facturas de compra: que lo revise David con Claude Code."
    return msg + "\n\n" + linea_saldo()


def _registrar_compra(id_pago, monto, fecha, operacion, concepto, archivo):
    """«Pago sin comprobante»: si después llega la factura de Zigma por ese monto, facturas_compra las une y no se cuenta doble."""
    import contextlib
    import facturas_compra as fc
    d = fc.limpiar_datos({"tipo": "Pago sin comprobante", "fecha_emision": fecha.isoformat(), "total": str(monto), "moneda": "PEN",
                          "razon_social_emisor": "Zigma",
                          "descripcion": (concepto or "Pago a Zigma") + (f" · operación {operacion}" if operacion else "")})
    d["_ref"] = f"zigma:pago:{id_pago}"
    with contextlib.redirect_stdout(sys.stderr):
        fc.registrar(d, [archivo] if archivo else [], "panel", "pago anotado en la cuenta de Zigma")
        fc.generar_indice()


if __name__ == "__main__":
    print(resumen())
