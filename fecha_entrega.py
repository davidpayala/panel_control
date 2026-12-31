"""
fecha_entrega.py — Día acordado con el cliente para su envío (pedido del usuario, 30-dic-2026: Blower lo pidió para el martes y la
lista de E-service se lo habría llevado al día siguiente). Se guarda en preventas.fecha_entrega y pasa a ventas.fecha_entrega al
convertir. NULL = lo antes posible, como siempre.
"""
import datetime as dt

from sqlalchemy import text

from database import engine

DIAS = ("lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo")
_listo = False


def asegurar():
    global _listo
    if _listo:
        return
    with engine.begin() as c:
        hay = set(c.execute(text("""SELECT table_name FROM information_schema.columns WHERE column_name = 'fecha_entrega'
                                    AND table_name IN ('ventas', 'preventas')""")).scalars())
        for t in ("ventas", "preventas"):
            if t not in hay:
                c.execute(text("SET LOCAL lock_timeout = '3s'"))
                c.execute(text(f"ALTER TABLE {t} ADD COLUMN IF NOT EXISTS fecha_entrega DATE"))
    _listo = True


def texto(f):
    """date → «martes 05/01»."""
    return f"{DIAS[f.weekday()]} {f:%d/%m}" if f else ""


def pendiente(f):
    """¿La fecha acordada todavía no llega?"""
    return bool(f) and f > dt.date.today()


def de_ventas(ids):
    """{id_venta: fecha | None}, leído ahora de la base."""
    asegurar()
    with engine.connect() as c:
        return {r.id_venta: r.fecha_entrega for r in c.execute(text("SELECT id_venta, fecha_entrega FROM ventas WHERE id_venta = ANY(:i)"),
                                                               {"i": [int(x) for x in ids]})}


def para_cliente(id_venta):
    """Frase para los mensajes al cliente («» si no hay fecha acordada o ya pasó)."""
    f = de_ventas([id_venta]).get(int(id_venta))
    return f"📅 Tu envío está programado para el *{texto(f)}*." if pendiente(f) else ""


def poner(id_venta, fecha):
    """Cambia la fecha. Si estaba programado para un día anterior al acordado, vuelve a «por programar»."""
    asegurar()
    with engine.begin() as c:
        c.execute(text("UPDATE ventas SET fecha_entrega = :f WHERE id_venta = :v"), {"f": fecha, "v": int(id_venta)})
        if fecha:
            c.execute(text("""UPDATE envios_moto SET estado = 'por_programar', fecha_programada = NULL, actualizado = NOW()
                              WHERE id_venta = :v AND estado = 'programado' AND fecha_programada < :f"""), {"f": fecha, "v": int(id_venta)})


def poner_preventa(id_preventa, fecha):
    asegurar()
    with engine.begin() as c:
        c.execute(text("UPDATE preventas SET fecha_entrega = :f WHERE id_preventa = :i AND estado IN ('abierta', 'archivada')"),
                  {"f": fecha, "i": int(id_preventa)})
