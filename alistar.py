"""
alistar.py — Grupo de WhatsApp «Alistar»: por cada venta, qué productos sacar y de qué ubicación (cron cada minuto).

- Venta nueva (panel, web, Mercado Libre, preventa convertida) → un mensaje ordenado por ubicación.
- Lo que falta llegar del proveedor sale aparte, como «no alistar todavía»; cuando se recibe, sale otro mensaje
  de la misma venta solo con lo que llegó.
- Lo que se responde en el grupo («654 alistado», «¿qué falta?») lo atiende agente_grupos.py con alistar_cli.py.
- Cada línea de DetalleVenta se publica una sola vez (tabla alistar_enviado). Las ventas anuladas no salen.

Uso:
    python alistar.py                    # lo que corre el cron
    python alistar.py --ver 654          # muestra la lista completa de una venta, sin enviar nada
    python alistar.py --venta 654        # envía al grupo la lista completa de esa venta
"""
import os
import re
import sys
from datetime import datetime

from dotenv import load_dotenv
from sqlalchemy import text

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

from database import engine
import fecha_entrega
import grupos_wsp

GRUPO_ALISTAR = "120363430576154053@g.us"      # por id: el grupo se puede renombrar
LINEA = "principal"
DESDE_VENTA = 654                              # las anteriores ya se atendieron


def asegurar_tabla():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS alistar_enviado (
            id_detalle INTEGER PRIMARY KEY, id_venta INTEGER NOT NULL, enviado TIMESTAMP DEFAULT NOW(), alistado TIMESTAMP)"""))
        if not c.execute(text("""SELECT 1 FROM information_schema.columns
                                 WHERE table_name = 'alistar_enviado' AND column_name = 'alistado'""")).scalar():
            c.execute(text("ALTER TABLE alistar_enviado ADD COLUMN IF NOT EXISTS alistado TIMESTAMP"))


def ventas_por_avisar():
    """Ventas con alguna línea que ya se puede alistar y no se publicó."""
    with engine.connect() as c:
        return [r[0] for r in c.execute(text("""
            SELECT DISTINCT d.id_venta FROM DetalleVenta d JOIN Ventas v USING (id_venta)
            LEFT JOIN alistar_enviado a ON a.id_detalle = d.id_detalle
            LEFT JOIN preventa_faltantes f ON f.id_detalle = d.id_detalle
            WHERE d.id_venta >= :desde AND NOT COALESCE(v.anulado, FALSE) AND a.id_detalle IS NULL
              AND COALESCE(f.estado, '') NOT IN ('por_pedir', 'pedido', 'cancelado')
            ORDER BY d.id_venta"""), {"desde": DESDE_VENTA})]


def nombre(d):
    """Descripción sin «(Ubi: …)» ni «(0.00)», con la medida si el producto la tiene, y el SKU."""
    n = re.sub(r"\s*\((?:Ubi: [^)]*|por pedir al proveedor|llegó del proveedor|0+(?:\.0+)?)\)", "", d["descripcion"] or "").strip()
    medida = (d["medida"] or "").strip()
    if medida and not re.fullmatch(r"[-+]?0+(\.0+)?", medida) and medida not in n:
        n += f" ({medida})"
    return n + (f" · {d['sku']}" if d["sku"] and d["sku"] not in n else "")


def armar(id_venta, todo=False):
    """Devuelve (mensaje, ids de las líneas por alistar). todo=True: la venta completa aunque ya se haya publicado."""
    with engine.connect() as c:
        v = c.execute(text("""SELECT v.*, cl.nombre_corto FROM Ventas v JOIN Clientes cl USING (id_cliente)
                              WHERE id_venta = :v"""), {"v": id_venta}).mappings().fetchone()
        if not v:
            raise ValueError(f"No existe la venta {id_venta}.")
        lineas = c.execute(text("""
            SELECT d.id_detalle, d.sku, d.descripcion, d.cantidad, d.es_inventario, u.nombre AS ubicacion, va.medida,
                   f.estado AS falta, a.id_detalle IS NOT NULL AS enviado,
                   (SELECT STRING_AGG(u2.nombre, ', ' ORDER BY u2.nombre) FROM Stock_Ubicaciones su
                    JOIN Ubicaciones_Estandar u2 USING (id_ubicacion) WHERE su.sku = d.sku AND su.cantidad > 0) AS hay_en
            FROM DetalleVenta d
            LEFT JOIN Ubicaciones_Estandar u ON u.id_ubicacion = d.id_ubicacion
            LEFT JOIN Variantes va ON va.sku = d.sku
            LEFT JOIN preventa_faltantes f ON f.id_detalle = d.id_detalle
            LEFT JOIN alistar_enviado a ON a.id_detalle = d.id_detalle
            WHERE d.id_venta = :v ORDER BY d.id_detalle"""), {"v": id_venta}).mappings().fetchall()
    pendientes = [d for d in lineas if d["falta"] in ("por_pedir", "pedido")]
    listas = [d for d in lineas if d["falta"] not in ("por_pedir", "pedido", "cancelado") and (todo or not d["enviado"])]
    segunda = not todo and any(d["enviado"] for d in lineas)

    grupos = {}
    for d in listas:
        if d["ubicacion"]:
            clave = (0, d["ubicacion"])
        elif d["falta"] == "entregado":
            clave = (1, "Recién llegado del proveedor (sin estante)")
        else:
            clave = (2, "Sin ubicación registrada")
        grupos.setdefault(clave, []).append(d)

    destino = ""
    if v["tipo_envio"] == "Agencia" and "Envío: " in (v["nota"] or ""):
        destino = " · " + re.sub(r"\s*\[DNI.*?\]", "", v["nota"].split("Envío: ", 1)[1].split(" | ")[0]).strip()
    total = sum(d["cantidad"] for d in listas)
    msg = [f"📦 *{'Falta agregar a la venta' if segunda else 'Alistar venta'} {id_venta}* — {v['nombre_corto'].strip()}",
           f"🚚 {v['tipo_envio'] or 'Sin tipo de envío'}{destino}",
           *([f"📅 *Se envía el {fecha_entrega.texto(v['fecha_entrega'])}*"] if fecha_entrega.pendiente(v.get("fecha_entrega")) else []),
           f"Por sacar: *{total} {'unidad' if total == 1 else 'unidades'}*"]
    for (orden, ubi), ds in sorted(grupos.items()):
        msg += ["", f"📍 *{ubi}*"]
        for d in ds:
            pista = f" (hay en {d['hay_en']})" if orden == 2 and d["es_inventario"] and d["hay_en"] else ""
            msg.append(f"• {d['cantidad']}u {nombre(d)}{pista}")
    if pendientes:
        falta = sum(d["cantidad"] for d in pendientes)
        msg += ["", f"⏳ *Falta llegar del proveedor ({falta}u), no alistar todavía*"]
        msg += [f"• {d['cantidad']}u {nombre(d)}" for d in pendientes]
    return "\n".join(msg), [d["id_detalle"] for d in listas]


def enviar(id_venta, todo=False):
    msg, ids = armar(id_venta, todo)
    if not ids:
        return False
    ok, err = grupos_wsp.enviar_texto_grupo(GRUPO_ALISTAR, msg, LINEA)
    print(f"[alistar] {datetime.now():%d/%m %H:%M:%S} venta {id_venta}: {len(ids)} línea(s) " + ("enviadas" if ok else f"NO enviadas: {err[:200]}"))
    if ok:
        with engine.begin() as c:
            c.execute(text("INSERT INTO alistar_enviado (id_detalle, id_venta) VALUES (:d, :v) ON CONFLICT DO NOTHING"),
                      [{"d": i, "v": id_venta} for i in ids])
    return ok


if __name__ == "__main__":
    asegurar_tabla()
    if len(sys.argv) == 3 and sys.argv[1] == "--ver":
        print(armar(int(sys.argv[2]), todo=True)[0])
    elif len(sys.argv) == 3 and sys.argv[1] == "--venta":
        sys.exit(0 if enviar(int(sys.argv[2]), todo=True) else 1)
    elif len(sys.argv) == 1:
        for idv in ventas_por_avisar():
            try:
                enviar(idv)
            except Exception as e:
                print(f"[alistar] venta {idv}: {type(e).__name__}: {e}")
    else:
        sys.exit(__doc__)
