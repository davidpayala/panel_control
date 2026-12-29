"""Chats y ventas que llegaron desde los anuncios de Google.

Los reconoce por la frase que pone la web a quien viene de un anuncio (web_snippets/km_medicion_whatsapp.php).
Uso: python medicion_ads.py [--desde 2026-12-29] [--gastado 75] [--avisar [--seco]]
"""
import argparse
from datetime import date

from sqlalchemy import text

from database import engine

FRASE = "vi sus lentes en Google"
SQL = text("""
WITH chats AS (
    SELECT id_cliente, telefono, min(fecha) AS inicio FROM mensajes
    WHERE tipo ILIKE 'entr%' AND contenido ILIKE :frase AND fecha >= CAST(:desde AS date)
    GROUP BY 1, 2)
SELECT c.telefono, c.inicio, v.id_venta, v.total_venta,
       (SELECT coalesce(sum(d.cantidad), 0) FROM detalleventa d
         WHERE d.id_venta = v.id_venta AND d.macro_categoria ILIKE '%lente%') AS pares
FROM chats c
LEFT JOIN ventas v ON v.id_cliente = c.id_cliente AND NOT coalesce(v.anulado, false)
     AND v.fecha_venta BETWEEN c.inicio AND c.inicio + interval '30 days'
ORDER BY c.inicio""")


def resumen(desde):
    with engine.connect() as con:
        filas = con.execute(SQL, {"frase": f"%{FRASE}%", "desde": desde}).fetchall()
    ventas = {f.id_venta: f for f in filas if f.id_venta}
    return {"chats": len({f.telefono for f in filas}), "ventas": len(ventas),
            "soles": float(sum(v.total_venta or 0 for v in ventas.values())),
            "productos": int(sum(v.pares for v in ventas.values()))}


FIN = date(2027, 1, 6)  # último día de la campaña: después --avisar no envía nada


def avisar(desde, seco=False):
    """Resumen diario al grupo «Redes sociales» (cron 20:17, solo mientras dura la campaña)."""
    if date.today() > FIN:
        return print("La campaña ya terminó: no se avisa.")
    r = resumen(desde)
    msg = (f"📣 *Anuncio de Google* (desde el {date.fromisoformat(desde):%d/%m})\n"
           f"💬 Chats: {r['chats']}\n🛒 Ventas: {r['ventas']} · S/ {r['soles']:.2f}\n\n"
           "Mira el gasto en Google Ads: si pasó de US$ 21 y hay menos de 5 chats, pausa la campaña.")
    if date.today() == FIN:
        msg += "\n\nHoy es el último día de la campaña."
    print(msg)
    if not seco:
        from videos import tiktok
        with engine.connect() as con:
            cfg = tiktok.config(con)
        print("enviado:", tiktok.avisar_grupo(cfg, msg))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--desde", default="2026-12-29")
    p.add_argument("--gastado", type=float, help="soles gastados en Google Ads hasta hoy")
    p.add_argument("--avisar", action="store_true", help="envía el resumen al grupo «Redes sociales»")
    p.add_argument("--seco", action="store_true", help="con --avisar: solo muestra el mensaje")
    a = p.parse_args()
    if a.avisar:
        raise SystemExit(avisar(a.desde, a.seco))
    r = resumen(a.desde)
    print(f"Desde {a.desde}: {r['chats']} chats, {r['ventas']} ventas, S/ {r['soles']:.2f} ({r['productos']} productos)")
    if a.gastado:
        print(f"Costo por chat: S/ {a.gastado / r['chats']:.2f}" if r["chats"] else "Costo por chat: aún no hay chats")
        if a.gastado >= 75 and r["chats"] < 5:
            print("FRENO: S/ 75 o más gastados y menos de 5 chats → pausar la campaña y corregir.")
