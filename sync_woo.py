import os
import sys
import time
from datetime import datetime

# 1. Cargar las llaves de seguridad y Motor Global con RUTA ABSOLUTA
from dotenv import load_dotenv
ruta_env = os.path.join(os.path.dirname(os.path.abspath(__file__)), '.env')
load_dotenv(ruta_env)

from woocommerce import API
from sqlalchemy import create_engine, text
from seo_woo import robots_para_sync

engine = create_engine(os.getenv("DATABASE_URL"))

# --- FUNCIÓN DE REGISTRO EN SQL ---
def log_woo(mensaje):
    """Guarda el log en la Base de Datos e imprime en consola"""
    mensaje_limpio = str(mensaje).lstrip('\n')
    print(mensaje_limpio, flush=True)
    if engine is not None:
        try:
            with engine.begin() as conn:
                conn.execute(
                    text("INSERT INTO logs_woo (fecha, mensaje) VALUES (NOW(), :msg)"),
                    {"msg": mensaje_limpio}
                )
        except Exception as e:
            print(f"Error crítico escribiendo log en BD: {e}")

def guardar_permalinks(engine, nombre_tienda, permalinks):
    """Guarda la URL real de cada SKU (la usa el feed de Meta y otros enlaces del panel)."""
    if not permalinks:
        return
    try:
        with engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS woo_permalinks (
                    sku VARCHAR(100) PRIMARY KEY,
                    tienda VARCHAR(50),
                    permalink TEXT,
                    actualizado TIMESTAMP DEFAULT NOW()
                )
            """))
            conn.execute(
                text("""
                    INSERT INTO woo_permalinks (sku, tienda, permalink, actualizado)
                    VALUES (:sku, :t, :url, NOW())
                    ON CONFLICT (sku) DO UPDATE SET tienda = EXCLUDED.tienda,
                        permalink = EXCLUDED.permalink, actualizado = NOW()
                """),
                [{"sku": k, "t": nombre_tienda, "url": v} for k, v in permalinks.items()]
            )
        log_woo(f"🔗 {len(permalinks)} URLs de producto guardadas para {nombre_tienda}.")
    except Exception as e:
        log_woo(f"⚠️ No se pudieron guardar las URLs de producto: {e}")


def sincronizar_tienda_woo(engine, nombre_tienda, wcapi, stock_local_tienda):
    """
    Motor 'Obrero' con observabilidad: Mapea, concilia estrictamente por SKU y emite métricas.
    """
    hora_inicio = datetime.now()
    str_hora_inicio = hora_inicio.strftime('%Y-%m-%d %H:%M:%S')

    log_woo(f"==============================================================")
    log_woo(f"🌐 [{str_hora_inicio}] INICIANDO SINCRONIZACIÓN PARA: {nombre_tienda.upper()}")
    log_woo(f"==============================================================")

    if not stock_local_tienda:
        log_woo(f"ℹ️ OMITIDO: No hay SKUs locales clasificados para {nombre_tienda}.")
        return

    # 1. Descargar y mapear el catálogo web basado 100% en SKUs
    log_woo(f"📥 Descargando y mapeando catálogo web de {nombre_tienda}...")
    
    mapa_simples = {}         # {sku: product_id}
    mapa_variaciones = {}     # {parent_id: {sku: variation_id}}
    nombres_web = {}          # {sku: "Nombre Web (Solo para lectura humana)"}
    woo_skus_totales = set()  # Saco absoluto de todos los SKUs vivos en esta web
    permalinks = {}           # {sku: URL real de la ficha} (las variaciones apuntan a su padre)

    pagina = 1
    while True:
        resp = wcapi.get("products", params={"per_page": 100, "page": pagina})
        
        if resp.status_code not in [200, 201]:
            log_woo(f"❌ ERROR LEYENDO WOOCOMMERCE: (HTTP {resp.status_code}) - Revisa tus permisos.")
            break
            
        items = resp.json()
        if not items: 
            break
            
        for p in items:
            p_id = p["id"]
            p_sku = p.get("sku", "").strip()
            p_type = p.get("type")
            p_title = p.get("name", "Producto sin título")
            p_link = p.get("permalink", "")
            
            if p_type == "variable" and p_sku and p_link:
                permalinks[p_sku] = p_link
            if p_type == "variable":
                if p_id not in mapa_variaciones:
                    mapa_variaciones[p_id] = {}
                v_pagina = 1
                while True:
                    v_resp = wcapi.get(f"products/{p_id}/variations", params={"per_page": 100, "page": v_pagina})
                    v_items = v_resp.json()
                    if not v_items: 
                        break
                    for v in v_items:
                        v_sku = v.get("sku", "").strip()
                        if v_sku:
                            mapa_variaciones[p_id][v_sku] = v["id"]
                            woo_skus_totales.add(v_sku)
                            if p_link: permalinks[v_sku] = p_link
                            
                            opciones = [attr.get('option', '') for attr in v.get('attributes', [])]
                            nombres_web[v_sku] = f"{p_title} ({' '.join(opciones)})".strip()
                    v_pagina += 1
            elif p_sku: 
                mapa_simples[p_sku] = p_id
                woo_skus_totales.add(p_sku)
                if p_link: permalinks[p_sku] = p_link
                nombres_web[p_sku] = p_title
                
        pagina += 1

    log_woo(f"🔗 Mapeo de {nombre_tienda} listo. SKUs totales detectados en la Web: {len(woo_skus_totales)}.")
    guardar_permalinks(engine, nombre_tienda, permalinks)

    # =========================================================================
    # 2. AUDITORÍA CRUZADA DE CONJUNTOS POR SKU
    # =========================================================================
    db_skus_totales = set(stock_local_tienda.keys())

    faltan_en_woo = db_skus_totales - woo_skus_totales  
    faltan_en_db = woo_skus_totales - db_skus_totales   

    with engine.begin() as conn:
        conn.execute(text("DELETE FROM auditoria_skus_woo WHERE tienda = :t"), {"t": nombre_tienda})
        
        for sku_err in faltan_en_woo:
            desc_db = stock_local_tienda[sku_err].get("nombre_ref", "Ítem en Postgres")
            conn.execute(text("""
                INSERT INTO auditoria_skus_woo (tienda, tipo_error, sku, detalle) 
                VALUES (:t, 'FALTA_EN_WOO', :s, :d)
            """), {"t": nombre_tienda, "s": sku_err, "d": desc_db})

        for sku_err in faltan_en_db:
            desc_w = nombres_web.get(sku_err, "Ítem en WordPress")
            conn.execute(text("""
                INSERT INTO auditoria_skus_woo (tienda, tipo_error, sku, detalle) 
                VALUES (:t, 'FALTA_EN_DB', :s, :d)
            """), {"t": nombre_tienda, "s": sku_err, "d": desc_w})

    if faltan_en_woo: log_woo(f"  ⚠️ [FALTA EN WOO]: {len(faltan_en_woo)} SKUs locales no existen en la tienda web.")
    if faltan_en_db:  log_woo(f"  ⚠️ [FALTA EN BD]:  {len(faltan_en_db)} SKUs de la web no están registrados en PostgreSQL.")
    if not faltan_en_woo and not faltan_en_db:
        log_woo("  ✅ CONCILIACIÓN PERFECTA: 100% de match de SKUs entre base de datos y catálogo web.")

    # =========================================================================
    # 3. ENVÍO DE LOTES (Usando el SKU como puente hacia el ID de Woo)
    # =========================================================================
    paquete_simples = []
    for sku, data in stock_local_tienda.items():
        if sku in mapa_simples:
            stock_real = data["total"]
            stock_camino = data["transito"]
            visibilidad = "visible" if (stock_real > 0 or stock_camino > 0) else "hidden"
            
            paquete_simples.append({
                "id": mapa_simples[sku],
                "manage_stock": True,
                "stock_quantity": stock_real,
                "catalog_visibility": visibilidad,
                # SEO: lo que se oculta del catálogo tampoco se indexa en Google
                "meta_data": robots_para_sync(visibilidad == "visible") if "kmlentes" in nombre_tienda else []
            })

    simples_enviados_ok = 0
    simples_objetivo = len(paquete_simples)

    if paquete_simples:
        log_woo(f"🚀 Enviando {simples_objetivo} simples a {nombre_tienda}...")
        lote_tamano = 100
        for i in range(0, len(paquete_simples), lote_tamano):
            lote = paquete_simples[i:i + lote_tamano]
            try:
                resp = wcapi.post("products/batch", {"update": lote})
                if resp.status_code in [200, 201]:
                    simples_enviados_ok += len(lote)
                else:
                    log_woo(f"❌ WooCommerce rechazó el lote simples (HTTP {resp.status_code}): {resp.text}")
            except Exception as e:
                log_woo(f"❌ Error de red en lote simples: {e}")

    # Variaciones
    lotes_variaciones = []
    for parent_id, variaciones in mapa_variaciones.items():
        paq_v = []
        for sku, var_id in variaciones.items():
            if sku in stock_local_tienda:
                paq_v.append({
                    "id": var_id,
                    "manage_stock": True,
                    "stock_quantity": stock_local_tienda[sku]["total"]
                })
        if paq_v: lotes_variaciones.append((parent_id, paq_v))

    vars_enviados_ok = 0
    vars_objetivo = sum(len(p) for _, p in lotes_variaciones)

    if lotes_variaciones:
        log_woo(f"🚀 Enviando variaciones a {nombre_tienda}...")
        for parent_id, paq_v in lotes_variaciones:
            try:
                resp = wcapi.post(f"products/{parent_id}/variations/batch", {"update": paq_v})
                if resp.status_code in [200, 201]:
                    vars_enviados_ok += len(paq_v)
                else:
                    log_woo(f"❌ WooCommerce rechazó el padre #{parent_id} (HTTP {resp.status_code}): {resp.text}")
            except Exception as e:
                log_woo(f"❌ Error de red en variaciones del padre #{parent_id}: {e}")

    # =========================================================================
    # 4. CÁLCULO DE PORCENTAJES RESUMIDOS
    # =========================================================================
    pct_simples = (simples_enviados_ok / simples_objetivo * 100) if simples_objetivo > 0 else 100.0
    pct_vars = (vars_enviados_ok / vars_objetivo * 100) if vars_objetivo > 0 else 100.0
    
    duracion = datetime.now() - hora_inicio

    log_woo(f"📊 RESUMEN DE TAREAS PARA {nombre_tienda.upper()}:")
    log_woo(f"   • Lotes Simples:  {pct_simples:.0f}% completado ({simples_enviados_ok}/{simples_objetivo})")
    log_woo(f"   • Variaciones:    {pct_vars:.0f}% completado ({vars_enviados_ok}/{vars_objetivo})")
    log_woo(f"   • Tiempo tomado:  {str(duracion).split('.')[0]}")

# ==============================================================================
# FUNCIÓN ORQUESTADORA PRINCIPAL
# ==============================================================================
def sync_inventario_completo():
    log_woo("⏳ Extrayendo inventario maestro unificado de PostgreSQL...")
    try:
        with engine.begin() as conn:
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS auditoria_skus_woo (
                    id SERIAL PRIMARY KEY,
                    tienda VARCHAR(50),
                    tipo_error VARCHAR(50),
                    sku VARCHAR(100),
                    detalle VARCHAR(255),
                    fecha_deteccion TIMESTAMP DEFAULT NOW()
                );
            """))

        with engine.connect() as conn:
            query = text("""
                SELECT v.sku, 
                       (COALESCE(v.stock_interno, 0) + COALESCE(v.stock_externo, 0)) AS stock_total,
                       COALESCE(v.stock_transito, 0) AS stock_transito,
                       COALESCE(p.macro_categoria, 'Lentes') AS macro_categoria,
                       CONCAT(COALESCE(p.marca, ''), ' ', COALESCE(p.modelo, ''), ' ', COALESCE(p.nombre, '')) AS nombre_ref
                FROM Variantes v
                JOIN Productos p ON v.id_producto = p.id_producto
                WHERE v.sku IS NOT NULL AND TRIM(v.sku) != ''
            """)
            resultados = conn.execute(query).fetchall()

        stock_lentes, stock_pelucas = {}, {}

        for r in resultados:
            sku = r.sku.strip()
            item_data = {
                "total": r.stock_total, 
                "transito": r.stock_transito,
                "nombre_ref": r.nombre_ref.strip()
            }
            if r.macro_categoria == "Pelucas": stock_pelucas[sku] = item_data
            else: stock_lentes[sku] = item_data

        log_woo(f"📦 Reparto local listo -> LENTES: {len(stock_lentes)} SKUs | PELUCAS: {len(stock_pelucas)} SKUs.")

    except Exception as e:
        log_woo(f"🔥 Error crítico al conectar con PostgreSQL: {e}")
        return

    # --- DISPARO 1: LENTES ---
    url_lentes, key_lentes, sec_lentes = os.getenv("WOO_LENTES_URL"), os.getenv("WOO_LENTES_KEY"), os.getenv("WOO_LENTES_SECRET")
    if url_lentes and key_lentes and sec_lentes:
        wcapi_lentes = API(url=url_lentes, consumer_key=key_lentes, consumer_secret=sec_lentes, version="wc/v3", timeout=60)
        sincronizar_tienda_woo(engine, "Lentes (kmlentes.pe)", wcapi_lentes, stock_lentes)
        # Precio, rebaja, contorno, color, marca y diámetro de los lentes: el panel manda
        try:
            sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "recurrente"))
            try:
                sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
                import vencimientos
                with engine.begin() as conn_promo:
                    vencimientos.aplicar_promos(conn_promo, log=log_woo)
            except Exception as e:
                log_woo(f"⚠️ Promo por vencimiento falló: {e}")
            from sync_lentes_web import sincronizar as sincronizar_datos_lentes
            sincronizar_datos_lentes(aplicar=True, log=log_woo)
        except Exception as e:
            log_woo(f"⚠️ Sincronización de datos de lentes falló: {e}")
        # Fotos subidas desde el panel que aún no llegaron al Synology (sin permiso / NAS apagado)
        try:
            import imagenes_producto
            if imagenes_producto.pendientes_nas():
                imagenes_producto.subir_pendientes_nas(log=log_woo)
        except Exception as e:
            log_woo(f"⚠️ Reintento de fotos al Synology falló: {e}")

    # --- DISPARO 2: PELUCAS ---
    url_pelucas, key_pelucas, sec_pelucas = os.getenv("WOO_PELUCAS_URL"), os.getenv("WOO_PELUCAS_KEY"), os.getenv("WOO_PELUCAS_SECRET")
    if url_pelucas and key_pelucas and sec_pelucas:
        wcapi_pelucas = API(url=url_pelucas, consumer_key=key_pelucas, consumer_secret=sec_pelucas, version="wc/v3", timeout=60)
        sincronizar_tienda_woo(engine, "Pelucas (pelucat.pe)", wcapi_pelucas, stock_pelucas)

    log_woo("🎉 ¡Orquestación de inventario completada!")

if __name__ == "__main__":
    intentos = 0
    max_intentos = 3

    while intentos < max_intentos:
        try:
            sync_inventario_completo()
            break  
        except Exception as e:
            intentos += 1
            log_woo(f"💥 ERROR CRÍTICO INESPERADO: {e}")
            
            if intentos < max_intentos:
                log_woo(f"⏳ Reintentando automáticamente en 30 minutos... (Intento {intentos} de {max_intentos})")
                time.sleep(1800)
            else:
                log_woo(f"🚨 Se alcanzó el límite de {max_intentos} intentos fallidos por un corte mayor. Abortando el script.")