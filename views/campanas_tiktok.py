"""🎵 Panel: Campañas → TikTok (borradores automáticos a la bandeja de @km.lentes)."""
import datetime
import json
import os
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st
from sqlalchemy import text

from database import engine

LIMA = ZoneInfo('America/Lima')


def _cfg(conn):
    from videos.tiktok import config
    return config(conn)


def _guardar(cambios):
    with engine.begin() as conn:
        v = conn.execute(text("SELECT valor FROM ajustes WHERE clave = 'videos_auto'")).scalar()
        d = json.loads(v) if v else {}
        d.update(cambios)
        conn.execute(text("""INSERT INTO ajustes (clave, valor) VALUES ('videos_auto', :v)
            ON CONFLICT (clave) DO UPDATE SET valor = EXCLUDED.valor"""), {'v': json.dumps(d, ensure_ascii=False)})


def _cuenta(tk):
    with st.container(border=True):
        st.markdown("**🔗 Cuenta conectada**")
        if not tk.conectado():
            st.warning("TikTok no está conectado.")
        else:
            try:
                c = tk.cuenta()
                c1, c2 = st.columns([1, 6])
                if c.get('creator_avatar_url'):
                    c1.image(c['creator_avatar_url'], width=64)
                inf = tk.info_tokens() or {}
                c2.markdown(f"**{c.get('creator_nickname', '')}** (@{c.get('creator_username', '')})  \n"
                            f"Permisos: {inf.get('scope', '')}  \n"
                            f"El acceso se renueva solo hasta el {inf['refresh_vence']:%d/%m/%Y}." if inf else '')
            except Exception as e:
                st.error(f"No se pudo consultar la cuenta: {e}")
        with st.expander("🔄 Conectar o reconectar la cuenta" if tk.conectado() else "🔗 Conectar la cuenta de TikTok",
                         expanded=not tk.conectado()):
            st.markdown("1. Pulsa **Generar enlace** y ábrelo en el navegador donde tienes iniciada la sesión de TikTok de KM Lentes.\n"
                        "2. Acepta los permisos. TikTok te llevará a `kmlentes.pe/tiktok-callback/…`.\n"
                        "3. Copia la **dirección completa** de esa página y pégala abajo (el código vence en pocos minutos).")
            if st.button("Generar enlace", key="tt_link"):
                st.session_state['tt_enlace'] = tk.enlace_autorizacion()
            if st.session_state.get('tt_enlace'):
                st.link_button("Abrir TikTok para autorizar", st.session_state['tt_enlace'])
                st.code(st.session_state['tt_enlace'], language=None)
            url = st.text_input("Dirección a la que te llevó TikTok", key="tt_cb", placeholder="https://kmlentes.pe/tiktok-callback/?code=…")
            if st.button("Conectar", type="primary", key="tt_conectar", disabled=not url):
                try:
                    tk.canjear_url(url)
                    st.session_state.pop('tt_enlace', None)
                    st.success("✅ Cuenta conectada.")
                    st.rerun()
                except Exception as e:
                    st.error(str(e))
            if tk.conectado() and st.button("Desconectar TikTok", key="tt_desc"):
                tk.desconectar()
                st.rerun()


def render_tab_tiktok():
    from videos import tiktok as tk
    with engine.begin() as conn:
        tk.asegurar_tabla(conn)
        cfg = _cfg(conn)

    st.subheader("🎵 TikTok: borradores automáticos")
    st.caption("Cada día se generan 2 videos solo para TikTok: **10 lentes naturales** (mañana) y **10 de fantasía** (tarde), "
               "con stock en tienda y/o proveedor. A su hora se suben a la **bandeja de borradores** de la cuenta y te llega "
               "por WhatsApp el texto sugerido; tú lo pegas y publicas desde la app (ahí puedes poner un sonido de moda). "
               "Mientras la app de TikTok esté en Sandbox no se puede publicar directo en público.")
    _cuenta(tk)

    # ---------- hoy
    hoy = datetime.datetime.now(LIMA).date()
    with engine.connect() as conn:
        df = pd.read_sql(text("""SELECT t.id, v.caso, v.archivo, v.skus, v.musica, v.duracion, t.programado, t.enviado,
                                        t.estado, t.intentos, t.resultado, t.avisado
                                 FROM tiktok_publicaciones t JOIN videos_generados v ON v.id = t.id_video
                                 WHERE t.fecha = :f ORDER BY t.programado"""), conn, params={'f': hoy})
    with st.container(border=True):
        st.markdown(f"**📅 Videos de hoy ({hoy:%d/%m})**")
        if df.empty:
            st.info("Todavía no hay videos de TikTok para hoy (se generan a las 5:35 am).")
        for r in df.itertuples():
            if pd.notna(r.avisado):
                est = f"✅ en la bandeja y avisado por WhatsApp a las {pd.Timestamp(r.avisado):%H:%M}"
            elif pd.notna(r.enviado):
                est = f"⏳ subido a las {pd.Timestamp(r.enviado):%H:%M}, TikTok lo está procesando (el aviso sale al llegar a la bandeja)"
            elif (r.intentos or 0) >= 3:
                est = "❌ falló"
            else:
                est = f"⏳ se envía a las {pd.Timestamp(r.programado):%H:%M}"
            with st.expander(f"{tk.CASOS_TIKTOK.get(r.caso, r.caso)} — {float(r.duracion or 0):.0f} s  |  {est}"):
                c1, c2 = st.columns([1, 1.3])
                with c1:
                    if r.archivo and os.path.exists(r.archivo):
                        st.video(r.archivo)
                with c2:
                    st.write("**Lentes:** " + ', '.join(r.skus or []))
                    st.text_area("Texto sugerido", tk.texto_sugerido(cfg, r.caso), height=130, key=f"tt_txt_{r.id}")
                    if r.resultado and pd.isna(r.enviado):
                        st.caption(f"Último error: {r.resultado}")
                    if pd.isna(r.enviado) and st.button("📤 Enviar ahora a la bandeja", key=f"tt_env_{r.id}"):
                        ahora = datetime.datetime.now(LIMA).replace(tzinfo=None)
                        with engine.begin() as conn:
                            conn.execute(text("UPDATE tiktok_publicaciones SET programado = :t, intentos = 0 WHERE id = :i"),
                                         {'t': ahora, 'i': r.id})
                        logs = []
                        with st.spinner("Subiendo a TikTok…"):
                            tk.enviar_pendientes(engine, log=logs.append)
                        for l in logs:
                            st.write(l)
                    if pd.notna(r.enviado) and r.archivo and os.path.exists(r.archivo) and \
                            st.button("🔁 No lo veo en TikTok: volver a enviarlo", key=f"tt_re_{r.id}",
                                      help="Lo sube otra vez a la bandeja (te llega una notificación nueva de TikTok)."):
                        with st.spinner("Subiendo a TikTok…"):
                            try:
                                pid = tk.subir_borrador(r.archivo)
                                est_r, fr = tk.esperar_estado(pid)
                                with engine.begin() as conn:
                                    conn.execute(text("UPDATE tiktok_publicaciones SET publish_id = :p, resultado = :r WHERE id = :i"),
                                                 {'p': pid, 'r': f'reenviado {est_r} {fr}'.strip(), 'i': r.id})
                                if est_r == 'SEND_TO_USER_INBOX':
                                    st.success("✅ Reenviado: ya está en la bandeja de TikTok.")
                                else:
                                    st.warning(f"Subido; TikTok responde: {est_r} {fr}")
                            except Exception as e:
                                st.error(f"No se pudo reenviar: {e}")

    # ---------- configuración
    with st.form("form_tiktok"):
        st.markdown("**⚙️ Configuración**")
        activo = st.toggle("Generar y enviar los 2 videos diarios a TikTok", value=bool(cfg.get('tiktok_activo', True)))

        def t(s):
            h, m = (int(x) for x in s.split(':'))
            return datetime.time(h, m)
        c1, c2, c3 = st.columns(3)
        h_nat = c1.time_input("🌿 Naturales (mañana)", t(cfg['tiktok_hora_naturales']))
        h_fan = c2.time_input("🔥 Fantasía (tarde)", t(cfg['tiktok_hora_fantasia']))
        tel = c3.text_input("WhatsApp que recibe el aviso", cfg.get('tiktok_aviso_tel', ''))
        txt_nat = st.text_area("Texto sugerido — naturales", cfg['tiktok_texto_naturales'], height=110)
        txt_fan = st.text_area("Texto sugerido — fantasía", cfg['tiktok_texto_fantasia'], height=110)
        st.caption("Sin WhatsApp, teléfonos ni enlaces (TikTok lo penaliza): usa «escríbenos». En Facebook/Instagram se agregan solos la web y el WhatsApp.")
        guardar = st.form_submit_button("💾 Guardar TikTok", type="primary")
        if guardar and (tk.pide_otra_plataforma(txt_nat) or tk.pide_otra_plataforma(txt_fan)):
            st.error(tk.AVISO_PROHIBIDO)
        elif guardar:
            _guardar({'tiktok_activo': activo, 'tiktok_hora_naturales': h_nat.strftime('%H:%M'),
                      'tiktok_hora_fantasia': h_fan.strftime('%H:%M'), 'tiktok_aviso_tel': tel.strip(),
                      'tiktok_texto_naturales': txt_nat.strip(), 'tiktok_texto_fantasia': txt_fan.strip()})
            st.toast("✅ TikTok guardado (las horas nuevas aplican desde mañana).")
            st.rerun()
