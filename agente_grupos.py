"""
agente_grupos.py — Claude atiende grupos de WhatsApp de trabajo (cron cada minuto).

Idea: los avances e información de cada proceso se mandan a un grupo propio. Las líneas KM (principal)
y LENTES (default) son «Claude»; cualquier otro participante es un humano. Cuando un humano escribe:
  1. Todos los mensajes nuevos del grupo se marcan como leídos (en la base y en el celular de cada línea).
  2. Si hay texto, Claude (CLI `claude -p`) lo lee con el contexto del grupo, ejecuta SOLO las acciones
     de ese grupo (una herramienta de línea de comandos propia, p. ej. shalom_cli.py) y responde en el
     grupo desde la línea KM. Lo que no tenga que ver con el objetivo del grupo se rechaza con amabilidad.
  Las fotos sin texto no pasan por aquí: las procesa el proceso del grupo (p. ej. guias_shalom.py).

Para sumar un grupo nuevo: agregarlo a AGENTES con su objetivo y su herramienta.

Tablas: agente_grupos (último mensaje atendido por grupo), agente_grupos_log (pedido, respuesta, costo).

Uso:
    python agente_grupos.py                 # lo que corre el cron
    python agente_grupos.py --probar "Seguimiento shalom" "¿qué guías faltan pagar?"   # sin tocar el grupo
"""
import json
import os
import subprocess
import sys
from datetime import datetime

import requests
from dotenv import load_dotenv
from sqlalchemy import text

RAIZ = os.path.dirname(os.path.abspath(__file__))
load_dotenv(os.path.join(RAIZ, ".env"))

from database import engine
from waha_motor import url_waha, headers_waha
import grupos_wsp

CLAUDE = os.path.expanduser("~/.local/bin/claude")
MODELO = "sonnet"
SESIONES = ["principal", "default"]
LINEA_RESPUESTA = "principal"
HISTORIAL = 30                 # mensajes previos del grupo que ve Claude
TIMEOUT = 900                  # registrar en Shalom tarda ~1 min por venta
SIN_TEXTO = ("📷 Archivo Multimedia", "🎥", "🎵", "📄", "🖼")

AGENTES = {
    "Seguimiento shalom": {
        "herramienta": "./shalom_cli.py",
        "fotos_del_proceso": True,     # foto de guía + texto (clave nueva, fecha de llegada) → guias_shalom.py
        "objetivo": (
            "Envíos por agencia Shalom de KM Lentes: guías (fotos de la guía que se suben al grupo; se leen solas y se "
            "envían al cliente con su clave), registro de envíos en Shalom PRO, rastreo (en destino / entregado), "
            "pago del flete en Shalom, códigos/N° de orden y agencias de destino de los clientes."),
        "notas": (
            "- Las fotos de guías las procesa otro proceso cada minuto: si alguien sube una foto, no hagas nada con ella; "
            "el resultado (enviada o «por revisar» con el motivo) aparece en el grupo. El texto que va junto a la foto "
            "(clave nueva y fecha de llegada cuando el registro se hizo a mano) también lo usa ese proceso.\n"
            "- «enviar-guia» le escribe al cliente (foto + clave + recordatorio): úsalo solo si te lo piden y estás "
            "seguro de la venta; si hay varias posibles, pregunta.\n"
            "- «registrar» crea el envío en Shalom de verdad (1 min aprox., y luego el aviso llega solo al grupo). "
            "Antes revisa con «plan»; si el plan tiene problemas, dilos en vez de registrar.\n"
            "- «cambiar-codigo» verifica en Shalom antes de guardar.\n"
            "- Para nombres de agencias usa siempre el nombre exacto que devuelve «agencias»."),
    },
    "SEO": {
        "herramienta": "./seo_cli.py",
        "objetivo": (
            "SEO y presencia en Google de kmlentes.pe: revisión semanal (velocidad, Search Console, Shopping/Merchant "
            "Center, reseñas), blog, búsquedas de Google → página que debe atraerlas, y los pendientes de SEO del usuario."),
        "notas": (
            "- Los pendientes tienen número (#id). Si el usuario dice que hizo uno («el #3 ya está», «ya subí las fotos de "
            "Himalaya»), márcalo con «hecho»; si no queda claro cuál es, pregunta mostrando la lista.\n"
            "- Los avisos del reporte del panel llevan letra (A12): míralos con «avisos» y, si el usuario dice que uno ya está, "
            "ciérralo con «aviso-listo».\n"
            "- Desde aquí NO se cambia la web (páginas, títulos, artículos nuevos, snippets, productos). Si piden algo así, "
            "anótalo con «pedir» y responde que lo hará la revisión del sábado y avisará en el grupo. Si es urgente, "
            "dilo: David puede pedírmelo directamente en Claude Code.\n"
            "- Si responde a una pregunta sobre búsquedas («pupilentes baratos → la página de precios»), regístralo con "
            "«fijar-busqueda» usando el tema exacto que da «busquedas».\n"
            "- «publicar»/«programar» solo para artículos ya escritos y solo si lo piden."),
    },
    "Revisión Eservice": {
        "herramienta": "./eservice_cli.py",
        "objetivo": (
            "E-service, el courier motorizado de KM Lentes (grupo «K&M Ventas Virtuales Sac - E-service»): sus entregas, "
            "lo que cobró, los cuadres diarios, los pagos y abonos entre E-service y la tienda, y el saldo."),
        "notas": (
            "- Solo E-service: otros couriers (InDriver, Shalom…) no se ven aquí.\n"
            "- Desde aquí NO se escribe al grupo del motorizado ni a clientes. El agradecimiento al cliente lo manda el "
            "proceso automático cuando una entrega queda OK; «entrega-ok» solo si el usuario confirma que se entregó y cobró.\n"
            "- «sin-accion» si el usuario pide no tocar una venta o no escribir al cliente.\n"
            "- «pago» solo para pagos/abonos que no tienen captura en el grupo de E-service (si la captura existe, ya cuenta).\n"
            "- «corte» solo si el usuario confirma expresamente cuál es el saldo real; muestra el antes y el después.\n"
            "- Saldo positivo = E-service nos debe; negativo = debemos pagarle (a Iván Alarco, 978023938)."),
    },
    "Redes sociales": {
        "id": "120363432968698149@g.us",       # por id: el grupo se puede renombrar
        "herramienta": "./redes_cli.py",
        "objetivo": (
            "Redes sociales de KM Lentes: TikTok (@km.lentes: los 2 borradores automáticos diarios, naturales en la mañana y "
            "fantasía en la tarde, que el usuario publica a mano; sus textos, horarios y métricas) y Facebook/Instagram "
            "(publicación automática, mensajes sin responder y resumen semanal)."),
        "notas": (
            "- TikTok está en modo borrador: Claude no puede publicar; el usuario publica desde la app con el texto sugerido.\n"
            "- Cada lente del video lleva su número (#n); la página kmlentes.pe/videos (recurrente/pagina_videos.py, diaria 07:05) "
            "lista los lentes de los videos de los últimos 14 días con ese número, precio y enlace. TikTok Shop / enlaces de "
            "producto NO están disponibles en Perú: recurrente/tiktok_shop_revision.py lo revisa el día 3 de cada mes y avisa aquí.\n"
            "- En TikTok NUNCA WhatsApp, teléfonos ni la web (ni en el texto ni en el video): TikTok penaliza pedir cambiar de plataforma; "
            "solo «escríbenos» o similar. En Facebook/Instagram la web y el WhatsApp se agregan solos.\n"
            "- Publicidad pagada (Google Ads): «publicidad» da chats, ventas, costos y ganancia. Si el usuario escribe cuánto lleva "
            "gastado, usa «publicidad-gasto» (US$, total acumulado de la campaña, no el del día; si no está claro cuál es, pregunta). "
            "Si dice que una venta vino del anuncio, o que no, usa «publicidad-venta». Claude no puede cambiar la campaña desde aquí.\n"
            "- Si piden el texto para copiar, responde SOLO con el texto (sin nada más) para que sea fácil de copiar.\n"
            "- Cambiar texto, hora o apagar los borradores solo si lo piden; muestra el antes y el después.\n"
            "- Los videos con publicidad pagada se excluyen del análisis: márcalos con «promocionado» si el usuario lo dice.\n"
            "- Facebook/Instagram: solo consultas (última publicación, mensajes sin responder, resumen). Los mensajes de "
            "clientes se responden en Meta Business Suite; cambios de cómo se publica o se arma el video los ve David con "
            "Claude Code (anótalo en tu respuesta)."),
    },
    "Pedidos": {                      # antes «Pedidos web» (renombrado el 17-dic)
        "id": "120363434927950608@g.us",
        "herramienta": "./pedidos_cli.py",
        "objetivo": (
            "Pedidos de KM Lentes: los de la tienda web kmlentes.pe (registro automático en el panel, confirmación del "
            "cliente por WhatsApp, alertas de stock, datos para el courier, lista de clientes con adelanto) y las ventas que "
            "se registran solas con un pago Yape (preventas convertidas, adelantos y pagos completos aplicados, pagos de "
            "clientes que aún no tienen venta) y los seguimientos a clientes «Interesado en venta» sin conversación."),
        "notas": (
            "- Avisos 💜/📸 = ventas o pagos que se registraron solos con un Yape (ya están hechos). «Falta elaborar la venta» = "
            "el cliente pagó y no hay venta ni preventa: se hace en el panel.\n"
            "- «preventas» muestra las preventas abiertas; «ventas-auto» lo que se registró solo con Yape en los últimos días.\n"
            "- Avisos «🛒 Pedido #N» con «Mensaje para el cliente» esperan aprobación. Si el usuario responde «conforme» / «ok, "
            "envía» / «dale», usa «aprobar N» (el #N está en el mensaje citado; si no cita y hay varios en «por-aprobar», "
            "pregunta cuál). «descarta», «no lo envíes», «lo veo yo» → «descartar N». Si pide cambiar el mensaje o el pedido, "
            "no lo apruebes: dile que lo corrija en el panel o que lo atienda en el chat y descártalo si lo pide.\n"
            "- Avisos «💬 Seguimiento #N» = clientes «Interesado en venta» sin conversación en 2 días, con un mensaje "
            "redactado por Claude. «conforme» / «envíalo» / «dale» → «seguimiento-enviar N»; «descarta» / «lo veo yo» → "
            "«seguimiento-descartar N» (el #N está en el mensaje citado; si no cita y hay varios en «seguimientos», pregunta "
            "cuál). No confundas «Seguimiento #N» con «Pedido #N». Si pide cambiar el texto, no lo envíes: que le escriba "
            "desde el chat del panel y descártalo.\n"
            "- Avisos «📍 Envío de la venta N» = 10 minutos después de convertirse una preventa en venta, el sistema le confirma o "
            "le pide al cliente sus datos de envío y registra lo que responda. Son informativos: no hay nada que aprobar.\n"
            "- Los pedidos se registran solos cada 5 min; desde aquí no se crean, anulan ni editan ventas (eso en el panel).\n"
            "- «confirmar» solo si el usuario dice que el cliente confirmó (por llamada u otro medio); muestra los datos para "
            "el courier que devuelve.\n"
            "- Para escribirle al cliente o cancelar, indícale que lo haga desde el chat del panel."),
    },
    "Inventario": {
        "id": "120363434936845671@g.us",
        "herramienta": "./inventario_cli.py",
        "objetivo": (
            "Inventario de KM Lentes: stock propio, stock del proveedor (se actualiza 7:40 y 14:40 desde su hoja), "
            "modelos nuevos del proveedor sin código KM, el pedido de compra al proveedor (Zigma) y fechas de vencimiento en los estantes."),
        "notas": (
            "- «mapear» solo cuando el usuario diga a qué SKU corresponde un modelo nuevo del proveedor (o lo confirme si "
            "tú lo propones con «stock»/«mapeo»). Crear productos nuevos o mover stock propio entre estantes se hace en el panel.\n"
            "- «proveedor sí tiene» = está en su hoja, que NO dice cuántos hay; nunca afirmes una cantidad suya. «propio» = lo que hay en "
            "la tienda. Si piden muchos pares del mismo lente (bloque 📞 de la lista), hay que preguntarle a Zigma antes de "
            "prometerlo al cliente; el «conforme» sigue enviando la lista normalmente. Con los líquidos no hace falta.\n"
            "- PEDIDO AL PROVEEDOR (Zigma): lo vendido que falta pedir entra solo a la lista. Si preguntan qué hay que pedir → "
            "«lista-zigma». Si piden sumar modelos → busca el SKU con «stock» y usa «agregar»; «que sean N» → «cantidad»; «saca X» → "
            "«quitar». Sin cantidad = 1 unidad. Lentes sin medida salvo que digan una (SKU base o -0000). Si un nombre calza con "
            "varios productos, pregunta cuál y no agregues ese todavía.\n"
            "- Tras cada cambio responde con la lista que imprime el comando, TAL CUAL y completa (líneas «* Xu Producto Compra»): "
            "es exactamente lo que recibirá el proveedor. Nunca armes esas líneas tú.\n"
            "- AGREGAR DESPUÉS DE ENVIAR: es normal que otro cliente pida algo cuando la lista ya se envió. Usa «agregar» como siempre: "
            "mientras no salga la moto, al dar conforme se suma al mismo pedido (la lista ya lo dice). «¿qué lleva el pedido?» → "
            "«pedido-zigma».\n"
            "- «ya se lo pedí a Zigma» / «lo agregué en su grupo», o «sí, súmalo» a un aviso 👀 → «ya-pedido» (lo anota sin escribirle a "
            "Zigma). «Zigma no tiene X» / «X está agotado» de algo ya pedido, o «sí, sácalo» a un aviso ⚠️ → «agotado»; si era para un "
            "cliente, dilo siempre. Si al recibir dicen que algo no vino: «agotado» si Zigma no lo tiene, «--falto» solo si lo mandará después.\n"
            "- «ya pedí el motorizado» / «ya viene el pedido» / «regístralo en camino» → «en-camino» (suma el pedido enviado a Zigma a "
            "«En Camino» en Compras) y responde con lo que imprime. Si luego dicen cuánto costaron, «costo» solo con los montos que "
            "digan, nunca supuestos; «el motorizado cobró X», o un monto suelto («14») como respuesta a tu "
            "pregunta por la moto → «motorizado» (también lo registra en camino: no uses además «en-camino»). Si dicen que Zigma cambió "
            "el precio de los lentes sin medida, con medida o estuches simples → «precios-zigma TIPO=MONTO» (próximas compras); el de un "
            "producto suelto, como un líquido → «costo». \n"
            "- «recibido conforme» / «llegó todo» → «recibir» (cierra el ciclo: pasa el pedido en camino al stock y separa lo ya vendido) y "
            "responde con lo que imprime, SIEMPRE con la pregunta de la ubicación si la trae. Cuando digan dónde va («los multimax en "
            "frascos, el Himalaya en 05A, vence 11/2027») → «ubicar» (nombres de ubicación exactos; «frascos» = 00FRASCOS; «donde "
            "siempre» = la última vez). Usa solo ubicaciones y vencimientos que te digan; si falta la de algún producto, ubica los "
            "demás y pregunta por ese. Si ya lo dicen junto con «recibido conforme», primero «recibir» y luego «ubicar». Si dicen que faltó algo → «recibir … --falto SKU=N» (lo que no llegó sigue en camino). Un "
            "«conforme» solo es recepción si responde a un mensaje de compra en camino; si no está claro si aprueba una lista nueva o "
            "una recepción, pregunta. «ya llegó» sin decir que está conforme: pregunta si llegó completo.\n"
            "- 📒 CUENTA CON ZIGMA: «¿cuánto le debo a Zigma?» → «cuenta-zigma» y copia la salida. Las compras entran solas; «ya le pagué "
            "232 a Zigma» → «pago-zigma» (con --operacion si la dan) solo si dicen que YA pagaron y el monto; «le pagué todo» = el "
            "saldo que muestre «cuenta-zigma». Compraron algo de Zigma que no está en el inventario → «cargo-zigma». La moto no "
            "entra en esta cuenta.\n"
            "- 🧴 Líquido de contacto: siempre debe haber en la tienda. Cuando la lista trae la recomendación, inclúyela en tu "
            "respuesta. «agrega el líquido» / «sí, el líquido» → «agregar» con el SKU y la cantidad sugeridos (o la que digan). No lo "
            "agregues sin que lo pidan; si dicen «conforme» sin mencionarlo, la lista se envía tal como está.\n"
            "- «conforme» / «envíalo» / «mándalo» referido a la lista → «enviar-zigma», confirma que se envió y SIEMPRE termina "
            "preguntando cuánto cobra el motorizado. Un «ok», «gracias» o "
            "«genial» NO autoriza: pregunta. Si en el mismo mensaje piden un cambio y dicen conforme, haz el cambio, muestra la lista "
            "y pide el conforme. Si el comando dice que la lista cambió, muéstrala con «lista-zigma» y no la envíes sin otro "
            "conforme. Si dice que WhatsApp no confirmó, no reintentes: avísalo."),
    },
    "Revisión Yape": {
        "id": "120363433064282398@g.us",
        "herramienta": "./yape_cli.py",
        "objetivo": (
            "Pagos Yape que llegan al 986 203 398: a qué venta corresponde cada uno, de dónde viene si no está claro, "
            "y cuáles no son del negocio (se ignoran)."),
        "notas": (
            "- Cada Yape se avisa solo con su número (#id). Si el usuario responde a un aviso, el #id está en el mensaje citado.\n"
            "- «es de la venta X» → «asociar»; «descuéntalo»/«sí, cóbralo» → «cobrar» (baja el saldo pendiente de la venta); "
            "«ignóralo»/«es personal» → «ignorar». Si responde «sí» a un «Posible», asocia esa venta.\n"
            "- «siempre ignora a X» / «X nunca es del negocio» → «ignorar-siempre» con el nombre tal como lo muestra Yape "
            "(sus Yapes ya no se avisan).\n"
            "- Los pagos llegan por el celular y por correo (BCP / Yape); uno que llega por ambos se guarda una sola vez. Si un aviso "
            "dice «Puede ser el mismo que #N», ese pago NO está contado: «es otro pago» → «es-otro-pago ID»; «es el mismo» → "
            "«es-el-mismo ID». Con un «sí» a secas, pregunta cuál de las dos.\n"
            "- Si no te dicen el #id y hay varios pendientes, pregunta cuál.\n"
            "- Preventas (proformas): si llega su pago con el nombre del cliente se convierten solas. Si el aviso dice «Posible» "
            "con una preventa y el usuario responde «conviértela»/«sí», usa «convertir-preventa ID_YAPE ID_PREVENTA» (ya descuenta "
            "el Yape del saldo: no uses «cobrar» después). Si dice qué hay que pedir al proveedor, repítelo en tu respuesta.\n"
            "- Avisos 📸 = captura de Yape que mandó un cliente, ya cotejada (monto y código) con el Yape recibido: ya se convirtió "
            "la preventa o se descontó el saldo según dice el aviso. Si dice «parece que ya lo registraste» y responden «descuéntalo», "
            "usa «cobrar». Si dice «falta elaborar la venta», la venta se hace en el panel (no desde aquí).\n"
            "- Para investigar usa clientes, ventas, preventas, chats, pedidos-web y eservice."),
    },
    "Claude": {
        "id": "120363435188404161@g.us",
        "herramienta": "./claude_consumo.py",
        "objetivo": (
            "El consumo de Claude de los procesos automáticos de KM Lentes: cuánto en total, en qué procesos y modelos, "
            "cómo cambia por día o semana, y cómo se podría consumir menos."),
        "notas": (
            "- Las cifras son el EQUIVALENTE a precio de API (US$), sirven para comparar; si la cuenta usa un plan de Claude no "
            "es lo que se cobra. Dilo cuando hables de dinero.\n"
            "- Solo se miden los procesos automáticos (E-service, guías, Yape, agentes de los grupos, perfiles, Mercado Libre…). "
            "Las conversaciones de David con Claude Code NO se incluyen (pedido suyo): no las menciones ni las estimes.\n"
            "- Usa «proceso» para el detalle de uno (modelo, llamadas, costo por llamada, días).\n"
            "- Solo consultas: no cambies modelos ni procesos desde aquí; si sugiere un cambio, lo ve David con Claude Code."),
    },
    "Balance Mensual": {
        "id": "120363435132882258@g.us",
        "herramienta": "./balance_mensual.py",
        "objetivo": (
            "El balance mensual de KM Lentes: ingresos, costos, gastos, publicidad y sus efectos, y ganancia. El reporte sale solo "
            "el día 1 con el mes anterior completo."),
        "notas": (
            "- Usa «resumen», «gastos» o «ventas» (con AAAA-MM si nombran un mes) y responde corto con las cifras que dan; no inventes.\n"
            "- Si dicen qué es una compra («la #50 es mercadería», «la 23 no va»), usa «clasificar» y di cómo queda la ganancia. Mercadería "
            "no se resta porque ya se cuenta el costo de lo vendido.\n"
            "- Comisión de tarjeta de una venta («la comisión de la 700 fue 5.80», «la 700 no tuvo comisión») → «comision 700 5.80» o «comision 700 0».\n"
            "- «enviar» solo si piden volver a mandar el reporte con el Excel.\n"
            "- Los costos de productos se anotan en el grupo de Inventario y las compras sin documento en «SUNAT»: dilo si lo piden aquí."),
    },
    "SUNAT": {
        "herramienta": "./sunat_cli.py",
        "fotos_del_proceso": True,     # foto/PDF de factura (+ texto) → facturas_compra.py
        "objetivo": (
            "Boletas electrónicas SUNAT de KM Lentes: la emisión automática diaria (5:00) en SEE-SOL, sus límites, "
            "las ventas sin boleta y los problemas de registro (boletas por revisar, errores, ventas que no cuadran). "
            "También las FACTURAS DE COMPRA de los proveedores (llegan del correo Gmail o como foto/PDF a este grupo) "
            "y su registro en el Synology."),
        "notas": (
            "- Desde aquí NO se emiten boletas: las emite la corrida de las 5:00 o el botón del panel "
            "(Ventas → Facturación Individual → Boletas automáticas).\n"
            "- «Por revisar» = falló justo tras pulsar Emitir y no se sabe si salió. Si el usuario dice que sí salió y da el "
            "número (EB01-…), usa «boleta-emitida»; si dice que no salió, «no-salio».\n"
            "- Cambia límites con «config» solo si te lo piden con el valor claro; confirma el antes y el después.\n"
            "- Declaración mensual: desde el día 5 se recuerda cada día hasta que el usuario diga que ya la hizo. Si lo dice "
            "(«ya la declaré», «listo lo de SUNAT»), usa «declaracion-hecha» (con el periodo AAAA-MM si nombra un mes; sin "
            "periodo marca todas las pendientes) y confírmale qué mes quedó.\n"
            "- Las ventas con «el detalle suma … y el total es …» o «sin productos con precio» se corrigen en el panel "
            "(Ventas): explica qué no cuadra.\n"
            "- Compras: las fotos/PDF que mandan al grupo las lee y registra otro proceso (facturas_compra.py) y confirma "
            "solo; tú no las proceses. Con sustento = factura o boleta a nombre del RUC 10432992883; lo demás queda «sin "
            "sustento» pero suma para el total de compras del mes (la categoría del Nuevo RUS se calcula con todas las "
            "compras). Usa «facturas», «factura ID» y «factura-corregir» cuando pregunten o den datos para corregir una "
            "«por revisar» (p. ej. «la 3 es F001-456 del 12/12»); --aceptar solo si el usuario dice que igual se registre. "
            "Si el usuario escribe una compra SIN documento ni foto («compré 300 de lentes al proveedor el 18»), anótala con "
            "«compra-manual» (fecha AAAA-MM-DD; si no dice el día, pregunta) y confirma lo anotado.\n"
            "- Gastos «por confirmar» (consumos de tarjeta BCP y reembolsos de AliExpress del correo personal; el mensaje "
            "«❓ Compras por confirmar» los lista con #id): cuando el usuario responda («#13 sí», «no #14 #17», «los de botica "
            "no»), usa «compra-confirmar si|no ID…» y confirma qué quedó. Solo cuentan los gastos del negocio (mercadería, "
            "publicidad, dominio, servidores, envíos).\n"
            "- Duplicados: un pago con tarjeta y su comprobante (factura/boleta que llega después o antes) son la misma "
            "compra; el proceso los une solo («🔗 …») o pregunta cuál es («❓ La compra #X podría ser…»). Si el usuario dice "
            "«#24 es la #20» usa «compra-unir 20 24» (primero el pago sin sustento, luego el comprobante); si dice «#20 es otra» "
            "usa «compra-separar 20»."),
    },
    "Cotización X mayor": {
        "id": "120363414242930854@g.us",       # por id: el grupo se puede renombrar
        "herramienta": "./cotizacion_cli.py",
        "fotos": "/tmp/cotizaciones",          # puede mirar (Read) las fotos de chats y del grupo guardadas ahí
        "objetivo": (
            "Cotizaciones por mayor de KM Lentes: armar la lista de lentes que pidió un cliente (normalmente capturas de "
            "kmlentes.pe con el código del lente entre paréntesis, p. ej. «(NL211A)», y la cantidad que escribe después), "
            "ver si cada uno está en nuestro stock o lo tiene el proveedor, y mandar el Excel con la lista al grupo."),
        "notas": (
            "- Si te dan un teléfono, lee su chat con «chat» (por defecto últimos 7 días; usa --desde si dicen otra fecha). "
            "Mira CADA foto con la herramienta Read (ruta que muestra «chat») y saca el código del lente: el que aparece "
            "entre paréntesis en el nombre o en el recuadro de la foto. Si el código se ve cortado, búscalo con «buscar» "
            "(modelo + color) y confírmalo con «stock».\n"
            "- La cantidad es el texto que escribe el cliente después de cada foto o grupo de fotos («1», «1 de cada uno»). "
            "Si una captura muestra varios lentes (listado de la tienda) y no está claro cuál quiere, NO lo sumes: va en "
            "--confirmar. Si mandó el mismo lente dos veces, súmalo UNA vez y pregunta en --confirmar si quiere dos; igual si el lente tiene versión con medida y "
            "no dijo medida (se cotiza sin medida).\n"
            "- SIEMPRE sin medida salvo que el cliente diga la medida: el código base (NL001C) es sin medida; con medida "
            "es NL001C-0150 (-1.50).\n"
            "- Excel (David manda al cliente solo las columnas A–E): debajo de la lista va el resumen por PRECIO BASE "
            "(precio regular, no el rebajado): una fila por precio con la cantidad sumada, el precio por mayor y el total "
            "(cantidad × precio), y el TOTAL general (suma). P. ej. 16 lentes de S/55 a S/33 = 528; si además hay 1 esclera "
            "de otro precio base a S/70, otra fila → TOTAL 598. El precio por mayor lo da David («déjale a 33») → "
            "--precio-mayor 55=33 (uno por cada precio base). Si no lo dio, manda el Excel sin él (celda amarilla) y "
            "pregúntale el precio para cada precio base; cuando lo dé, vuelve a mandar el Excel completo.\n"
            "- Cuando tengas la lista, manda SIEMPRE el Excel (y el PDF para el cliente, que sale solo) con «enviar-excel» (cliente, teléfono, destino si se sabe, "
            "cada --item SKU:CANT, lo dudoso con --confirmar y las observaciones con --obs). Tu respuesta final es el "
            "mensaje que acompaña al Excel (la lista completa ya va en el Excel, NO la repitas): 1) *Pedir al proveedor:* las líneas «* Xu Nombre» que imprime «enviar-excel» en PEDIR AL PROVEEDOR, "
            "copiadas TAL CUAL (X = unidades a pedir; nombre = Nombre Proveedor de Compras o «Producto - SKU»); "
            "2) *No lo tenemos ni el proveedor:* las líneas de NO LO TENEMOS NI EL PROVEEDOR tal cual (ya van resaltadas), "
            "o «ninguno»; luego, si no dice «ninguno», el bloque 📞 de CONSULTAR CANTIDAD AL PROVEEDOR tal cual; 3) total por mayor (cantidad × precio por cada precio base y el TOTAL); 4) por confirmar y "
            "observaciones. Nada de tablas con |.\n"
            "- «enviar-excel» manda además, aparte, el MENSAJE PARA EL CLIENTE (plantilla fija: saludo, pares sin medida, "
            "precio por mayor, total, envío, pago adelantado por agencia con despacho al día siguiente, Yape y datos de quien "
            "recoge) para que David lo reenvíe. Pásale con --pregunta las dudas que hay que hacerle AL CLIENTE, redactadas "
            "para él con trato de usted (p. ej. «Los modelos California Brown y Green los envió dos veces, ¿desea 1 o 2 pares "
            "de cada uno?»). --destino = agencia y ciudad («Marvisur Huacho»). El envío va gratis salvo que David diga que "
            "lo paga el cliente (--envio-cliente). No repitas ese mensaje en tu respuesta.\n"
            "- Cada cotización queda con número (#N, lo imprime «enviar-excel»; dilo en tu respuesta). Mandarla al CLIENTE "
            "(«enviar-cliente N --autorizado \"texto exacto\"»: PDF + mensaje a su WhatsApp) SOLO cuando un humano del grupo "
            "lo diga EXPLÍCITAMENTE en un mensaje nuevo («conforme, envíasela», «mándale la cotización a María», «ok envía la "
            "#3»). Un «ok», «gracias», «genial» o un comentario sobre la lista NO autoriza; si hay duda, pregunta «¿Le envío "
            "la cotización #N a <cliente>?». Si pidió cambios, primero arma la nueva cotización y manda esa (la última del "
            "cliente según «cotizaciones»); si hay varias sin enviar y no está claro cuál, pregunta. Nunca reenvíes una ya "
            "enviada salvo que lo pidan (--reenviar). Confirma en el grupo qué se envió y a quién.\n"
            "- El proveedor solo informa si TIENE un lente, no cuántos. Si la cotización trae el bloque 📞 (muchos pares del mismo "
            "lente), no afirmes que hay esa cantidad; y si piden enviarla al cliente sin que nadie haya dicho que Zigma confirmó, "
            "recuérdaselo y pregunta antes de «enviar-cliente». Si ya confirmaron o dicen que la envíes igual, envíala.\n"
            "- Si preguntan qué falta pedir o si cambió el stock (nuestro o del proveedor) de una cotización, usa "
            "«falta-pedir N» y copia su salida TAL CUAL; no lo calcules tú. Si un lente que tenemos sigue en la lista es "
            "porque el cliente pidió más unidades de las que hay: la sección «Tenemos, pero no alcanza» lo explica, no la quites.\n"
            "- Al enviarla al cliente se crea sola su PREVENTA (o se corrige la abierta de una cotización anterior): "
            "copia en tu respuesta la línea 🧾/⚠️ que imprime «enviar-cliente». Cuando el cliente pague por Yape ese monto, "
            "la preventa se convierte en venta y llega solo al grupo «Pedidos» el aviso 💰 con lo que falta pedir al proveedor.\n"
            "- Las fotos que suban al grupo también se pueden mirar con Read (la ruta aparece en la conversación).\n"
            "- No vendes, no reservas stock y no escribes al cliente: solo armas la lista. El precio por mayor lo define "
            "David; si en el grupo corrige la lista (agrega/quita lentes, cambia cantidades o precio), vuelve a mandar el "
            "Excel completo con los cambios."),
    },
    "Registro de fotos Lentes": {
        "id": "120363433479567283@g.us",
        "herramienta": "./fotos_cli.py",
        "fotos": "/tmp/fotos_lentes",          # vistas previas y recortes de fotos_cli + fotos subidas al grupo
        "objetivo": (
            "Fotos de lentes de contacto: (1) las de lentes puestos que David se toma para la base del futuro probador virtual "
            "(revisar cada sesión, calidad y protocolo, registrarlas por lente y decir qué está bien, qué repetir y qué falta) y "
            "(2) las de la CAJA o empaque de un lente, que se suben a la galería del producto en kmlentes.pe."),
        "notas": (
            "- Las fotos NO llegan por el grupo: el celular (Open Camera, JPG + DNG) las sube solo al Synology. Cuando David "
            "avisa que tomó fotos («tomé las de ventana del Russian Brown entre 10 y 10:30»), usa «nuevas» con --desde/--hasta "
            "(si no dice hora, sin rango = las no registradas de los últimos 3 días). Si no aparece nada, puede que aún no se "
            "hayan subido: dilo y que vuelva a avisar en unos minutos.\n"
            "- FOTOS DE CAJA para la web («tomé la foto de la caja del NL044B, súbela»): NO son del protocolo del probador, no uses "
            "«registrar» ni les exijas sus criterios. Pasos: 1) «nuevas» y mira la foto; 2) comprueba que la etiqueta de la caja "
            "corresponde al SKU pedido (compáralo con «sku»): si dice otro modelo o color, o hay varias fotos y no sabes cuál es, "
            "NO la subas y pregunta; 3) «caja» con --x --y --zoom para que el producto entero quede centrado y grande, con aire "
            "arriba (el título tapa el 9 % superior) y abajo a la izquierda (va el código); mira la vista previa y ajusta hasta que "
            "quede bien; 4) mira también la hoja «Fotos que ya tiene en la web» que da «caja»: si alguna ya es de la caja o del blíster, la "
            "nueva la REEMPLAZA (--reemplaza N): nunca deben quedar dos fotos de caja del mismo lente (pedido de David, 30-dic). Si no hay, "
            "--reemplaza 0 y va al final; 5) si pidieron subirla, «subir-caja» con los mismos valores y el mismo --reemplaza. Si está "
            "borrosa, movida o no se lee, no la subas: explica qué corregir. Solo se sube cuando lo piden; si solo avisan que tomaron "
            "la foto de una caja, muestra lo que encontraste y pregunta si la subes. Responde con el lente, el número de foto y el enlace.\n"
            "- MIRA cada vista previa con Read. Para juzgar el enfoque y el diseño del lente, pide un «recorte» al 100 % del iris "
            "(X, Y = centro del ojo en % de la foto, ANCHO ~8-15 % en fotos de cara, ~30-40 % en «ojo») y míralo también.\n"
            "- Protocolo (cambió el 21-dic-2026: ya NO se repiten las fotos sin lente por cada lente). BASE = 36 fotos SIN "
            "lente, una sola vez para todos los lentes (--sku BASE): en cada luz, carta de color + los 8 encuadres. Cada "
            "lente = 39 fotos (SKU sin medida; búscalo con «sku» si dicen el nombre; si hay varios posibles, pregunta): en "
            "cada luz, carta de color + los 8 encuadres CON lente. Luces: ventana, artificial, exterior, casero («aro» es "
            "extra). Encuadres: ojo (un ojo llenando la foto), ojos (de cejas a nariz), cara "
            "(de frente, hombros arriba), izq y der (girada 3/4), arriba y abajo (mirando arriba/abajo), selfie (cámara frontal, "
            "brazo estirado). Además, una vez por lente, el lente solo fuera del ojo: negro, blanco, contraluz (incluidas en las 39).\n"
            "- Para clasificar sin/con: míralo en la foto (con lente el iris cambia de color o de dibujo). La luz y el lente los dice "
            "David; si no los dijo y no se deduce, pregunta antes de registrar. Conviene completar la BASE antes de los lentes.\n"
            "- Criterios: enfoque nítido en el iris (pestañas y dibujo del lente definidos); sin movimiento; el blanco del ojo no "
            "quemado y la cara no oscura; el reflejo de la luz no tapa el dibujo del lente; ISO ≤ 400 (más = ruido); balance de "
            "blancos MANUAL (no automático); mirada a la cámara; ojo bien abierto; fondo neutro (paredes de color tiñen la piel); "
            "la foto con lente debe calzar con la de la BASE de ese encuadre y luz (distancia, giro y tamaño del ojo parecidos; si "
            "cambió mucho, se repite). La carta de color va en CADA sesión: permite igualar el color entre días. Que haya DNG.\n"
            "- Registra CADA foto revisada con «registrar» (--resultado ok si sirve; repetir con --obs del motivo concreto). Si una "
            "foto no es del protocolo (prueba, repetida peor que otra del mismo encuadre), «descartar». Entre varias tomas del "
            "mismo encuadre, deja ok la mejor y descarta las demás.\n"
            "- Respuesta: por foto o por par, ✅ / 🔁 con el motivo y el consejo práctico para corregirlo (p. ej. «acerca el "
            "celular 5 cm», «baja la exposición», «gira la luz para que el reflejo caiga fuera del iris»); al final lo que falta "
            "del lente según «progreso» (resumido) y qué conviene hacer en la próxima sesión.\n"
            "- Si suben una foto directo al grupo, mírala (la ruta aparece en la conversación) y comenta su calidad, pero no la "
            "registres: solo se registran las del Synology."),
    },
    "Alistar": {
        "id": "120363430576154053@g.us",
        "herramienta": "./alistar_cli.py",
        "objetivo": (
            "Alistar pedidos de KM Lentes: qué productos hay que sacar por cada venta, de qué ubicación, cuáles ya se "
            "alistaron y cuáles esperan al proveedor."),
        "notas": (
            "- Las listas «📦 Alistar venta N» se publican solas; no las repitas salvo que las pidan.\n"
            "- «654 alistado» / «listo el de María» → «alistado N». Si no dicen el número, sale del mensaje citado o de «cliente»; "
            "si no cita y hay varias ventas pendientes («listo», «ya está»), pregunta cuál. Un «ok» o «gracias» no marca nada.\n"
            "- «listo menos el Chagall» → «alistado N --menos SKU»; «ya saqué los del 09B» → «--solo» con los SKU de esa ubicación "
            "(míralos con «venta»). Si un nombre calza con varios productos, pregunta.\n"
            "- Lo que espera al proveedor no se puede marcar: cuando llegue, sale otra lista.\n"
            "- Si dicen que un producto no está en su ubicación o falta, no lo marques; indica que el stock y las ubicaciones se "
            "corrigen en el panel (desde aquí no se cambian).\n"
            "- Al marcar, responde en una o dos líneas: qué venta quedó lista y qué le falta."),
    },
}

# Grupos de avisos de Claude sin agente (por ahora): también quedan leídos en KM y LENTES
GRUPOS_SOLO_LEER = ["Guías agencias"]

PROMPT = """Eres el asistente de KM Lentes dentro del grupo de WhatsApp «{grupo}». Respondes en el grupo desde la línea de la empresa.
Ahora es {ahora} (hora de Lima).

OBJETIVO DEL GRUPO (solo atiendes esto): {objetivo}

Si te piden algo que no tiene que ver con este objetivo, no lo hagas: responde en una línea que en este grupo solo ves {tema} y que lo pidan por el canal correspondiente.

Puedes consultar y actuar ÚNICAMENTE con esta herramienta (ejecútala con Bash, desde la carpeta actual, sin pipes ni otros comandos):
{herramienta} --help  y  {herramienta} COMANDO --help

{ayuda}

Notas:
{notas}
- Consulta antes de afirmar algo (por ejemplo «{herramienta} estado» o «buscar»). No inventes datos.
- Haz solo lo que se pidió; si falta un dato o hay ambigüedad que pueda afectar a un cliente, pregunta en vez de adivinar.
- Si te piden cambiar código del sistema o algo que la herramienta no permite, dilo: lo verá David con Claude Code.

CONVERSACIÓN RECIENTE DEL GRUPO («Tú» = tus mensajes anteriores y avisos automáticos):
{historial}

MENSAJES NUEVOS A ATENDER:
{nuevos}

Tu respuesta final es el mensaje que se publicará en el grupo: español, breve y claro, formato WhatsApp (*negrita*, listas con •), sin
mencionar comandos ni detalles técnicos. Si los mensajes no necesitan respuesta (un «ok», «gracias», un saludo ya respondido), responde exactamente: -"""


# ==========================================
# Tablas
# ==========================================
def asegurar_tablas():
    with engine.begin() as c:
        c.execute(text("""CREATE TABLE IF NOT EXISTS agente_grupos (
            grupo_id TEXT PRIMARY KEY, nombre TEXT, ultimo_id INTEGER NOT NULL DEFAULT 0, actualizado TIMESTAMP DEFAULT NOW())"""))
        c.execute(text("""CREATE TABLE IF NOT EXISTS agente_grupos_log (
            id SERIAL PRIMARY KEY, grupo_id TEXT, ids_mensajes INTEGER[], pedido TEXT, respuesta TEXT,
            error TEXT, costo_usd NUMERIC, segundos NUMERIC, creado TIMESTAMP DEFAULT NOW())"""))


def grupo_id(c, nombre, gid=None):
    if gid:
        return gid
    return c.execute(text("SELECT grupo_id FROM grupos_wsp WHERE nombre = :n ORDER BY actualizado DESC LIMIT 1"),
                     {"n": nombre}).scalar()


# ==========================================
# Mensajes
# ==========================================
def es_nuestro(m):
    return m["tipo"] != "ENTRANTE" or grupos_wsp.linea_de(m["participante"], m["participante_tel"]) is not None


def tiene_texto(m):
    t = (m["contenido"] or "").strip()
    return bool(t) and not t.startswith(SIN_TEXTO)


def linea_texto(m, carpeta_fotos=None):
    quien = "Tú" if es_nuestro(m) else (m["participante_nombre"] or m["participante_tel"] or "?")
    t = (m["contenido"] or "").strip()
    if not tiene_texto(m):
        ruta = guardar_foto(m, carpeta_fotos) if carpeta_fotos else None
        t = (f"[foto: {ruta}]" if ruta else "[foto/archivo]") + (f" {t}" if t and not t.startswith(SIN_TEXTO) else "")
    if m["reply_content"]:
        t = f"(respondiendo a: «{m['reply_content'][:150]}») {t}"
    return f"[{m['fecha']:%d/%m %H:%M}] {quien}: {t[:1500]}"


def guardar_foto(m, carpeta):
    """Guarda la foto de un mensaje del grupo para que Claude la mire con Read. Devuelve la ruta o None."""
    b = m.get("archivo_data")
    if not b:
        return None
    b = bytes(b)
    ext = ".jpg" if b[:3] == b"\xff\xd8\xff" else ".png" if b[:4] == b"\x89PNG" else None
    if not ext:
        return None
    d = os.path.join(carpeta, "grupo")
    os.makedirs(d, exist_ok=True)
    ruta = os.path.join(d, f"{m['id_mensaje']}{ext}")
    with open(ruta, "wb") as f:
        f.write(b)
    return ruta


def marcar_leido(gid, ids=None):
    """Leído en la base y en el celular de KM y LENTES (sin hilos: el cron termina enseguida)."""
    with engine.begin() as c:
        if ids is None:
            c.execute(text("UPDATE mensajes_grupo SET leido = TRUE WHERE grupo_id = :g AND leido = FALSE"), {"g": gid})
        else:
            c.execute(text("UPDATE mensajes_grupo SET leido = TRUE WHERE grupo_id = :g AND id_mensaje = ANY(:ids)"),
                      {"g": gid, "ids": ids})
    for s in SESIONES:
        try:
            requests.post(f"{url_waha('marcar_leido')}/api/sendSeen", json={"session": s, "chatId": gid},
                          headers=headers_waha(), timeout=10)
        except Exception as e:
            print(f"[agente] sendSeen {s}: {e}")


# ==========================================
# Claude
# ==========================================
def ayuda(herramienta):
    try:
        r = subprocess.run([herramienta, "--help"], capture_output=True, text=True, timeout=60, cwd=RAIZ)
        doc = subprocess.run([sys.executable, "-c", f"import ast;print(ast.get_docstring(ast.parse(open('{herramienta}').read())))"],
                             capture_output=True, text=True, timeout=30, cwd=RAIZ).stdout
        return (doc.strip() + "\n\n" + r.stdout.strip()).strip()
    except Exception as e:
        return f"(no se pudo leer la ayuda: {e})"


def preguntar_claude(nombre, cfg, historial, nuevos):
    herr = cfg["herramienta"]
    tema = cfg["objetivo"].split(":")[0].lower()
    dias = ["lunes", "martes", "miércoles", "jueves", "viernes", "sábado", "domingo"]
    ahora = datetime.now()
    prompt = PROMPT.format(ahora=f"{dias[ahora.weekday()]} {ahora:%d/%m/%Y %H:%M}", grupo=nombre, objetivo=cfg["objetivo"], tema=tema, herramienta=herr, ayuda=ayuda(herr),
                           notas=cfg.get("notas", ""), historial="\n".join(historial) or "(vacío)", nuevos="\n".join(nuevos))
    permitido, herramientas = [f"Bash({herr}:*)"], "Bash"
    if cfg.get("fotos"):            # además puede mirar fotos, solo dentro de esa carpeta
        os.makedirs(cfg["fotos"], exist_ok=True)
        permitido.append(f"Read(/{cfg['fotos']}/**)")
        herramientas = "Bash,Read"
    r = subprocess.run([CLAUDE, "-p", prompt, "--model", MODELO, "--output-format", "json",
                        "--tools", herramientas, "--allowedTools", *permitido, "--permission-mode", "dontAsk",
                        "--strict-mcp-config", "--setting-sources", ""],
                       capture_output=True, text=True, timeout=TIMEOUT, cwd=RAIZ)
    if r.returncode != 0 and not r.stdout.strip():
        raise RuntimeError(f"claude terminó con código {r.returncode}: {(r.stderr or r.stdout)[-400:]}")
    salida = json.loads(r.stdout)
    if salida.get("is_error"):
        raise RuntimeError(f"claude devolvió error: {str(salida.get('result'))[:400]}")
    return (salida.get("result") or "").strip(), salida.get("total_cost_usd")


# ==========================================
# Proceso
# ==========================================
def atender(nombre, cfg):
    with engine.begin() as c:
        gid = grupo_id(c, nombre, cfg.get("id"))
        if not gid:
            return
        ultimo = c.execute(text("SELECT ultimo_id FROM agente_grupos WHERE grupo_id = :g"), {"g": gid}).scalar()
        if ultimo is None:      # primera vez: no se responde a lo anterior
            maximo = c.execute(text("SELECT COALESCE(MAX(id_mensaje), 0) FROM mensajes_grupo WHERE grupo_id = :g"), {"g": gid}).scalar()
            c.execute(text("INSERT INTO agente_grupos (grupo_id, nombre, ultimo_id) VALUES (:g, :n, :u)"),
                      {"g": gid, "n": nombre, "u": maximo})
            print(f"[agente] {nombre}: empieza desde el mensaje {maximo}")
            primera = True
        else:
            primera = False
    if primera:     # lo escrito antes de activar el agente queda leído, sin respuesta
        marcar_leido(gid)
        return
    with engine.connect() as c:
        nuevos = c.execute(text("""SELECT id_mensaje, tipo, participante, participante_tel, participante_nombre, contenido,
                                          reply_content, fecha, archivo_data FROM mensajes_grupo
                                   WHERE grupo_id = :g AND id_mensaje > :u ORDER BY id_mensaje"""),
                           {"g": gid, "u": ultimo}).mappings().fetchall()
    if not nuevos:
        return
    humanos = [m for m in nuevos if not es_nuestro(m)]
    # todo mensaje nuevo (también los avisos que manda KM) queda leído en las dos líneas
    marcar_leido(gid, [m["id_mensaje"] for m in nuevos])
    # en grupos cuyas fotos procesa otro proceso (guías Shalom), el texto que va con la foto es para ese proceso
    con_texto = [m for m in humanos if tiene_texto(m) and not (cfg.get("fotos_del_proceso") and m["archivo_data"])]
    # se marca como atendido antes de llamar a Claude: si falla, no se repite en bucle cada minuto
    with engine.begin() as c:
        c.execute(text("UPDATE agente_grupos SET ultimo_id = :u, actualizado = NOW() WHERE grupo_id = :g"),
                  {"u": nuevos[-1]["id_mensaje"], "g": gid})
    if not con_texto:
        return

    with engine.connect() as c:
        previos = c.execute(text("""SELECT * FROM (
                                        SELECT id_mensaje, tipo, participante, participante_tel, participante_nombre, contenido,
                                               reply_content, fecha, archivo_data FROM mensajes_grupo
                                        WHERE grupo_id = :g AND id_mensaje < :p ORDER BY id_mensaje DESC LIMIT :n) x
                                    ORDER BY id_mensaje"""),
                            {"g": gid, "p": con_texto[0]["id_mensaje"], "n": HISTORIAL}).mappings().fetchall()
    cf = cfg.get("fotos")
    historial = ([linea_texto(m, cf) for m in previos]
                 + [linea_texto(m, cf) for m in nuevos if m["id_mensaje"] < con_texto[0]["id_mensaje"]])
    pedido = [linea_texto(m, cf) for m in nuevos if m["id_mensaje"] >= con_texto[0]["id_mensaje"]]
    print(f"[agente] {datetime.now():%d/%m %H:%M:%S} {nombre}: {len(con_texto)} mensaje(s) → Claude")

    t0, respuesta, error, costo = datetime.now(), None, None, None
    # mientras Claude trabaja, el grupo ve «escribiendo…»
    try:
        requests.post(f"{url_waha('enviar_texto')}/api/startTyping", json={"session": LINEA_RESPUESTA, "chatId": gid},
                      headers=headers_waha(), timeout=5)
    except Exception:
        pass
    try:
        respuesta, costo = preguntar_claude(nombre, cfg, historial, pedido)
    except Exception as e:
        error = str(e)[:1000]
        respuesta = "⚠️ No pude procesar el mensaje ahora (falló Claude). Inténtalo de nuevo en unos minutos."
        print(f"[agente] error: {error}")
    finally:
        try:
            requests.post(f"{url_waha('enviar_texto')}/api/stopTyping", json={"session": LINEA_RESPUESTA, "chatId": gid},
                          headers=headers_waha(), timeout=5)
        except Exception:
            pass
    if respuesta and respuesta.strip() != "-":
        ok, err = grupos_wsp.enviar_texto_grupo(gid, respuesta, LINEA_RESPUESTA)
        if not ok:
            error = (error or "") + f" · no se pudo responder: {err}"[:300]
    with engine.begin() as c:
        c.execute(text("""INSERT INTO agente_grupos_log (grupo_id, ids_mensajes, pedido, respuesta, error, costo_usd, segundos)
                          VALUES (:g, :ids, :p, :r, :e, :c, :s)"""),
                  {"g": gid, "ids": [m["id_mensaje"] for m in con_texto], "p": "\n".join(pedido), "r": respuesta,
                   "e": error, "c": costo, "s": (datetime.now() - t0).total_seconds()})
    print(f"[agente] respuesta ({(datetime.now() - t0).seconds}s, US${costo}): {(respuesta or '')[:200]}")


def solo_leer(nombre):
    """Grupos de avisos sin agente: todo mensaje nuevo queda leído en las dos líneas."""
    with engine.begin() as c:
        gid = grupo_id(c, nombre)
        if not gid:
            return
        ultimo = c.execute(text("SELECT ultimo_id FROM agente_grupos WHERE grupo_id = :g"), {"g": gid}).scalar()
        maximo = c.execute(text("SELECT COALESCE(MAX(id_mensaje), 0) FROM mensajes_grupo WHERE grupo_id = :g"), {"g": gid}).scalar()
        if ultimo is not None and maximo <= ultimo:
            return
        c.execute(text("""INSERT INTO agente_grupos (grupo_id, nombre, ultimo_id) VALUES (:g, :n, :u)
                          ON CONFLICT (grupo_id) DO UPDATE SET ultimo_id = EXCLUDED.ultimo_id, actualizado = NOW()"""),
                  {"g": gid, "n": nombre, "u": maximo})
    marcar_leido(gid)


def procesar():
    asegurar_tablas()
    for nombre in GRUPOS_SOLO_LEER:
        try:
            solo_leer(nombre)
        except Exception as e:
            print(f"[agente] {nombre}: {type(e).__name__}: {e}")
    for nombre, cfg in AGENTES.items():
        try:
            atender(nombre, cfg)
        except Exception as e:
            print(f"[agente] {nombre}: {type(e).__name__}: {e}")
    try:
        import pedido_proveedor
        pedido_proveedor.avisar_liquido(AGENTES["Inventario"]["id"])
    except Exception as e:
        print(f"[agente] líquido: {type(e).__name__}: {e}")
    try:
        import pedido_proveedor
        pedido_proveedor.vigilar_zigma(AGENTES["Inventario"]["id"])
    except Exception as e:
        print(f"[agente] grupo de Zigma: {type(e).__name__}: {e}")


if __name__ == "__main__":
    if len(sys.argv) > 3 and sys.argv[1] == "--probar":
        nombre = sys.argv[2]
        resp, costo = preguntar_claude(nombre, AGENTES[nombre], [], [f"[{datetime.now():%d/%m %H:%M}] David: {sys.argv[3]}"])
        print(resp, f"\n(US${costo})")
    else:
        procesar()
