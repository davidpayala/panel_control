#!/bin/bash

# Asegurar que el script siempre trabaje en la carpeta donde está guardado
cd "$(dirname "$0")"

# --- CARGAR VARIABLES DESDE .env ---
# Solo las variables que usa este script (cargar todo el .env con source ejecutaba líneas inválidas
# y podía imprimir secretos en el log). 21-dic-2026.
leer_env() { grep -m1 "^$1=" .env | cut -d= -f2- | sed -E -e 's/^[[:space:]]+//' -e 's/[[:space:]]+$//' -e 's/^"(.*)"$/\1/' -e "s/^'(.*)'\$/\1/"; }
if [ -f .env ]; then
    WAHA_KEY="$(leer_env WAHA_KEY)"
    PANEL_WEBHOOK="$(leer_env PANEL_WEBHOOK)"
    WAHA_URL_GOWS="$(leer_env WAHA_URL_GOWS)"
else
    echo "Error: Archivo .env no encontrado."
    exit 1
fi

# Definir la ruta absoluta de Docker (Vital para que Cron no falle)
DOCKER_CMD="/usr/bin/docker"

# Motor en uso: GOWS (contenedor waha-gows, puerto 3002). WEBJS (waha, 3000) y NOWEB (waha-estados, 3001) están apagados.
CONTENEDOR="waha-gows"
WAHA_URL="${WAHA_URL_GOWS:-http://localhost:3002}"

# 1. Comprobar si el contenedor está corriendo a nivel físico
if ! $DOCKER_CMD ps --format '{{.Names}}' | grep -Eq "^${CONTENEDOR}$"; then
    echo "Fallo crítico: Contenedor '$CONTENEDOR' apagado. Reiniciando..."
    $DOCKER_CMD restart "$CONTENEDOR"
    curl -s -X POST -H "Content-Type: application/json" -d '{"tipo": "ALERTA_CRITICA", "mensaje": "Contenedor WAHA estaba apagado. Reinicio automático ejecutado."}' $PANEL_WEBHOOK
    exit 1
fi

# 2. Comprobar si la API está colgada (Timeout de 10 segundos)
HTTP_STATUS=$(curl -o /dev/null -s -w "%{http_code}\n" --max-time 10 "$WAHA_URL/api/sessions?all=true" -H "X-Api-Key: $WAHA_KEY" -H "Accept: application/json")

if [ "$HTTP_STATUS" != "200" ]; then
    echo "Fallo crítico: La API de WAHA no responde (HTTP $HTTP_STATUS). Reiniciando contenedor..."
    $DOCKER_CMD restart "$CONTENEDOR"
    curl -s -X POST -H "Content-Type: application/json" -d '{"tipo": "ALERTA_CRITICA", "mensaje": "La API de WAHA se colgó. Reinicio automático ejecutado."}' $PANEL_WEBHOOK
    exit 1
fi

# 3. Comprobar el estado interno de las sesiones
SESSIONS_JSON=$(curl -s --max-time 10 "$WAHA_URL/api/sessions?all=true" -H "X-Api-Key: $WAHA_KEY" -H "Accept: application/json")

echo "$SESSIONS_JSON" | jq -c '.[]' | while read session; do
    SESSION_NAME=$(echo $session | jq -r '.name')
    SESSION_STATUS=$(echo $session | jq -r '.status')

    # Escenario A: Pide código QR
    if [ "$SESSION_STATUS" == "SCAN_QR_CODE" ]; then
        curl -s -X POST -H "Content-Type: application/json" -d "{
            \"tipo\": \"ALERTA_CRITICA\",
            \"sesion\": \"$SESSION_NAME\",
            \"estado\": \"$SESSION_STATUS\",
            \"mensaje\": \"Alerta: Escanea el QR para volver a conectar WhatsApp.\"
        }" $PANEL_WEBHOOK

    # Escenario B: Sesión zombie, colapsada o detenida
    elif [ "$SESSION_STATUS" == "FAILED" ] || [ "$SESSION_STATUS" == "STOPPED" ]; then
        echo "Sesión $SESSION_NAME muerta. Aplicando electroshock por API..."
        
        # 1. Avisamos al panel
        curl -s -X POST -H "Content-Type: application/json" -d "{
            \"tipo\": \"ALERTA_CRITICA\",
            \"sesion\": \"$SESSION_NAME\",
            \"estado\": \"$SESSION_STATUS\",
            \"mensaje\": \"Sesión caída. Intentando reconexión automática...\"
        }" $PANEL_WEBHOOK
        
        # 2. REINICIAMOS LA SESIÓN
        curl -s -X POST "$WAHA_URL/api/sessions/$SESSION_NAME/restart" -H "X-Api-Key: $WAHA_KEY" -H "Accept: application/json"
    fi
done