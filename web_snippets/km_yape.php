<?php
/**
 * KM: notificaciones Yape (16-dic-2026).
 * El celular del dueño (Android + MacroDroid) reenvía cada notificación de Yape a
 *   POST /wp-json/km/v1/yape?token=XXX   (cuerpo: texto libre o JSON {titulo, texto})
 * y el panel las recoge con GET /wp-json/km/v1/yape?desde=ID (usuario administrador).
 * La clave se fija desde el panel: POST /wp-json/km/v1/yape/token {token}.
 * Se guardan en la tabla {prefijo}km_yape; se borran solas a los 120 días.
 */

function km_yape_tabla() {
	global $wpdb;
	return $wpdb->prefix . 'km_yape';
}

function km_yape_asegurar_tabla() {
	if ( get_option( 'km_yape_tabla_v' ) === '1' ) {
		return;
	}
	global $wpdb;
	require_once ABSPATH . 'wp-admin/includes/upgrade.php';
	$t = km_yape_tabla();
	dbDelta( "CREATE TABLE $t (
		id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
		recibido DATETIME NOT NULL,
		cuerpo TEXT NOT NULL,
		PRIMARY KEY  (id),
		KEY recibido (recibido)
	) " . $wpdb->get_charset_collate() . ';' );
	update_option( 'km_yape_tabla_v', '1', false );
}

add_action( 'rest_api_init', function () {
	register_rest_route( 'km/v1', '/yape', array(
		array(
			'methods'             => 'POST',
			'permission_callback' => function ( WP_REST_Request $r ) {
				$guardada = (string) get_option( 'km_yape_token', '' );
				$enviada  = (string) ( $r->get_param( 'token' ) ?: $r->get_header( 'x-km-token' ) );
				return strlen( $guardada ) >= 20 && hash_equals( $guardada, $enviada );
			},
			'callback'            => function ( WP_REST_Request $r ) {
				km_yape_asegurar_tabla();
				global $wpdb;
				$json   = $r->get_json_params();
				$cuerpo = is_array( $json ) && $json ? wp_json_encode( $json, JSON_UNESCAPED_UNICODE ) : (string) $r->get_body();
				if ( '' === trim( $cuerpo ) ) {
					$cuerpo = wp_json_encode( $r->get_body_params(), JSON_UNESCAPED_UNICODE );
				}
				$cuerpo = mb_substr( $cuerpo, 0, 2000 );
				$wpdb->insert( km_yape_tabla(), array( 'recibido' => current_time( 'mysql' ), 'cuerpo' => $cuerpo ) );
				$id = (int) $wpdb->insert_id;
				if ( 0 === $id % 50 ) {
					$wpdb->query( 'DELETE FROM ' . km_yape_tabla() . ' WHERE recibido < DATE_SUB(NOW(), INTERVAL 120 DAY)' );
				}
				return array( 'ok' => true, 'id' => $id );
			},
		),
		array(
			'methods'             => 'GET',
			'permission_callback' => function () { return current_user_can( 'manage_woocommerce' ); },
			'callback'            => function ( WP_REST_Request $r ) {
				km_yape_asegurar_tabla();
				global $wpdb;
				$desde = max( 0, (int) $r->get_param( 'desde' ) );
				$filas = $wpdb->get_results( $wpdb->prepare(
					'SELECT id, recibido, cuerpo FROM ' . km_yape_tabla() . ' WHERE id > %d ORDER BY id LIMIT 500', $desde
				), ARRAY_A );
				nocache_headers();
				return $filas;
			},
		),
	) );
	register_rest_route( 'km/v1', '/yape/token', array(
		'methods'             => 'POST',
		'permission_callback' => function () { return current_user_can( 'manage_woocommerce' ); },
		'callback'            => function ( WP_REST_Request $r ) {
			$t = (string) $r->get_param( 'token' );
			if ( strlen( $t ) < 20 ) {
				return new WP_Error( 'corta', 'La clave debe tener al menos 20 caracteres', array( 'status' => 400 ) );
			}
			update_option( 'km_yape_token', $t, false );
			km_yape_asegurar_tabla();
			return array( 'ok' => true );
		},
	) );
} );
