<?php
// KM: fotos de producto livianas (pedido del usuario, 30-nov-2026).
// Medido en celular: recorrer /lentes-fantasia/ bajaba 6,5 MB de imágenes (≈120 fotos de 600 px a 50–80 KB).
//  1) Tamaño nuevo km_card (500x500) para las tarjetas: entre el 300 (borroso en celular) y el 600.
//  2) Tarjetas de producto con 'sizes' realista: Safari ignora sizes="auto" y con "100vw" bajaba el original.
//  3) Fichas uagb/image (Kimetsu, Cosplay…): su srcset repetía la imagen completa; se usa el de WordPress.
//  4) POST /wp-json/km/v1/fotos-optimizar {ids:[…]}: rehace km_card, woocommerce_thumbnail y
//     woocommerce_single desde la foto original con calidad 74 (lo usa web_snippets/optimizar_fotos.py).
// Mantenido desde el repo panel-control (web_snippets/km_fotos_producto.php).

add_action( 'after_setup_theme', function () {
	add_image_size( 'km_card', 500, 500, true );
}, 20 );

if ( ! defined( 'KM_CARD_SIZES' ) ) {
	define( 'KM_CARD_SIZES', 'auto, (max-width: 781px) 47vw, (max-width: 1100px) 25vw, 280px' );
}

add_filter( 'render_block_woocommerce/product-image', function ( $html ) {
	return preg_replace( '/\ssizes="[^"]*"/', ' sizes="' . KM_CARD_SIZES . '"', $html, 1 );
} );

// El adjunto se busca por la URL que realmente se muestra (src): el ID de la clase uag-image-N a veces es
// el de una imagen antigua ya reemplazada, y su srcset haría ver la imagen vieja.
add_filter( 'render_block_uagb/image', function ( $html ) {
	if ( ! preg_match( '/<img\b[^>]*\ssrc="([^"]+)"/', $html, $m ) ) {
		return $html;
	}
	$src = preg_replace( '/-\d+x\d+(\.\w+)$/', '$1', $m[1] );
	$id  = attachment_url_to_postid( $src );
	$set = $id ? wp_get_attachment_image_srcset( $id, 'full' ) : '';
	if ( ! $set ) {
		// Sin adjunto conocido: se quita el srcset (podría apuntar a otra imagen) y queda solo el src.
		return preg_replace( '/\s(srcset|sizes)="[^"]*"/', '', $html );
	}
	$w     = preg_match( '/\swidth="(\d+)"/', $html, $wm ) ? (int) $wm[1] : 360;
	$sizes = $w <= 300 ? 'auto, (max-width: 480px) 150px, ' . $w . 'px' : 'auto, (max-width: 781px) 92vw, ' . $w . 'px';
	$html  = preg_replace( '/\ssrcset="[^"]*"/', ' srcset="' . esc_attr( $set ) . '"', $html, 1 );
	return preg_replace( '/\ssizes="[^"]*"/', ' sizes="' . $sizes . '"', $html, 1 );
} );

add_action( 'rest_api_init', function () {
	register_rest_route( 'km/v1', '/fotos-optimizar', array(
		'methods'             => 'POST',
		'permission_callback' => function () { return current_user_can( 'manage_woocommerce' ); },
		'callback'            => function ( WP_REST_Request $r ) {
			require_once ABSPATH . 'wp-admin/includes/image.php';
			$calidad = max( 50, min( 90, (int) ( $r->get_param( 'calidad' ) ?: 74 ) ) );
			$t0      = microtime( true );
			$out     = array();
			foreach ( array_slice( (array) $r->get_param( 'ids' ), 0, 25 ) as $id ) {
				$id = (int) $id;
				if ( microtime( true ) - $t0 > 20 ) {
					$out[ $id ] = 'pendiente';
					continue;
				}
				$meta = wp_get_attachment_metadata( $id );
				$orig = function_exists( 'wp_get_original_image_path' ) ? wp_get_original_image_path( $id ) : get_attached_file( $id );
				if ( ! $meta || ! $orig || ! file_exists( $orig ) ) {
					$out[ $id ] = 'sin archivo';
					continue;
				}
				$dir   = trailingslashit( dirname( get_attached_file( $id ) ) );
				$antes = 0;
				foreach ( array( 'km_card', 'woocommerce_thumbnail', 'woocommerce_single' ) as $s ) {
					if ( ! empty( $meta['sizes'][ $s ]['file'] ) && file_exists( $dir . $meta['sizes'][ $s ]['file'] ) ) {
						$antes += filesize( $dir . $meta['sizes'][ $s ]['file'] );
					}
				}
				$ed = wp_get_image_editor( $orig );
				if ( is_wp_error( $ed ) ) {
					$out[ $id ] = $ed->get_error_message();
					continue;
				}
				$ed->set_quality( $calidad );
				// Mismas dimensiones que WordPress/WooCommerce tienen registradas (así los nombres de archivo coinciden).
				$reg = wp_get_registered_image_subsizes();
				$tam = array_intersect_key( $reg, array_flip( array( 'km_card', 'woocommerce_thumbnail', 'woocommerce_single' ) ) );
				$hechos  = $ed->multi_resize( $tam );
				$despues = 0;
				foreach ( $hechos as $s => $info ) {
					$meta['sizes'][ $s ] = $info;
					$despues            += file_exists( $dir . $info['file'] ) ? filesize( $dir . $info['file'] ) : 0;
				}
				wp_update_attachment_metadata( $id, $meta );
				$out[ $id ] = array( 'antes' => $antes, 'despues' => $despues, 'tamanos' => array_keys( $hechos ) );
			}
			return array( 'ok' => true, 'resultado' => $out, 'segundos' => round( microtime( true ) - $t0, 1 ) );
		},
	) );
} );
