/* Precarga del banner de la portada, solo en la portada (antes se precargaba en todas
   las páginas y competía con la foto principal de cada producto).
   Mantenido desde el repo panel-control (web_snippets/km_banner_preload.php). */
add_action( 'wp_head', function () {
	if ( is_front_page() ) {
		// Con tema de temporada vigente (snippet 'KM: temas de temporada') se precarga su banner; si no, la imagen normal.
		$src = function_exists( 'km_hero_imagen' ) ? km_hero_imagen() : '/wp-content/uploads/2026/12/hero-lentes-de-contacto-colores.webp';
		// Con srcset, la precarga lleva el mismo srcset/sizes que la imagen (si no, el celular bajaría dos imágenes).
		$set = ( function_exists( 'km_tema_banner_srcset' ) && function_exists( 'km_tema_banner' ) && km_tema_banner() ) ? km_tema_banner_srcset() : ( function_exists( 'km_hero_normal_srcset' ) ? km_hero_normal_srcset() : '' );
		$extra = $set ? ' imagesrcset="' . esc_attr( $set ) . '" imagesizes="' . esc_attr( KM_HERO_SIZES ) . '"' : '';
		echo '<link rel="preload" fetchpriority="high" as="image" href="' . esc_url( $src ) . '"' . $extra . ' type="image/webp">' . "\n";
	}
}, 1 );
