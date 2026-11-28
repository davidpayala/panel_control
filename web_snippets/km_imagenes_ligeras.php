/* KM: imágenes de las páginas de categoría más livianas (propuesto en la revisión del 28-nov-2026).
   Las imágenes km-*.webp del rediseño quedaron con el ID de las imágenes antiguas que reemplazaron,
   así que WordPress no les pone srcset, tamaño ni carga diferida: se bajaban en 1024 px (100–140 KB
   cada una) todas a la vez y retrasaban el banner. Aquí se busca cada imagen por su URL real y se le
   agrega srcset/sizes, width/height y loading="lazy". El banner (fondo del bloque Cover) va con
   fetchpriority="high" y srcset. No cambia el contenido de las páginas.
   Mantenido desde el repo panel-control (web_snippets/km_imagenes_ligeras.php). */
add_filter( 'render_block', function ( $html, $block ) {
	$tipo = isset( $block['blockName'] ) ? $block['blockName'] : '';
	if ( ( 'core/image' !== $tipo && 'core/cover' !== $tipo ) || false === strpos( $html, '/uploads/' ) ) {
		return $html;
	}
	return preg_replace_callback( '/<img\b[^>]*>/i', function ( $m ) use ( $tipo ) {
		$img = $m[0];
		if ( false !== strpos( $img, 'srcset=' ) || ! preg_match( '/src="([^"]+\/uploads\/[^"]+\/km-[a-z0-9-]+\.webp)"/i', $img, $s ) ) {
			return $img;
		}
		$id = attachment_url_to_postid( $s[1] );
		if ( ! $id ) {
			return $img;
		}
		$meta = wp_get_attachment_metadata( $id );
		$set  = wp_get_attachment_image_srcset( $id, 'full' );
		if ( ! $set || empty( $meta['width'] ) ) {
			return $img;
		}
		$es_banner = 'core/cover' === $tipo;
		$sizes     = $es_banner ? '100vw' : '(max-width: 600px) 50vw, 300px';
		$extra     = ' srcset="' . esc_attr( $set ) . '" sizes="' . $sizes . '"';
		if ( false === strpos( $img, ' width=' ) ) {
			$extra .= ' width="' . (int) $meta['width'] . '" height="' . (int) $meta['height'] . '"';
		}
		$extra .= $es_banner ? ' fetchpriority="high"' : ' loading="lazy"';
		$img = preg_replace( '/\sclass="wp-image-\d+"/', ' class="wp-image-' . $id . '"', $img );
		return preg_replace( '/<img\b/i', '<img' . $extra, $img, 1 );
	}, $html );
}, 20, 2 );
