/* src/codec_zstd.c */
#include <string.h>
#include <zstd.h>

#include "avro/allocation.h"
#include "avro/errors.h"
#include "codec.h"

struct zstd_codec_state {
	int level;
};

/* * These functions are NOT static because they must be called
 * by the switch statements in codec.c
 */

int
avro_codec_zstd_encode(avro_codec_t codec, void *data, int64_t len)
{
	struct zstd_codec_state *state = (struct zstd_codec_state *)codec->codec_data;

	// Calculate max compressed size
	size_t bound = ZSTD_compressBound(len);

	// Resize buffer if needed
	if (!codec->block_data) {
		codec->block_data = avro_malloc(bound);
		codec->block_size = bound;
	} else if (bound > codec->block_size) {
		codec->block_data = avro_realloc(codec->block_data, codec->block_size, bound);
		codec->block_size = bound;
	}

	if (!codec->block_data) {
		avro_set_error("Cannot allocate memory for zstd encode");
		return 1;
	}

	// Compress
	size_t comp_size = ZSTD_compress(codec->block_data, codec->block_size, data, len, state->level);

	if (ZSTD_isError(comp_size)) {
		avro_set_error("ZSTD encode error: %s", ZSTD_getErrorName(comp_size));
		return 1;
	}

	codec->used_size = comp_size;
	return 0;
}

int
avro_codec_zstd_decode(avro_codec_t codec, void *data, int64_t len)
{
	unsigned long long const contentSize = ZSTD_getFrameContentSize(data, len);

	if (contentSize == ZSTD_CONTENTSIZE_ERROR) {
		avro_set_error("Not a valid ZSTD frame");
		return 1;
	}
	if (contentSize == ZSTD_CONTENTSIZE_UNKNOWN) {
		avro_set_error("ZSTD unknown content size");
		return 1;
	}

	// Resize buffer if needed
	if (!codec->block_data) {
		codec->block_data = avro_malloc(contentSize);
		codec->block_size = contentSize;
	} else if (contentSize > codec->block_size) {
		codec->block_data = avro_realloc(codec->block_data, codec->block_size, contentSize);
		codec->block_size = contentSize;
	}

	if (!codec->block_data) {
		avro_set_error("Cannot allocate memory for zstd decode");
		return 1;
	}

	size_t const dSize = ZSTD_decompress(codec->block_data, codec->block_size, data, len);

	if (dSize != contentSize) {
		avro_set_error("ZSTD decode error: %s", ZSTD_getErrorName(dSize));
		return 1;
	}

	codec->used_size = dSize;
	return 0;
}

int
avro_codec_zstd_reset(avro_codec_t codec)
{
	// Free the internal buffer
	if (codec->block_data) {
		avro_free(codec->block_data, codec->block_size);
	}
	// Free the zstd specific state
	if (codec->codec_data) {
		avro_free(codec->codec_data, sizeof(struct zstd_codec_state));
	}

	codec->block_data = NULL;
	codec->block_size = 0;
	codec->used_size = 0;
	codec->codec_data = NULL;
	return 0;
}

/* Initialize the codec structure */
int
avro_codec_zstd_init(avro_codec_t codec)
{
	struct zstd_codec_state *state = (struct zstd_codec_state *)avro_new(struct zstd_codec_state);
	if (!state) {
		return 1;
	}

	// Default compression level 3
	state->level = 3;

	codec->name = "zstandard";
	codec->type = AVRO_CODEC_ZSTANDARD;
	codec->codec_data = state;
	codec->block_data = NULL;
	codec->block_size = 0;
	codec->used_size = 0;

	return 0;
}
