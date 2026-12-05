#include <stdint.h>

#if !defined PC_VER
#include <arm_neon.h>
#endif

#ifdef __ARM_FEATURE_FP16_VECTOR_ARITHMETIC
#include <arm_fp16.h>
float32_t dotProduct_half_4x4(const float16_t* pSrcA, const float16_t* pSrcB, uint32_t blockSize)
{
    float32_t dotProduct = 0.0f;
    float16x8_t sum1 = vdupq_n_f16(0.0f);
    float16x8_t sum2 = vdupq_n_f16(0.0f);
    float16x8_t sum3 = vdupq_n_f16(0.0f);
    float16x8_t sum4 = vdupq_n_f16(0.0f);

    for(uint32_t i=0; i < blockSize - (blockSize % 32); i+=32)
    {
        sum1 = vfmaq_f16(sum1, vld1q_f16(pSrcA), vld1q_f16(pSrcB));
        sum2 = vfmaq_f16(sum2, vld1q_f16(pSrcA+8), vld1q_f16(pSrcB+8));
        sum3 = vfmaq_f16(sum3, vld1q_f16(pSrcA+16), vld1q_f16(pSrcB+16));
        sum4 = vfmaq_f16(sum4, vld1q_f16(pSrcA+24), vld1q_f16(pSrcB+24));

        pSrcA += 32;
        pSrcB += 32;
    }

    float32x4_t sum = vcvt_f32_f16(vget_high_f16(sum1));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum1)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum2)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum2)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum3)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum3)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum4)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum4)));

    dotProduct = vaddvq_f32(sum);
    for (uint32_t i=0; i < (blockSize % 32); i++) {
        dotProduct += (float32_t)((*pSrcA)*(*pSrcB));
        pSrcA += 1;
        pSrcB += 1;
    }

    return dotProduct;
}

float32_t euclideanDist_half_4x4(const float16_t* pSrcA, const float16_t* pSrcB, uint32_t blockSize)
{
    float32_t euclideanDistance = 0.0f;
    float16x8_t sum1 = vdupq_n_f16(0.0f);
    float16x8_t sub1 = vdupq_n_f16(0.0f);
    float16x8_t sum2 = vdupq_n_f16(0.0f);
    float16x8_t sub2 = vdupq_n_f16(0.0f);
    float16x8_t sum3 = vdupq_n_f16(0.0f);
    float16x8_t sub3 = vdupq_n_f16(0.0f);
    float16x8_t sum4 = vdupq_n_f16(0.0f);
    float16x8_t sub4 = vdupq_n_f16(0.0f);

    for(uint32_t i=0; i < blockSize - (blockSize % 32); i+=32)
    {
        sub1 = vsubq_f16(vld1q_f16(pSrcA), vld1q_f16(pSrcB));
        sum1 = vfmaq_f16(sum1, sub1, sub1);

        sub2 = vsubq_f16(vld1q_f16(pSrcA+8), vld1q_f16(pSrcB+8));
        sum2 = vfmaq_f16(sum2, sub2, sub2);

        sub3 = vsubq_f16(vld1q_f16(pSrcA+16), vld1q_f16(pSrcB+16));
        sum3 = vfmaq_f16(sum3, sub3, sub3);

        sub4 = vsubq_f16(vld1q_f16(pSrcA+24), vld1q_f16(pSrcB+24));
        sum4 = vfmaq_f16(sum4, sub4, sub4);

        pSrcA += 32;
        pSrcB += 32;
    }

    float32x4_t sum = vcvt_f32_f16(vget_high_f16(sum1));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum1)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum2)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum2)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum3)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum3)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum4)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum4)));

    euclideanDistance = vaddvq_f32(sum);
    float16_t tmp = 0.0f;
    for (uint32_t i=0; i < (blockSize % 32); i++) {
        tmp = (*pSrcA - *pSrcB);
        euclideanDistance += (float32_t)(tmp * tmp);
        pSrcA += 1;
        pSrcB += 1;
    }

    return euclideanDistance;
}

float32_t manhattanDist_half_4x4(const float16_t* pSrcA, const float16_t* pSrcB, uint32_t blockSize)
{
    float32_t manhattanDistance = 0.0f;
    float16x8_t sum1 = vdupq_n_f16(0.0f);
    float16x8_t sum2 = vdupq_n_f16(0.0f);
    float16x8_t sum3 = vdupq_n_f16(0.0f);
    float16x8_t sum4 = vdupq_n_f16(0.0f);
    uint32_t i = 0;

    for(i=0; i < blockSize - (blockSize % 32); i+=32)
    {
        sum1 = vaddq_f16(sum1, vabdq_f16(vld1q_f16(pSrcA), vld1q_f16(pSrcB)));

        sum2 = vaddq_f16(sum2, vabdq_f16(vld1q_f16(pSrcA+8), vld1q_f16(pSrcB+8)));

        sum3 = vaddq_f16(sum3, vabdq_f16(vld1q_f16(pSrcA+16), vld1q_f16(pSrcB+16)));

        sum4 = vaddq_f16(sum4, vabdq_f16(vld1q_f16(pSrcA+24), vld1q_f16(pSrcB+24)));

        pSrcA += 32;
        pSrcB += 32;
    }

    float32x4_t sum = vcvt_f32_f16(vget_high_f16(sum1));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum1)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum2)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum2)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum3)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum3)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum4)));
    sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum4)));

    manhattanDistance = vaddvq_f32(sum);
    for (i=0; i < (blockSize % 32); i++) {
        manhattanDistance += (float32_t)(vabsh_f16(*pSrcA - *pSrcB));
        pSrcA += 1;
        pSrcB += 1;
    }

    return manhattanDistance;
}
/* Blocked dot products of one query with `count` vectors (at most HALF_MAX_PASS), for
 * `spaces::dot_batch::half`. The query is cut into blocks of HALF_BLOCK values (256 bytes); a
 * block is loaded into registers once and multiplied with the same block of every vector before
 * the next block, and the next block of each vector (after its last block: its tail, if
 * blockSize is not a multiple of HALF_BLOCK) is prefetched while its current one is scored.
 *
 * Every vector keeps the 4 sums of dotProduct_half_4x4, adds the same products to them in the
 * same order and adds them up the same way, so the scores are bit for bit those of
 * dotProduct_half_4x4(query, vector, blockSize). blockSize is at least HALF_BLOCK. */
/* Both must match the Rust side, which checks them (`spaces::dot_batch::half::neon`) */
#define HALF_BLOCK 128
#define HALF_MAX_PASS 16

/* Prefetches the 4 cache lines of 64 bytes that start inside the block at `block`: the line
 * holding byte 63 of the block is the first line that starts inside it. */
static inline void prefetch_block_half(const float16_t* block)
{
    const char* first = (const char*)block + 63;
    for (uint32_t line = 0; line < 4; line++) {
        __builtin_prefetch(first + 64 * line, 0, 3);
    }
}

/* Prefetches the cache lines of 64 bytes that start inside the tail [start, end) of a vector,
 * the values after its last block (less than a block). A line that starts before `start`
 * belongs to the last block.
 *
 * It always issues `lines` prefetches (the most lines a tail of this length can start, the same
 * for every vector), each address clamped to the line holding the vector's last byte: how many
 * lines start inside a tail changes with the vector's alignment, and a loop that stopped at the
 * vector's end would mispredict its exit. */
static inline void prefetch_tail_half(const float16_t* start, const float16_t* end, uint32_t lines)
{
    /* Addresses as integers: the clamped-away ones may lie past the vector */
    const uintptr_t first = ((uintptr_t)start + 63) & ~(uintptr_t)63;
    const uintptr_t last = ((uintptr_t)end - 1) & ~(uintptr_t)63;
    for (uint32_t line = 0; line < lines; line++) {
        const uintptr_t address = first + 64 * (uintptr_t)line;
        __builtin_prefetch((const void*)(address < last ? address : last), 0, 3);
    }
}

void dotProduct_half_blocked(const float16_t* query, const float16_t* const* vectors, uint32_t count, uint32_t blockSize, float32_t* scores)
{
    float16x8_t sums[HALF_MAX_PASS][4];
    for (uint32_t v = 0; v < count; v++) {
        for (uint32_t k = 0; k < 4; k++) {
            sums[v][k] = vdupq_n_f16(0.0f);
        }
    }

    const uint32_t blocked = blockSize - (blockSize % HALF_BLOCK);
    /* Prefetches per tail, the same for every vector */
    const uint32_t tailLines = ((blockSize - blocked) * (uint32_t)sizeof(float16_t) + 63) / 64;
    for (uint32_t b = 0; b < blocked; b += HALF_BLOCK) {
        float16x8_t queryBlock[HALF_BLOCK / 8];
        for (uint32_t k = 0; k < HALF_BLOCK / 8; k++) {
            queryBlock[k] = vld1q_f16(query + b + 8 * k);
        }
        const int hasNext = b + HALF_BLOCK < blocked;
        /* After the last block, its tail if there is one */
        const int hasTail = !hasNext && blocked < blockSize;
        for (uint32_t v = 0; v < count; v++) {
            const float16_t* p = vectors[v] + b;
            if (hasNext) {
                prefetch_block_half(p + HALF_BLOCK);
            } else if (hasTail) {
                prefetch_tail_half(p + HALF_BLOCK, vectors[v] + blockSize, tailLines);
            }
            for (uint32_t k = 0; k < HALF_BLOCK / 8; k++) {
                sums[v][k % 4] = vfmaq_f16(sums[v][k % 4], queryBlock[k], vld1q_f16(p + 8 * k));
            }
        }
    }

    const uint32_t steps = blockSize - (blockSize % 32);
    for (uint32_t v = 0; v < count; v++) {
        const float16_t* pSrcA = query + blocked;
        const float16_t* pSrcB = vectors[v] + blocked;
        float16x8_t sum1 = sums[v][0];
        float16x8_t sum2 = sums[v][1];
        float16x8_t sum3 = sums[v][2];
        float16x8_t sum4 = sums[v][3];

        for (uint32_t i = blocked; i < steps; i += 32) {
            sum1 = vfmaq_f16(sum1, vld1q_f16(pSrcA), vld1q_f16(pSrcB));
            sum2 = vfmaq_f16(sum2, vld1q_f16(pSrcA+8), vld1q_f16(pSrcB+8));
            sum3 = vfmaq_f16(sum3, vld1q_f16(pSrcA+16), vld1q_f16(pSrcB+16));
            sum4 = vfmaq_f16(sum4, vld1q_f16(pSrcA+24), vld1q_f16(pSrcB+24));

            pSrcA += 32;
            pSrcB += 32;
        }

        float32x4_t sum = vcvt_f32_f16(vget_high_f16(sum1));
        sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum1)));
        sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum2)));
        sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum2)));
        sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum3)));
        sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum3)));
        sum = vaddq_f32(sum, vcvt_f32_f16(vget_high_f16(sum4)));
        sum = vaddq_f32(sum, vcvt_f32_f16(vget_low_f16(sum4)));

        float32_t dotProduct = vaddvq_f32(sum);
        for (uint32_t i = 0; i < (blockSize % 32); i++) {
            dotProduct += (float32_t)((*pSrcA)*(*pSrcB));
            pSrcA += 1;
            pSrcB += 1;
        }
        scores[v] = dotProduct;
    }
}
#endif
