package com.shopwave.service;

import com.shopwave.dto.OrderDto;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * LAB-5: Idempotency Store — in-memory implementasyon.
 *
 * Aynı X-Idempotency-Key ile gelen ikinci istek aynı sonucu döner,
 * sipariş tekrar oluşturulmaz. TTL sonrası kayıt temizlenir.
 *
 * <pre>
 *  İstemci → POST /api/v1/orders  (X-Idempotency-Key: k1)
 *    → Store'da yok → sipariş oluştur → sonucu kaydet
 *  İstemci → POST /api/v1/orders  (X-Idempotency-Key: k1)
 *    → Store'da var → saklanan sonucu dön (DB'ye dokunma)
 * </pre>
 *
 * NOT: Bu implementasyon tek instance için uygundur.
 * Birden fazla backend instance çalıştığında distributed cache
 * (Redis, Hazelcast vb.) gerekir.
 */
@Slf4j
@Component
public class IdempotencyStore {

    /** Idempotency kaydı TTL süresi (saniye). Varsayılan: 300s (5 dakika). */
    @Value("${shopwave.idempotency.ttl-seconds:300}")
    private long ttlSeconds;

    /** Idempotency aktif mi? */
    @Value("${shopwave.idempotency.enabled:true}")
    private boolean enabled;

    private record Entry(OrderDto result, Instant expiresAt) {}

    private final Map<String, Entry> store = new ConcurrentHashMap<>();

    /**
     * Verilen key ile saklı bir sonuç var mı?
     *
     * @param key  X-Idempotency-Key header değeri
     * @return     Daha önce kaydedilmiş OrderDto, yoksa empty
     */
    public Optional<OrderDto> get(String key) {
        if (!enabled || key == null || key.isBlank()) return Optional.empty();

        Entry entry = store.get(key);
        if (entry == null) return Optional.empty();

        if (Instant.now().isAfter(entry.expiresAt())) {
            store.remove(key);
            log.debug("[idempotency] Key expired and removed: {}", key);
            return Optional.empty();
        }

        log.info("[idempotency] Cache hit for key={}", key);
        return Optional.of(entry.result());
    }

    /**
     * Siparişin sonucunu idempotency key ile kaydet.
     *
     * @param key     X-Idempotency-Key header değeri
     * @param result  Oluşturulan siparişin DTO'su
     */
    public void put(String key, OrderDto result) {
        if (!enabled || key == null || key.isBlank()) return;

        Instant expiresAt = Instant.now().plusSeconds(ttlSeconds);
        store.put(key, new Entry(result, expiresAt));
        log.info("[idempotency] Cached result for key={} expiresAt={}", key, expiresAt);
    }

    /** Mevcut kayıt sayısı (monitoring amaçlı). */
    public int size() {
        return store.size();
    }
}
