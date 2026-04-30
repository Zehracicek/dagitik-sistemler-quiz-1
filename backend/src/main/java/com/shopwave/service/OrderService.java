package com.shopwave.service;

import com.shopwave.domain.*;
import com.shopwave.domain.Order.OrderStatus;
import com.shopwave.dto.OrderDto;
import com.shopwave.dto.OrderDto.OrderItemDto;
import com.shopwave.dto.PlaceOrderRequest;
import com.shopwave.exception.InvalidOrderStateException;
import com.shopwave.exception.NotFoundException;
import com.shopwave.exception.OrderTimeoutException;
import com.shopwave.repository.CustomerRepository;
import com.shopwave.repository.OrderRepository;
import com.shopwave.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;

/**
 * OrderService — sipariş iş akışının kalbi.
 *
 * ┌─────────────────────────────────────────────────────────────────┐
 * │  Monolith'te placeOrder() tek bir @Transactional içinde:        │
 * │    1. Müşteri doğrulanır                                        │
 * │    2. Her ürün için stok rezerve edilir  (InventoryService)     │
 * │    3. Order + OrderItem'lar kaydedilir                          │
 * │    4. Audit log yazılır                                         │
 * │  → Herhangi bir adım başarısız olursa HEPSİ rollback olur.     │
 * │  → Bu "free atomicity" dağıtık mimaride KAYBOLUR.              │
 * └─────────────────────────────────────────────────────────────────┘
 *
 * LAB NOTU (Servis Ayrımı):
 *   InventoryService ayrı process'e taşındığında adım 2 HTTP çağrısı olur.
 *   HTTP başarılı ama DB commit başarısız olursa stok rezerve ama sipariş yok.
 *   HTTP başarısız ama timeout belirsiz olursa stok rezerve mi değil mi bilinmez.
 *   Çözüm: Saga Pattern (choreography veya orchestration).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository    orderRepository;
    private final CustomerRepository customerRepository;
    private final ProductRepository  productRepository;
    private final InventoryService   inventoryService;
    private final AuditService       auditService;
    private final IdempotencyStore   idempotencyStore;

    // ─── Chaos / Latency ──────────────────────────────────────
    /** Yapay gecikme tabanı (ms). application.properties ile override edilebilir. */
    @Value("${shopwave.chaos.latency.base-ms:200}")
    private long latencyBaseMs;

    /** Maksimum jitter (ms). Gerçek gecikme = baseMs + random(0, jitterMs). */
    @Value("${shopwave.chaos.latency.jitter-ms:150}")
    private long latencyJitterMs;

    /** Gecikme enjeksiyonu aktif mi? */
    @Value("${shopwave.chaos.latency.enabled:true}")
    private boolean latencyEnabled;

    // ─── Timeout / Deadline ───────────────────────────────────
    /**
     * placeOrder() için toplam deadline butçesi (ms).
     * Bu süreyi aşan sipariş işlemi iptal edilerek OrderTimeoutException fırlatılır.
     * Varsayılan: 5000ms (5 saniye)
     */
    @Value("${shopwave.timeout.place-order-ms:5000}")
    private long placeOrderTimeoutMs;

    /**
     * InventoryService.reserve() için ayrılan maksimum süre (ms).
     * Her ürün kaleminin reserve() çağrısı bu limit ile kontrol edilir.
     * Varsayılan: 1000ms (1 saniye)
     */
    @Value("${shopwave.timeout.reserve-ms:1000}")
    private long reserveTimeoutMs;

    private static final Random RANDOM = new Random();

    // ─── Queries ──────────────────────────────────────────────

    @Transactional(readOnly = true)
    public OrderDto getById(Long id) {
        Order order = orderRepository.findByIdWithItems(id)
                .orElseThrow(() -> new NotFoundException("Order not found: " + id));
        return toDto(order);
    }

    @Transactional(readOnly = true)
    public OrderDto getByRef(String ref) {
        Order order = orderRepository.findByOrderRef(ref)
                .orElseThrow(() -> new NotFoundException("Order not found: " + ref));
        return toDto(order);
    }

    @Transactional(readOnly = true)
    public List<OrderDto> getByCustomer(Long customerId) {
        return orderRepository.findByCustomerIdOrderByCreatedAtDesc(customerId)
                .stream().map(this::toDto).toList();
    }

    // ─── Commands ─────────────────────────────────────────────

    /**
     * Sipariş ver.
     *
     * Tüm işlemler tek @Transactional boundary içinde.
     * Stok rezervasyonu ve sipariş kaydı atomik — ya hepsi, ya hiçbiri.
     */
    @Transactional
    public OrderDto placeOrder(PlaceOrderRequest req) {
        return placeOrder(req, null, null);
    }

    /**
     * Sipariş ver — idempotency key ve request-id ile.
     *
     * @param req             Sipariş talebi
     * @param idempotencyKey  X-Idempotency-Key header değeri (null olabilir)
     * @param requestId       X-Request-Id header değeri (null olabilir)
     */
    @Transactional
    public OrderDto placeOrder(PlaceOrderRequest req, String idempotencyKey, String requestId) {
        // LAB-5: X-Idempotency-Key kontrolü
        // Aynı key ile gelen ikinci istekte saklanan sonucu dön, siparişi tekrar oluşturma.
        Optional<OrderDto> cached = idempotencyStore.get(idempotencyKey);
        if (cached.isPresent()) {
            log.info("[idempotency] Duplicate request detected key={} requestId={} — returning cached result",
                    idempotencyKey, requestId);
            return cached.get();
        }

        // LAB-5: X-Request-Id — her islek için benzersiz id log'lara yaz
        String effectiveRequestId = (requestId != null && !requestId.isBlank())
                ? requestId
                : java.util.UUID.randomUUID().toString();
        log.info("[request] Processing order requestId={} idempotencyKey={}",
                effectiveRequestId, idempotencyKey);

        // LAB-2: Chaos delay — yapay gecikme + jitter enjekte et
        injectLatency();

        // LAB-4: Deadline — bu metodun toplam çalışma süresi
        long deadline = System.currentTimeMillis() + placeOrderTimeoutMs;

        Customer customer = customerRepository.findById(req.getCustomerId())
                .orElseThrow(() -> new NotFoundException("Customer not found: " + req.getCustomerId()));

        Order order = Order.builder()
                .orderRef(generateOrderRef())
                .customer(customer)
                .status(OrderStatus.PENDING)
                .shippingAddress(req.getShippingAddress())
                .items(new ArrayList<>())
                .build();

        // Her sipariş kalemi için: ürünü bul, stok rezerve et, item ekle
        for (PlaceOrderRequest.OrderItemRequest itemReq : req.getItems()) {
            // LAB-4: Stok rezervasyonuna girilmeden once kalan zamanı kontrol et
            checkDeadline(deadline, "reserve@productId=" + itemReq.getProductId());

            Product product = productRepository.findByIdWithLock(itemReq.getProductId())
                    .orElseThrow(() -> new NotFoundException("Product not found: " + itemReq.getProductId()));

            if (!product.isActive()) {
                throw new IllegalArgumentException("Product is not active: " + product.getSku());
            }

            // LAB-4: reserve() çağrısı için kalan büti̧e hesapla
            long reserveDeadline = Math.min(deadline,
                    System.currentTimeMillis() + reserveTimeoutMs);

            // InventoryService.reserve() bu transaction'a katılır.
            // Dağıtık mimaride bu satır HTTP çağrısına dönüşecek → atomiklik bozulacak.
            inventoryService.reserve(product.getId(), itemReq.getQuantity());

            // LAB-4: reserve() sonrası deadline kontrolü
            checkDeadline(reserveDeadline, "post-reserve@productId=" + product.getId());

            OrderItem item = OrderItem.builder()
                    .order(order)
                    .product(product)
                    .quantity(itemReq.getQuantity())
                    .unitPrice(product.getPrice())
                    .build();
            order.getItems().add(item);
        }

        // LAB-4: Kaydetmeden önce son deadline kontrolü
        checkDeadline(deadline, "pre-save");

        order.recalculateTotal();
        orderRepository.save(order);

        auditService.log("ORDER_PLACED", "Order", order.getId(),
                "ref=" + order.getOrderRef() + " total=" + order.getTotalAmount()
                + " items=" + order.getItems().size()
                + " requestId=" + effectiveRequestId);

        log.info("Order placed ref={} customerId={} total={} requestId={}",
                order.getOrderRef(), customer.getId(), order.getTotalAmount(), effectiveRequestId);

        OrderDto result = toDto(order);

        // LAB-5: Sonucu idempotency store'a kaydet
        idempotencyStore.put(idempotencyKey, result);

        return result;
    }

    /** Siparişi onayla (ödeme alındı). */
    @Transactional
    public OrderDto confirm(Long id) {
        Order order = getOrderForUpdate(id);
        requireStatus(order, OrderStatus.PENDING);
        order.setStatus(OrderStatus.CONFIRMED);
        orderRepository.save(order);
        auditService.log("ORDER_CONFIRMED", "Order", id, "ref=" + order.getOrderRef());
        return toDto(order);
    }

    /** Siparişi kargoya ver. */
    @Transactional
    public OrderDto ship(Long id) {
        Order order = getOrderForUpdate(id);
        requireStatus(order, OrderStatus.CONFIRMED);
        order.setStatus(OrderStatus.SHIPPED);
        orderRepository.save(order);
        auditService.log("ORDER_SHIPPED", "Order", id, null);
        return toDto(order);
    }

    /** Siparişi teslim edildi olarak işaretle — fiziksel stok düşülür. */
    @Transactional
    public OrderDto deliver(Long id) {
        Order order = getOrderForUpdate(id);
        requireStatus(order, OrderStatus.SHIPPED);
        order.setStatus(OrderStatus.DELIVERED);
        orderRepository.save(order);

        // Fiziksel stoktan düş
        for (OrderItem item : order.getItems()) {
            inventoryService.deduct(item.getProduct().getId(), item.getQuantity());
        }

        auditService.log("ORDER_DELIVERED", "Order", id, null);
        return toDto(order);
    }

    /** Siparişi iptal et — rezerve edilen stok serbest bırakılır. */
    @Transactional
    public OrderDto cancel(Long id) {
        Order order = getOrderForUpdate(id);
        if (order.getStatus() == OrderStatus.SHIPPED || order.getStatus() == OrderStatus.DELIVERED) {
            throw new InvalidOrderStateException("Cannot cancel order in status: " + order.getStatus());
        }

        order.setStatus(OrderStatus.CANCELLED);
        orderRepository.save(order);

        // Rezervasyonu geri bırak
        for (OrderItem item : order.getItems()) {
            inventoryService.release(item.getProduct().getId(), item.getQuantity());
        }

        auditService.log("ORDER_CANCELLED", "Order", id, null);
        log.info("Order cancelled ref={}", order.getOrderRef());
        return toDto(order);
    }

    // ─── Helpers ──────────────────────────────────────────────

    /**
     * LAB-4: Deadline kontrolü.
     * Eğer mevcut zaman deadline'ı astıysa OrderTimeoutException fırlatır.
     *
     * @param deadlineMs  System.currentTimeMillis() cinsinden deadline
     * @param checkpoint  Hangi noktanın kontrol edildiği (loglama için)
     */
    private void checkDeadline(long deadlineMs, String checkpoint) {
        long now = System.currentTimeMillis();
        if (now > deadlineMs) {
            long overrunMs = now - deadlineMs;
            log.warn("[timeout] Deadline exceeded at [{}] overrun={}ms", checkpoint, overrunMs);
            throw new OrderTimeoutException(
                    "placeOrder deadline aşıldı [%s]: %dms gecikme".formatted(checkpoint, overrunMs));
        }
        log.debug("[timeout] Deadline OK at [{}], remaining={}ms", checkpoint, deadlineMs - now);
    }

    /**
     * LAB-2: Yapay gecikme + jitter enjeksiyonu.
     *
     * Gerçek gecikme = baseMs + random(0, jitterMs)
     * Jitter sayesinde her istek farklı süre bekler → race condition gözlemlemek kolaylaşır.
     * Paralel istekler gönderildiğinde işlemlerin üst üste gelebileceği görülebilir.
     *
     * Devre dışı bırakmak için:
     *   shopwave.chaos.latency.enabled=false
     */
    private void injectLatency() {
        if (!latencyEnabled) return;
        long delay = latencyBaseMs + (long) (RANDOM.nextDouble() * latencyJitterMs);
        log.debug("[chaos] Latency injected: {}ms (base={}ms jitter={}ms)",
                delay, latencyBaseMs, latencyJitterMs);
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("[chaos] Latency sleep interrupted");
        }
    }

    private Order getOrderForUpdate(Long id) {
        return orderRepository.findByIdWithItems(id)
                .orElseThrow(() -> new NotFoundException("Order not found: " + id));
    }

    private void requireStatus(Order order, OrderStatus expected) {
        if (order.getStatus() != expected) {
            throw new InvalidOrderStateException(
                "Expected status %s but was %s".formatted(expected, order.getStatus()));
        }
    }

    private String generateOrderRef() {
        return "ORD-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }

    OrderDto toDto(Order o) {
        List<OrderItemDto> items = o.getItems() == null ? List.of() :
            o.getItems().stream().map(i -> OrderItemDto.builder()
                .productId(i.getProduct().getId())
                .sku(i.getProduct().getSku())
                .productName(i.getProduct().getName())
                .quantity(i.getQuantity())
                .unitPrice(i.getUnitPrice())
                .lineTotal(i.lineTotal())
                .build()).toList();

        return OrderDto.builder()
                .id(o.getId())
                .orderRef(o.getOrderRef())
                .customerId(o.getCustomer().getId())
                .customerName(o.getCustomer().getFullName())
                .status(o.getStatus())
                .totalAmount(o.getTotalAmount())
                .shippingAddress(o.getShippingAddress())
                .items(items)
                .createdAt(o.getCreatedAt())
                .updatedAt(o.getUpdatedAt())
                .build();
    }
}
