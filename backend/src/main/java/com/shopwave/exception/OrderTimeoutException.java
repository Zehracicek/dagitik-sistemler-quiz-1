package com.shopwave.exception;

/**
 * LAB-4: Timeout / Deadline aşıldığında fırlatılır.
 *
 * placeOrder() toplam bütçesi veya InventoryService.reserve() için
 * ayrılan zaman aşıldığında bu exception kullanılır.
 */
public class OrderTimeoutException extends RuntimeException {

    public OrderTimeoutException(String message) {
        super(message);
    }

    public OrderTimeoutException(String operation, long limitMs, long elapsedMs) {
        super("Deadline aşıldı [%s]: limit=%dms elapsed=%dms".formatted(operation, limitMs, elapsedMs));
    }
}
