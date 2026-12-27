namespace go ecom.inventory

struct Stock {
  1: required i64 product_id,
  2: required i32 available,
  3: optional string warehouse,
  4: required bool backorder,
}

struct BatchGetStockRequest {
  1: required list<i64> product_ids,
  2: optional string region,
}

struct BatchGetStockResponse {
  1: required list<Stock> stock,
}

struct ReserveStockRequest {
  1: required i64 product_id,
  2: required i32 quantity,
  3: required string order_ref,
  4: optional string region,
}

struct ReserveStockResponse {
  1: required bool reserved,
  2: required i32 remaining,
}

service InventoryService {
  BatchGetStockResponse BatchGetStock(1: BatchGetStockRequest req)
  ReserveStockResponse ReserveStock(1: ReserveStockRequest req)
}
