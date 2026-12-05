//! The only SQL accept_order runs.

pub const INSERT_ORDER: &str = "INSERT INTO orders (id, customer_id) VALUES (?1, ?2) ON CONFLICT DO NOTHING";
pub const INSERT_DETAIL: &str = "INSERT INTO order_details (order_id, product_id, quantity, unit_price)
    VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING";
pub const STANDING: &str = "SELECT standing FROM customers WHERE id = ?1";
pub const ON_HAND: &str = "SELECT p.units_in_stock - coalesce((SELECT sum(r.quantity) FROM reservations r
    WHERE r.product_id = p.id AND NOT EXISTS (SELECT 1 FROM releases x
    WHERE x.order_id = r.order_id AND x.product_id = r.product_id)), 0) FROM products p WHERE p.id = ?1";
pub const RESERVE: &str = "INSERT INTO reservations (order_id, product_id, quantity) VALUES (?1, ?2, ?3)
    ON CONFLICT DO NOTHING";
pub const RELEASED: &str = "SELECT count(*) FROM releases WHERE order_id = ?1";
pub const PAID: &str = "SELECT count(*) FROM payments WHERE order_id = ?1";
pub const INSERT_PAYMENT: &str = "INSERT INTO payments (order_id, payment_id, amount) VALUES (?1, ?2, ?3)
    ON CONFLICT DO NOTHING";
pub const INSERT_REFUND: &str = "INSERT INTO refunds (order_id, payment_id) VALUES (?1, ?2) ON CONFLICT DO NOTHING";
pub const INSERT_SHIPMENT: &str = "INSERT INTO shipments (order_id, shipper_id) VALUES (?1, ?2) ON CONFLICT DO NOTHING";
pub const RELEASE_ALL: &str = "INSERT INTO releases (order_id, product_id)
    SELECT order_id, product_id FROM reservations WHERE order_id = ?1 ON CONFLICT DO NOTHING";
pub const SHIPPED: &str = "SELECT count(*) FROM shipments WHERE order_id = ?1";
pub const INSERT_CANCEL: &str = "INSERT INTO cancellations (order_id, outcome) VALUES (?1, ?2) ON CONFLICT DO NOTHING";

pub const QUERIES: &[(&str, &str)] = &[
    ("INSERT_ORDER", INSERT_ORDER),
    ("INSERT_DETAIL", INSERT_DETAIL),
    ("STANDING", STANDING),
    ("ON_HAND", ON_HAND),
    ("RESERVE", RESERVE),
    ("RELEASED", RELEASED),
    ("PAID", PAID),
    ("INSERT_PAYMENT", INSERT_PAYMENT),
    ("INSERT_REFUND", INSERT_REFUND),
    ("INSERT_SHIPMENT", INSERT_SHIPMENT),
    ("RELEASE_ALL", RELEASE_ALL),
    ("SHIPPED", SHIPPED),
    ("INSERT_CANCEL", INSERT_CANCEL),
];
