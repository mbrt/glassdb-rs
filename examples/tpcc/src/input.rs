//! The random inputs of the load and of the transactions, as the TPC-C
//! specification defines them.

use rand::rngs::StdRng;
use rand::{Rng, RngExt};

use crate::Config;
use crate::schema::{CustomerId, DISTRICTS, DistrictId, ItemId, WarehouseId};

const SYLLABLES: [&str; 10] = [
    "BAR", "OUGHT", "ABLE", "PRI", "PRES", "ESE", "ANTI", "CALLY", "ATION", "EING",
];

/// The constants of the non-uniform random choices. One set serves the load
/// and the run.
#[derive(Debug, Clone, Copy)]
pub struct NuRand {
    last: u32,
    customer: u32,
    item: u32,
}

impl NuRand {
    pub fn new(rng: &mut impl Rng) -> Self {
        Self {
            last: rng.random_range(0..=255),
            customer: rng.random_range(0..=1023),
            item: rng.random_range(0..=8191),
        }
    }

    /// Returns the non-uniform random number `NURand(a, x, y)`.
    fn pick(rng: &mut impl Rng, a: u32, c: u32, x: u32, y: u32) -> u32 {
        (((rng.random_range(0..=a) | rng.random_range(x..=y)) + c) % (y - x + 1)) + x
    }

    /// Returns the number of the last name of a customer. The first 1,000
    /// customers of each district have the numbers 0 to 999, so a smaller
    /// district picks only the numbers that its customers have.
    pub fn last_name(&self, rng: &mut impl Rng, config: &Config) -> u32 {
        Self::pick(rng, 255, self.last, 0, config.customers.min(1000) - 1)
    }

    pub fn customer(&self, rng: &mut impl Rng, config: &Config) -> CustomerId {
        Self::pick(rng, 1023, self.customer, 1, config.customers)
    }

    pub fn item(&self, rng: &mut impl Rng, config: &Config) -> ItemId {
        Self::pick(rng, 8191, self.item, 1, config.items)
    }
}

/// Returns the last name with the number `number`, from 0 to 999.
pub fn last_name(number: u32) -> String {
    let digit = |place: u32| SYLLABLES[(number / place % 10) as usize];
    format!("{}{}{}", digit(100), digit(10), digit(1))
}

/// Returns a random string of letters with a length in `min..=max`.
pub fn letters(rng: &mut impl Rng, min: usize, max: usize) -> String {
    let len = rng.random_range(min..=max);
    (0..len)
        .map(|_| char::from(b'a' + rng.random_range(0..26u8)))
        .collect()
}

/// Returns a random string of digits with the length `len`.
pub fn digits(rng: &mut impl Rng, len: usize) -> String {
    (0..len)
        .map(|_| char::from(b'0' + rng.random_range(0..10u8)))
        .collect()
}

/// Returns a random data string, with `ORIGINAL` in 10% of them.
pub fn data(rng: &mut impl Rng, min: usize, max: usize) -> String {
    let mut data = letters(rng, min, max);
    if rng.random_range(0..10) == 0 {
        let at = rng.random_range(0..=data.len() - 8);
        data.replace_range(at..at + 8, "ORIGINAL");
    }
    data
}

/// How a transaction selects its customer.
#[derive(Debug, Clone)]
pub enum CustomerKey {
    Id(CustomerId),
    /// The middle customer of those with this last name, by first name.
    LastName(String),
}

#[derive(Debug, Clone)]
pub struct NewOrderInput {
    pub warehouse: WarehouseId,
    pub district: DistrictId,
    pub customer: CustomerId,
    pub lines: Vec<LineInput>,
    /// The last line has an unused item, so the order rolls back.
    pub rollback: bool,
}

#[derive(Debug, Clone)]
pub struct LineInput {
    pub item: ItemId,
    pub supply_warehouse: WarehouseId,
    pub quantity: u32,
}

#[derive(Debug, Clone)]
pub struct PaymentInput {
    pub warehouse: WarehouseId,
    pub district: DistrictId,
    /// The warehouse and district of the customer.
    pub customer_district: (WarehouseId, DistrictId),
    pub customer: CustomerKey,
    pub amount: i64,
    /// The key of the history row.
    pub history: u64,
    pub ytd_shard: u16,
}

#[derive(Debug, Clone)]
pub struct OrderStatusInput {
    pub warehouse: WarehouseId,
    pub district: DistrictId,
    pub customer: CustomerKey,
}

#[derive(Debug, Clone)]
pub struct DeliveryInput {
    pub warehouse: WarehouseId,
    pub carrier: u8,
}

#[derive(Debug, Clone)]
pub struct StockLevelInput {
    pub warehouse: WarehouseId,
    pub district: DistrictId,
    pub threshold: u32,
}

/// The random inputs of the terminal of one warehouse.
pub struct Terminal {
    rng: StdRng,
    nurand: NuRand,
    config: Config,
    warehouse: WarehouseId,
}

impl Terminal {
    pub fn new(rng: StdRng, nurand: NuRand, config: Config, warehouse: WarehouseId) -> Self {
        Self {
            rng,
            nurand,
            config,
            warehouse,
        }
    }

    pub fn new_order(&mut self) -> NewOrderInput {
        let rng = &mut self.rng;
        let count = rng.random_range(5..=15);
        let rollback = rng.random_range(0..100) == 0;
        let mut lines: Vec<LineInput> = (0..count)
            .map(|_| LineInput {
                item: self.nurand.item(rng, &self.config),
                supply_warehouse: if rng.random_range(0..100) == 0 {
                    other_warehouse(rng, self.warehouse, self.config.warehouses)
                } else {
                    self.warehouse
                },
                quantity: rng.random_range(1..=10),
            })
            .collect();
        if rollback && let Some(last) = lines.last_mut() {
            last.item = self.config.items + 1;
        }
        NewOrderInput {
            warehouse: self.warehouse,
            district: rng.random_range(1..=DISTRICTS),
            customer: self.nurand.customer(rng, &self.config),
            lines,
            rollback,
        }
    }

    pub fn payment(&mut self) -> PaymentInput {
        let district = self.rng.random_range(1..=DISTRICTS);
        let customer_district = if self.rng.random_range(0..100) < 85 {
            (self.warehouse, district)
        } else {
            let rng = &mut self.rng;
            let warehouse = other_warehouse(rng, self.warehouse, self.config.warehouses);
            (warehouse, rng.random_range(1..=DISTRICTS))
        };
        PaymentInput {
            warehouse: self.warehouse,
            district,
            customer_district,
            customer: self.customer_key(),
            amount: self.rng.random_range(100..=500_000),
            history: self.rng.random(),
            ytd_shard: self.rng.random_range(0..self.config.ytd_shards),
        }
    }

    pub fn order_status(&mut self) -> OrderStatusInput {
        OrderStatusInput {
            warehouse: self.warehouse,
            district: self.rng.random_range(1..=DISTRICTS),
            customer: self.customer_key(),
        }
    }

    pub fn delivery(&mut self) -> DeliveryInput {
        DeliveryInput {
            warehouse: self.warehouse,
            carrier: self.rng.random_range(1..=10),
        }
    }

    pub fn stock_level(&mut self) -> StockLevelInput {
        StockLevelInput {
            warehouse: self.warehouse,
            district: self.rng.random_range(1..=DISTRICTS),
            threshold: self.rng.random_range(10..=20),
        }
    }

    /// Returns the kind of the next transaction, in the minimum mix of the
    /// specification.
    pub fn next_kind(&mut self) -> Kind {
        match self.rng.random_range(0..100) {
            0..45 => Kind::NewOrder,
            45..88 => Kind::Payment,
            88..92 => Kind::OrderStatus,
            92..96 => Kind::Delivery,
            _ => Kind::StockLevel,
        }
    }

    /// A customer by last name in 60% of the transactions, otherwise by ID.
    fn customer_key(&mut self) -> CustomerKey {
        if self.rng.random_range(0..100) < 60 {
            let number = self.nurand.last_name(&mut self.rng, &self.config);
            CustomerKey::LastName(last_name(number))
        } else {
            CustomerKey::Id(self.nurand.customer(&mut self.rng, &self.config))
        }
    }
}

/// The five transactions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Kind {
    NewOrder,
    Payment,
    OrderStatus,
    Delivery,
    StockLevel,
}

impl Kind {
    pub const ALL: [Kind; 5] = [
        Kind::NewOrder,
        Kind::Payment,
        Kind::OrderStatus,
        Kind::Delivery,
        Kind::StockLevel,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Kind::NewOrder => "new-order",
            Kind::Payment => "payment",
            Kind::OrderStatus => "order-status",
            Kind::Delivery => "delivery",
            Kind::StockLevel => "stock-level",
        }
    }
}

/// Returns a warehouse other than `home`, or `home` if it is the only one.
fn other_warehouse(rng: &mut impl Rng, home: WarehouseId, warehouses: WarehouseId) -> WarehouseId {
    if warehouses < 2 {
        return home;
    }
    let other = rng.random_range(1..warehouses);
    if other >= home { other + 1 } else { other }
}

#[cfg(test)]
mod tests {
    use rand::SeedableRng;

    use super::*;

    #[test]
    fn last_names_have_three_syllables() {
        assert_eq!(last_name(0), "BARBARBAR");
        assert_eq!(last_name(371), "PRICALLYOUGHT");
        assert_eq!(last_name(999), "EINGEINGEING");
    }

    #[test]
    fn non_uniform_choices_stay_in_their_ranges() {
        let mut rng = StdRng::seed_from_u64(1);
        let nurand = NuRand::new(&mut rng);
        let config = Config::small(2);
        for _ in 0..1000 {
            assert!((1..=config.customers).contains(&nurand.customer(&mut rng, &config)));
            assert!((1..=config.items).contains(&nurand.item(&mut rng, &config)));
            assert!(nurand.last_name(&mut rng, &config) < config.customers);
        }
    }

    #[test]
    fn a_remote_warehouse_is_another_one() {
        let mut rng = StdRng::seed_from_u64(2);
        for _ in 0..100 {
            let other = other_warehouse(&mut rng, 2, 3);
            assert!(other == 1 || other == 3);
        }
        assert_eq!(other_warehouse(&mut rng, 1, 1), 1);
    }
}
